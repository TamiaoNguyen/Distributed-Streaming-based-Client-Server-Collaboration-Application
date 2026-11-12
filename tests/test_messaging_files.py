"""
Kiểm thử tích hợp Ngày 2-3: nhắn tin (Step 5) và truyền file tin cậy qua UDP (Step 6).

Server và các Client thật chạy trên 127.0.0.1 (cổng ngẫu nhiên), có giả lập mất gói ở MỌI chặng
(Client -> Server và Server -> Client) để chứng minh dữ liệu vẫn đến đủ, đúng thứ tự, không hỏng.

Chạy: python3 -m unittest tests.test_messaging_files -v
"""

import hashlib
import logging
import os
import shutil
import tempfile
import threading
import time
import unittest

from client.core_client import CoreClient
from client.file_streamer import FileTransferError, safe_filename
from client.messaging_service import MessageError
from protocol.crypto import seal_json
from protocol.packet import MessageType
from server.auth_tracker import PeerRegistry
from server.connection_manager import ConnectionManager
from server.stream_router import StreamRouter

logging.disable(logging.CRITICAL)


def wait_until(predicate, timeout=10.0, interval=0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def sha256_of(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


class StackTestCase(unittest.TestCase):
    loss_rate = 0.0

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="btl1-test-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.registry = PeerRegistry()
        self.router = StreamRouter(self.registry, "127.0.0.1", 0, loss_rate=self.loss_rate)
        self.router.start()
        self.manager = ConnectionManager(self.registry, "127.0.0.1", 0, udp_stream_port=self.router.port,
                                         on_peer_removed=self.router.on_peer_left)
        self.router.send_error = self.manager.send_error
        self.manager.start()
        self.clients = []

    def tearDown(self):
        for c in self.clients:
            c.disconnect()
        self.manager.stop()
        self.router.stop()

    def connect(self, username) -> CoreClient:
        client = CoreClient(username, server_host="127.0.0.1", tcp_port=self.manager.port,
                            download_dir=os.path.join(self.tmp, "downloads"), loss_rate=self.loss_rate)
        client.connect(timeout=3.0)
        client.log = []                      # (thời điểm, kind, data) - gom sự kiện để kiểm tra

        def collect():
            while True:
                event = client.events.get()
                client.log.append((time.monotonic(), event.kind, event.data))
                if event.kind == "disconnected":
                    return

        threading.Thread(target=collect, daemon=True).start()
        self.clients.append(client)
        return client

    def connect_all(self, *names):
        clients = [self.connect(n) for n in names]
        self.assertTrue(wait_until(lambda: all(len(c.peers) == len(names) for c in clients), timeout=3))
        return clients

    @staticmethod
    def events(client, kind):
        return [data for _, kind_, data in list(client.log) if kind_ == kind]

    def contents(self, client):
        return [m["content"] for m in self.events(client, "message")]

    def make_file(self, name, size):
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as f:
            f.write(os.urandom(size))
        return path

    def final_transfer(self, client, stream_id):
        for t in reversed(self.events(client, "file")):
            if t["id"] == stream_id and t["status"] in ("COMPLETED", "FAILED"):
                return t
        return None


# ====================================================================== nhắn tin
class TestMessaging(StackTestCase):
    loss_rate = 0.05

    def test_broadcast_reaches_everyone_except_sender_in_order(self):
        alice, bob, carol = self.connect_all("alice", "bob", "carol")
        texts = [f"tin {i} - Xin chào cả nhóm!" for i in range(30)]
        for text in texts:
            alice.send_broadcast(text)
        for c in (bob, carol):
            self.assertTrue(wait_until(lambda c=c: len(self.contents(c)) == 30), c.username)
            self.assertEqual(self.contents(c), texts)                    # đủ và đúng thứ tự dù mất gói
            self.assertTrue(all(m["kind"] == "broadcast" and m["sender"] == "alice"
                                for m in self.events(c, "message")))
        self.assertEqual(self.contents(alice), [])                       # không gửi lại cho chính mình

    def test_private_message_only_to_recipient(self):
        alice, bob, carol = self.connect_all("alice", "bob", "carol")
        alice.send_private("bob", "bí mật")
        self.assertTrue(wait_until(lambda: self.contents(bob) == ["bí mật"]))
        self.assertEqual(self.events(bob, "message")[0]["kind"], "private")
        time.sleep(0.3)
        self.assertEqual(self.contents(carol), [])

    def test_client_side_validation(self):
        alice, bob = self.connect_all("alice", "bob")
        with self.assertRaises(MessageError):
            alice.send_private("dave", "hi")                             # không online
        with self.assertRaises(MessageError):
            alice.send_private("alice", "hi")                            # chính mình
        with self.assertRaises(MessageError):
            alice.send_broadcast("   ")                                  # rỗng
        with self.assertRaises(MessageError):
            alice.send_broadcast("x" * 2000)                             # quá một gói

    def test_server_rejects_unknown_recipient_and_spoofed_sender(self):
        alice, bob = self.connect_all("alice", "bob")
        # Vượt qua kiểm tra phía Client để thử kiểm tra phía Server
        sid = alice.streams.new_stream_id()
        alice.send_reliable(seal_json(MessageType.MSG_UNICAST,
                                      {"sender": "alice", "recipient": "dave", "content": "x"}, stream_id=sid))
        self.assertTrue(wait_until(lambda: any(e["code"] == "PEER_NOT_FOUND" for e in self.events(alice, "error"))))
        alice.send_reliable(seal_json(MessageType.MSG_UNICAST,
                                      {"sender": "bob", "recipient": "bob", "content": "giả mạo"}, stream_id=sid))
        self.assertTrue(wait_until(lambda: any(e["code"] == "BAD_REQUEST" for e in self.events(alice, "error"))))
        time.sleep(0.3)
        self.assertEqual(self.contents(bob), [])


# ====================================================================== truyền file
class TestFileTransfer(StackTestCase):
    loss_rate = 0.05

    def send_and_wait(self, sender, recipient, path, timeout=30):
        t = sender.send_file(recipient.username, path)
        self.assertTrue(wait_until(lambda: self.final_transfer(sender, t.stream_id), timeout=timeout))
        self.assertTrue(wait_until(lambda: self.final_transfer(recipient, t.stream_id), timeout=3))
        return self.final_transfer(sender, t.stream_id), self.final_transfer(recipient, t.stream_id)

    def test_file_arrives_intact_with_packet_loss(self):
        alice, bob = self.connect_all("alice", "bob")
        path = self.make_file("bao cao.bin", 300 * 1024 + 123)            # không chia hết cho 1024
        sent, received = self.send_and_wait(alice, bob, path)
        self.assertEqual(sent["status"], "COMPLETED", sent["message"])
        self.assertEqual(received["status"], "COMPLETED", received["message"])
        self.assertEqual(received["total_chunks"], 301)
        self.assertTrue(received["path"].endswith(os.path.join("bob", "bao cao.bin")))
        self.assertEqual(sha256_of(received["path"]), sha256_of(path))
        self.assertGreater(alice.endpoint.stats["retransmitted"], 0)      # có mất gói và đã gửi lại
        # Bên nhận thấy tiến độ tăng dần
        progresses = [t["progress"] for t in self.events(bob, "file") if t["status"] == "TRANSFERRING"]
        self.assertEqual(progresses, sorted(progresses))

    def test_empty_file_and_duplicate_name(self):
        alice, bob = self.connect_all("alice", "bob")
        path = self.make_file("empty.txt", 0)
        first = self.send_and_wait(alice, bob, path)[1]
        second = self.send_and_wait(alice, bob, path)[1]
        self.assertEqual((first["status"], second["status"]), ("COMPLETED", "COMPLETED"))
        self.assertEqual(os.path.basename(second["path"]), "empty (1).txt")

    def test_chat_is_not_blocked_by_file_transfer(self):
        alice, bob = self.connect_all("alice", "bob")
        path = self.make_file("big.bin", 1024 * 1024)
        t = alice.send_file("bob", path)
        self.assertTrue(wait_until(lambda: any(x["status"] == "TRANSFERRING" for x in self.events(bob, "file"))))
        alice.send_private("bob", "file đang gửi, đọc tin này trước nhé")
        self.assertTrue(wait_until(lambda: self.contents(bob), timeout=3))
        self.assertTrue(wait_until(lambda: self.final_transfer(bob, t.stream_id), timeout=40))
        msg_time = next(ts for ts, kind, _ in bob.log if kind == "message")
        file_done = next(ts for ts, kind, d in bob.log if kind == "file" and d["status"] == "COMPLETED")
        self.assertLess(msg_time, file_done)                              # tin nhắn đến trước khi file xong
        self.assertEqual(self.final_transfer(bob, t.stream_id)["status"], "COMPLETED")

    def test_receiver_leaving_aborts_transfer(self):
        alice, bob = self.connect_all("alice", "bob")
        path = self.make_file("big.bin", 4 * 1024 * 1024)
        t = alice.send_file("bob", path)
        self.assertTrue(wait_until(lambda: any(x["status"] == "TRANSFERRING" for x in self.events(bob, "file"))))
        bob.disconnect()
        self.assertTrue(wait_until(lambda: self.final_transfer(alice, t.stream_id), timeout=10))
        result = self.final_transfer(alice, t.stream_id)
        self.assertEqual(result["status"], "FAILED")
        self.assertIn("rời phòng", result["message"])
        # File tạm của bob đã bị xóa, không để lại file dở dang
        folder = os.path.join(self.tmp, "downloads", "bob")
        self.assertEqual([f for f in os.listdir(folder) if f.endswith(".part")], [])

    def test_send_file_validation(self):
        alice, bob = self.connect_all("alice", "bob")
        with self.assertRaises(FileTransferError):
            alice.send_file("bob", os.path.join(self.tmp, "khong-ton-tai.bin"))
        with self.assertRaises(FileTransferError):
            alice.send_file("dave", self.make_file("a.bin", 10))

    def test_safe_filename(self):
        self.assertEqual(safe_filename("../../etc/passwd"), "passwd")
        self.assertEqual(safe_filename("C:\\Users\\x\\report.pdf"), "report.pdf")
        self.assertEqual(safe_filename(".."), "file")
        self.assertEqual(safe_filename(".bashrc"), "bashrc")


if __name__ == "__main__":
    unittest.main()
