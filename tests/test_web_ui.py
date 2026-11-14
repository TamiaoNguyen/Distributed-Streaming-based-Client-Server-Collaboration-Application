"""
Kiểm thử Web UI (Step 9): gọi HTTP thật tới WebUI (raw-socket HTTP server) của một Client đã đăng nhập.

Chạy: python3 -m unittest tests.test_web_ui -v
"""

import http.client
import json
import os
import socket
import unittest

from client.core_client import CoreClient
from client.ui.local_http_server import WebUI
from tests.test_messaging_files import StackTestCase, sha256_of, wait_until


class TestWebUI(StackTestCase):
    def setUp(self):
        super().setUp()
        # Client của Web UI: không dùng self.connect() vì WebUI tự đọc client.events
        self.alice = CoreClient("alice", server_host="127.0.0.1", tcp_port=self.manager.port,
                                download_dir=os.path.join(self.tmp, "downloads"))
        self.alice.connect(timeout=3.0)
        self.clients.append(self.alice)
        self.web = WebUI(self.alice, port=0)
        self.web.start()
        self.addCleanup(self.web.stop)
        self.bob = self.connect("bob")
        self.assertTrue(wait_until(lambda: len(self.alice.peers) == 2, timeout=3))

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.web.port, timeout=5)
        conn.request(method, path, body=body.encode("utf-8") if isinstance(body, str) else body)
        res = conn.getresponse()
        data = res.read()
        conn.close()
        return res.status, res.getheader("Content-Type"), data

    def state(self, since=0):
        status, _, data = self.request("GET", f"/api/state?since={since}")
        self.assertEqual(status, 200)
        return json.loads(data)

    def test_static_files_and_no_traversal(self):
        status, ctype, data = self.request("GET", "/")
        self.assertEqual((status, ctype.split(";")[0]), (200, "text/html"))
        self.assertIn(b"/app.js", data)
        self.assertEqual(self.request("GET", "/app.js")[0], 200)
        self.assertEqual(self.request("GET", "/../config.py")[0], 404)
        self.assertEqual(self.request("GET", "/%2e%2e/config.py")[0], 404)

    def test_state_shows_peers_and_status(self):
        s = self.state()
        self.assertEqual(s["status"]["state"], "ONLINE")
        self.assertEqual(sorted(p["username"] for p in s["peers"]), ["alice", "bob"])

    def test_send_and_receive_messages(self):
        body = json.dumps({"to": "bob", "text": "chào bob từ trình duyệt"})
        self.assertEqual(self.request("POST", "/api/message", body)[0], 200)
        self.assertTrue(wait_until(lambda: "chào bob từ trình duyệt" in self.contents(self.bob), timeout=3))

        self.bob.send_broadcast("chào cả nhà")
        self.assertTrue(wait_until(
            lambda: any(e.get("content") == "chào cả nhà" for e in self.state()["log"]), timeout=3))
        log = self.state()["log"]
        self.assertEqual([e["content"] for e in log if e["type"] == "message"],
                         ["chào bob từ trình duyệt", "chào cả nhà"])
        self.assertEqual(self.state(since=log[-1]["id"])["log"], [])      # since= chỉ trả phần mới

    def test_leave_notice(self):
        self.bob.disconnect()
        self.assertTrue(wait_until(
            lambda: any(e.get("text") == "bob đã rời phòng" for e in self.state()["log"]), timeout=3))

    def test_message_errors(self):
        status, _, data = self.request("POST", "/api/message", json.dumps({"to": "carol", "text": "hi"}))
        self.assertEqual(status, 400)
        self.assertIn("không online", json.loads(data)["error"])
        self.assertEqual(self.request("POST", "/api/message", "không phải json")[0], 400)
        self.assertEqual(self.request("DELETE", "/api/message")[0], 405)

    def test_upload_file_is_delivered(self):
        payload = os.urandom(50 * 1024 + 7)
        status, _, data = self.request("POST", "/api/file?to=bob&name=b%C3%A1o%20c%C3%A1o.bin", payload)
        self.assertEqual(status, 200, data)
        stream_id = json.loads(data)["id"]
        self.assertTrue(wait_until(lambda: self.final_transfer(self.bob, stream_id), timeout=20))
        received = self.final_transfer(self.bob, stream_id)
        self.assertEqual(received["status"], "COMPLETED", received["message"])
        self.assertEqual(os.path.basename(received["path"]), "báo cáo.bin")
        with open(received["path"], "rb") as f:
            self.assertEqual(f.read(), payload)
        # Phiên gửi hiện trên UI với tiến độ 100% và bản sao tạm trong outbox được dọn
        self.assertTrue(wait_until(lambda: any(t["status"] == "COMPLETED" for t in self.state()["transfers"])))
        self.assertTrue(wait_until(lambda: not os.listdir(self.web.upload_dir)))

    def test_upload_to_offline_user_rejected(self):
        status, _, _ = self.request("POST", "/api/file?to=carol&name=x.bin", b"abc")
        self.assertEqual(status, 400)

    def test_garbage_request_does_not_break_server(self):
        with socket.create_connection(("127.0.0.1", self.web.port), timeout=3) as s:
            s.sendall(b"\x00\x01garbage\r\n\r\n")
            self.assertIn(b"400", s.recv(1024))
        self.assertEqual(self.request("GET", "/api/state")[0], 200)


if __name__ == "__main__":
    unittest.main()
