"""
Kiểm thử kênh điều khiển TCP (mã hóa AES-GCM: xem tests/test_crypto.py).

Server thật được chạy trong cùng tiến trình trên 127.0.0.1 với cổng ngẫu nhiên (port=0),
nên không đụng tới Server đang chạy trên cổng 5000/5001.

Chạy: python3 -m unittest tests.test_control_plane -v
"""

import logging
import socket
import threading
import time
import unittest

from client.core_client import ClientState, ConnectionFailed, CoreClient
from server.auth_tracker import PeerRegistry
from client.core_client import discover_server
from server.connection_manager import ConnectionManager, DiscoveryResponder
from server.stream_router import StreamRouter

logging.disable(logging.CRITICAL)   # tắt log khi chạy test


def wait_until(predicate, timeout=3.0, interval=0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class TestPeerRegistry(unittest.TestCase):
    def setUp(self):
        self.reg = PeerRegistry()

    def add(self, name, udp_port=40000):
        return self.reg.register(name, "127.0.0.1", 50000, udp_port, "s", channel=object())

    def test_register_and_unique_ids(self):
        a, _ = self.add("alice", 40001)
        b, _ = self.add("bob", 40002)
        self.assertNotEqual(a.client_id, b.client_id)
        self.assertEqual(len(self.reg), 2)

    def test_rejections(self):
        self.add("alice", 40001)
        self.assertEqual(self.add("alice", 40002)[1], "USERNAME_TAKEN")
        self.assertEqual(self.add("ALL", 40003)[1], "INVALID_USERNAME")
        self.assertEqual(self.add("có dấu", 40004)[1], "INVALID_USERNAME")
        self.assertEqual(self.add("bob", 0)[1], "INVALID_UDP_PORT")

    def test_touch_and_expired(self):
        peer, _ = self.add("alice", 40001)
        self.reg.mark_ready("alice")
        peer.last_seen -= 100
        self.assertEqual(self.reg.expired(15.0), [peer])
        self.assertTrue(self.reg.touch(("127.0.0.1", 40001)))
        self.assertEqual(self.reg.expired(15.0), [])
        self.assertFalse(self.reg.touch(("127.0.0.1", 9)))

    def test_remove_only_matching_channel(self):
        peer, _ = self.add("alice", 40001)
        self.assertIsNone(self.reg.remove("alice", channel=object()))
        self.assertIs(self.reg.remove("alice", channel=peer.channel), peer)


class ServerTestCase(unittest.TestCase):
    """Khởi động Server thật trên cổng ngẫu nhiên cho mỗi test."""
    heartbeat_interval = 5.0
    client_timeout = 15.0

    def setUp(self):
        self.registry = PeerRegistry()
        self.router = StreamRouter(self.registry, "127.0.0.1", 0)
        self.router.start()
        self.manager = ConnectionManager(
            self.registry, "127.0.0.1", 0, udp_stream_port=self.router.port,
            heartbeat_interval=self.heartbeat_interval, client_timeout=self.client_timeout,
        )
        self.manager.start()
        self.clients = []

    def tearDown(self):
        for c in self.clients:
            c.disconnect()
        self.manager.stop()
        self.router.stop()

    def connect(self, username, password=None) -> CoreClient:
        kwargs = {} if password is None else {"password": password}
        client = CoreClient(username, server_host="127.0.0.1", tcp_port=self.manager.port, **kwargs)
        client.connect(timeout=3.0)
        self.clients.append(client)
        return client

    @staticmethod
    def names(client):
        return sorted(p["username"] for p in client.peers)


class TestControlPlane(ServerTestCase):
    def test_login_and_peer_list(self):
        alice = self.connect("alice")
        self.assertEqual(alice.state, ClientState.ONLINE)
        self.assertEqual(alice.client_id, 1)
        bob = self.connect("bob")
        self.assertTrue(wait_until(lambda: self.names(alice) == ["alice", "bob"]))
        self.assertTrue(wait_until(lambda: self.names(bob) == ["alice", "bob"]))
        # Server lưu IP và cổng UDP thật của Client
        self.assertEqual(self.registry.get("bob").udp_port, bob.udp_port)

    def test_username_taken_and_wrong_password(self):
        self.connect("alice")
        with self.assertRaisesRegex(ConnectionFailed, "đã có người dùng"):
            self.connect("alice")
        with self.assertRaisesRegex(ConnectionFailed, "Sai mật khẩu"):
            self.connect("bob", password="wrong")
        self.assertEqual(len(self.registry), 1)

    def test_graceful_disconnect_updates_peer_list(self):
        alice, bob = self.connect("alice"), self.connect("bob")
        bob.disconnect()
        self.assertTrue(wait_until(lambda: self.names(alice) == ["alice"]))
        self.assertIsNone(self.registry.get("bob"))

    def test_abrupt_close_does_not_crash_server(self):
        alice, bob = self.connect("alice"), self.connect("bob")
        bob._channel.sock.close()      # giả lập tiến trình bob bị kill (không gửi DISCONNECT)
        self.assertTrue(wait_until(lambda: self.registry.get("bob") is None))
        self.assertTrue(wait_until(lambda: self.names(alice) == ["alice"]))
        self.connect("carol")          # Server vẫn phục vụ bình thường

    def test_garbage_and_silent_connections_are_isolated(self):
        garbage = socket.create_connection(("127.0.0.1", self.manager.port))
        garbage.sendall(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        silent = socket.create_connection(("127.0.0.1", self.manager.port))  # kết nối nhưng không gửi gì
        alice = self.connect("alice")
        self.assertEqual(alice.state, ClientState.ONLINE)
        garbage.close()
        silent.close()

    def test_15_concurrent_clients(self):
        errors = []

        def worker(i):
            try:
                self.connect(f"user{i:02d}")
            except Exception as exc:   # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(15)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(self.registry), 15)
        self.assertEqual(len({c.client_id for c in self.clients}), 15)
        self.assertTrue(wait_until(lambda: all(len(c.peers) == 15 for c in self.clients)))


class TestHeartbeatTimeout(ServerTestCase):
    heartbeat_interval = 0.2
    client_timeout = 1.0

    def test_heartbeat_keeps_client_online(self):
        alice = self.connect("alice")
        time.sleep(2.5)
        self.assertEqual(alice.state, ClientState.ONLINE)
        self.assertIsNotNone(self.registry.get("alice"))

    def test_silent_client_is_evicted(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        bob.udp_sock.close()           # giả lập bob mất mạng: TCP còn, nhưng không còn HEARTBEAT
        self.assertTrue(wait_until(lambda: self.registry.get("bob") is None, timeout=4.0))
        self.assertTrue(wait_until(lambda: bob.state == ClientState.DISCONNECTED))
        self.assertTrue(wait_until(lambda: self.names(alice) == ["alice"]))


class TestDiscovery(unittest.TestCase):
    def test_discover_server_on_localhost(self):
        responder = DiscoveryResponder("127.0.0.1", 0, tcp_port=5555, udp_stream_port=5556)
        responder.start()
        self.addCleanup(responder.stop)
        self.assertEqual(discover_server(timeout=2.0, port=responder.port, targets=("127.0.0.1",)),
                         ("127.0.0.1", 5555))

    def test_no_server_returns_none(self):
        free = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
        free.close()                                   # cổng không có ai lắng nghe
        self.assertIsNone(discover_server(timeout=0.3, port=port, targets=("127.0.0.1",)))


if __name__ == "__main__":
    unittest.main()
