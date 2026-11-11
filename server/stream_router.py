"""
Kênh UDP Streaming của Server (cổng UDP_STREAM_PORT).
"""

from __future__ import annotations

import logging
import socket
import threading

import config
from protocol.packet import MessageType, Packet, PacketError
from server.auth_tracker import PeerRegistry
from server.error_handler import describe_socket_error

log = logging.getLogger("server.udp")

RECV_POLL_INTERVAL = 1.0


class StreamRouter:
    def __init__(self, registry: PeerRegistry, host: str = config.SERVER_BIND_HOST,
                 port: int = config.UDP_STREAM_PORT):
        self.registry = registry
        self.host = host
        self.port = port
        self.sock: socket.socket | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.host, self.port))
        sock.settimeout(RECV_POLL_INTERVAL)
        self.sock = sock
        self.port = sock.getsockname()[1]
        threading.Thread(target=self._recv_loop, name="udp-recv", daemon=True).start()
        log.info("Kênh UDP Streaming lắng nghe tại %s:%d", self.host, self.port)

    def stop(self) -> None:
        self._stop.set()
        if self.sock:
            self.sock.close()

    def _recv_loop(self) -> None:
        """Luồng đọc UDP DUY NHẤT: chỉ parse rồi phân phối, không làm việc nặng."""
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(config.UDP_RECV_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                # Windows báo ICMP "port unreachable" của lần sendto trước thành lỗi ở recvfrom: bỏ qua
                continue
            except OSError as exc:
                if self._stop.is_set():
                    break
                log.warning("recvfrom() lỗi: %s", describe_socket_error(exc))
                continue

            try:
                pkt = Packet.from_bytes(data)
            except PacketError as exc:
                log.debug("Bỏ datagram hỏng từ %s:%d: %s", *addr, exc)
                continue
            self._dispatch(pkt, addr)

    def _dispatch(self, pkt: Packet, addr: tuple[str, int]) -> None:
        if pkt.msg_type == MessageType.HEARTBEAT:
            if not self.registry.touch(addr):
                log.debug("HEARTBEAT từ địa chỉ chưa đăng nhập %s:%d", *addr)
            return

        log.debug("Chưa xử lý %r từ %s:%d", pkt, *addr)
