"""
Bảng người dùng đang online (Active Peer Registry).

Lưu cho mỗi Client: username, client_id (Server cấp), IP, cổng TCP, cổng UDP, kênh TCP,
thời điểm nhận HEARTBEAT gần nhất. Mọi thao tác được bảo vệ bởi RLock vì nhiều luồng
(mỗi Client một luồng TCP, luồng UDP, luồng Reaper) cùng truy cập.
"""

from __future__ import annotations

import re
import threading
import time
from dataclasses import dataclass, field

from protocol.tcp_channel import TCPChannel

USERNAME_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,20}$")
RESERVED_USERNAMES = frozenset({"ALL", "SERVER"})   # "ALL" là recipient của MSG_BROADCAST
MAX_CLIENT_ID = 0xFFFF                               # client_id chiếm 16 bit cao của stream_id


@dataclass
class PeerInfo:
    username: str
    client_id: int
    ip: str
    tcp_port: int
    udp_port: int
    session_id: str
    channel: TCPChannel = field(repr=False)
    login_time: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.monotonic)
    ready: bool = False   # True sau khi đã gửi AUTH_RES OK (mới được nhận PEER_LIST)

    @property
    def udp_addr(self) -> tuple[str, int]:
        return (self.ip, self.udp_port)

    def to_public_dict(self) -> dict:
        """Thông tin công khai gửi cho các Client khác trong PEER_LIST."""
        return {"username": self.username, "ip": self.ip, "udp_port": self.udp_port}


class PeerRegistry:
    def __init__(self):
        self._lock = threading.RLock()
        self._by_name: dict[str, PeerInfo] = {}
        self._by_udp: dict[tuple[str, int], PeerInfo] = {}
        self._last_client_id = 0

    # ------------------------------------------------------------------ đăng ký / hủy
    def register(
        self,
        username: str,
        ip: str,
        tcp_port: int,
        udp_port,
        session_id: str,
        channel: TCPChannel,
    ) -> tuple[PeerInfo | None, str]:
        """
        Thêm một Client. Trả về (PeerInfo, "OK") hoặc (None, lý_do) với lý do là một trong:
        INVALID_USERNAME, USERNAME_TAKEN, INVALID_UDP_PORT, SERVER_FULL.
        """
        if not isinstance(username, str) or not USERNAME_PATTERN.match(username) \
                or username.upper() in RESERVED_USERNAMES:
            return None, "INVALID_USERNAME"
        if not isinstance(udp_port, int) or not (1 <= udp_port <= 0xFFFF):
            return None, "INVALID_UDP_PORT"

        with self._lock:
            if username in self._by_name:
                return None, "USERNAME_TAKEN"
            if (ip, udp_port) in self._by_udp:
                return None, "INVALID_UDP_PORT"
            client_id = self._allocate_client_id()
            if client_id is None:
                return None, "SERVER_FULL"
            peer = PeerInfo(username, client_id, ip, tcp_port, udp_port, session_id, channel)
            self._by_name[username] = peer
            self._by_udp[peer.udp_addr] = peer
            return peer, "OK"

    def _allocate_client_id(self) -> int | None:
        """Cấp client_id 1..65535 chưa dùng (tăng dần, quay vòng)."""
        used = {p.client_id for p in self._by_name.values()}
        for _ in range(MAX_CLIENT_ID):
            self._last_client_id = self._last_client_id % MAX_CLIENT_ID + 1
            if self._last_client_id not in used:
                return self._last_client_id
        return None

    def mark_ready(self, username: str) -> None:
        with self._lock:
            peer = self._by_name.get(username)
            if peer:
                peer.ready = True
                peer.last_seen = time.monotonic()

    def remove(self, username: str, channel: TCPChannel | None = None) -> PeerInfo | None:
        """
        Xóa Client khỏi bảng. Nếu truyền `channel`, chỉ xóa khi đúng kênh đó
        (tránh xóa nhầm khi luồng cũ dọn dẹp muộn). Trả về PeerInfo đã xóa hoặc None.
        """
        with self._lock:
            peer = self._by_name.get(username)
            if peer is None or (channel is not None and peer.channel is not channel):
                return None
            del self._by_name[username]
            self._by_udp.pop(peer.udp_addr, None)
            return peer

    # ------------------------------------------------------------------ heartbeat
    def touch(self, udp_addr: tuple[str, int]) -> bool:
        """Cập nhật last_seen khi nhận HEARTBEAT. Trả về False nếu địa chỉ UDP không thuộc ai."""
        with self._lock:
            peer = self._by_udp.get(udp_addr)
            if peer is None:
                return False
            peer.last_seen = time.monotonic()
            return True

    def expired(self, timeout: float) -> list[PeerInfo]:
        """Danh sách Client đã đăng nhập nhưng quá `timeout` giây không gửi HEARTBEAT."""
        now = time.monotonic()
        with self._lock:
            return [p for p in self._by_name.values() if p.ready and now - p.last_seen > timeout]

    # ------------------------------------------------------------------ truy vấn
    def get(self, username: str) -> PeerInfo | None:
        with self._lock:
            return self._by_name.get(username)

    def get_by_udp(self, udp_addr: tuple[str, int]) -> PeerInfo | None:
        with self._lock:
            return self._by_udp.get(udp_addr)

    def ready_peers(self) -> list[PeerInfo]:
        with self._lock:
            return [p for p in self._by_name.values() if p.ready]

    def public_list(self) -> list[dict]:
        """Payload cho PEER_LIST: chỉ gồm Client đã đăng nhập xong, sắp theo tên."""
        return [p.to_public_dict() for p in sorted(self.ready_peers(), key=lambda p: p.username)]

    def __len__(self) -> int:
        with self._lock:
            return len(self._by_name)
