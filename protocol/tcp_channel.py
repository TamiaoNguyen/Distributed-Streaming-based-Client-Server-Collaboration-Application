"""
TCPChannel: lớp bọc một socket TCP của kênh điều khiển (dùng chung cho Server và Client).

- send(): gửi một Packet, có khóa (Lock) để nhiều luồng gửi cùng lúc không làm xen kẽ byte
  (ví dụ Server vừa trả lời Client vừa đẩy PEER_LIST từ luồng khác).
- recv(): trả về đúng MỘT Packet nhờ TCPStreamBuffer (xử lý dính gói / gói bị cắt),
  trả về None khi đầu bên kia đóng kết nối.
- close(): shutdown + close, an toàn khi gọi nhiều lần, đánh thức luồng đang chặn ở recv().
"""

from __future__ import annotations

import socket
import threading
from collections import deque

import config
from protocol.packet import Packet, TCPStreamBuffer


def describe_socket_error(exc: BaseException) -> str:
    """Chuyển các ngoại lệ socket phổ biến thành thông báo dễ hiểu (dùng cho log và UI)."""
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "Hết thời gian chờ (timeout)"
    if isinstance(exc, ConnectionRefusedError):
        return "Bị từ chối kết nối (Server chưa chạy hoặc sai địa chỉ/cổng)"
    if isinstance(exc, ConnectionResetError):
        return "Kết nối bị reset (đầu bên kia bị tắt đột ngột)"
    if isinstance(exc, BrokenPipeError):
        return "Broken pipe (ghi vào kết nối đã bị đóng)"
    if isinstance(exc, ConnectionAbortedError):
        return "Kết nối bị hủy"
    if isinstance(exc, socket.gaierror):
        return f"Không phân giải được địa chỉ máy chủ ({exc})"
    return f"Lỗi socket: {exc}"


class TCPChannel:
    def __init__(self, sock: socket.socket):
        self.sock = sock
        self._buffer = TCPStreamBuffer()
        self._pending: deque[Packet] = deque()
        self._send_lock = threading.Lock()
        self._closed = False
        try:
            self.peer = sock.getpeername()
        except OSError:
            self.peer = None

    @property
    def closed(self) -> bool:
        return self._closed

    def send(self, packet: Packet) -> None:
        """Gửi một Packet. Ném OSError nếu kết nối hỏng."""
        data = packet.to_bytes()
        with self._send_lock:
            self.sock.sendall(data)

    def recv(self) -> Packet | None:
        """
        Chặn cho tới khi nhận đủ một Packet.
        Trả về None nếu đầu bên kia đã đóng kết nối; ném PacketError nếu stream hỏng,
        ném OSError (timeout, reset...) nếu lỗi socket.
        """
        while not self._pending:
            data = self.sock.recv(config.TCP_BUFFER_SIZE)
            if not data:
                return None
            self._buffer.feed(data)
            self._pending.extend(self._buffer.extract_packets())
        return self._pending.popleft()

    def settimeout(self, timeout: float | None) -> None:
        self.sock.settimeout(timeout)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
