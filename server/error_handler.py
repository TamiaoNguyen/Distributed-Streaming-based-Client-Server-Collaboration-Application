"""
Xử lý lỗi mạng tập trung cho Server.

Nguyên tắc Fault Isolation: lỗi của một Client (rớt mạng, gói hỏng, bị kill) chỉ đóng phiên
của chính Client đó. Mọi luồng phục vụ Client đều bắt ngoại lệ ở vòng ngoài cùng
 và không bao giờ để ngoại lệ làm sập tiến trình Server.
"""

from __future__ import annotations

import logging

from protocol.packet import Packet
from protocol.tcp_channel import TCPChannel, describe_socket_error

__all__ = ["describe_socket_error", "safe_send", "setup_logging"]

log = logging.getLogger("server.error")


def setup_logging(verbose: bool = False) -> None:
    """Cấu hình log ra terminal: INFO mặc định, DEBUG khi chạy với --verbose."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s [%(levelname)-7s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def safe_send(channel: TCPChannel, packet: Packet) -> bool:
    """
    Gửi gói tới một Client mà không ném ngoại lệ.
    Trả về False nếu gửi thất bại (Client đã mất kết nối); luồng phục vụ Client đó
    sẽ tự phát hiện lỗi ở recv() và dọn dẹp.
    """
    if channel.closed:
        return False
    try:
        channel.send(packet)
        return True
    except OSError as exc:
        log.debug("Gửi %s tới %s thất bại: %s", packet.msg_type.name, channel.peer, describe_socket_error(exc))
        return False
