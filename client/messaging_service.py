"""
Nhắn tin Broadcast / Unicast qua UDP tin cậy.

- Chat toàn cục dùng luồng cố định (client_id << 16) | 1.
- Mỗi người nhận tin nhắn riêng có một luồng riêng (cấp lần đầu nhắn), nên mất gói ở cuộc trò chuyện
  này (hoặc ở luồng file) không làm chậm cuộc trò chuyện khác.
- Một tin nhắn nằm gọn trong một gói: payload sau mã hóa <= MAX_UDP_PAYLOAD (~1000 byte nội dung).
Tin nhắn nhận được đưa lên UI qua CoreClient.events dưới dạng ClientEvent("message", dict).
"""

from __future__ import annotations

import logging
import threading
import time
from typing import TYPE_CHECKING

import config
from protocol.crypto import open_json, seal_json
from protocol.packet import MessageType, Packet, PacketError

if TYPE_CHECKING:
    from client.core_client import CoreClient

log = logging.getLogger("client.msg")


class MessageError(Exception):
    """Không gửi được tin nhắn (rỗng, quá dài, người nhận không online, mất kết nối)."""


class MessagingService:
    def __init__(self, client: "CoreClient"):
        self.client = client
        self._dm_streams: dict[str, int] = {}
        self._lock = threading.Lock()

    def reset(self) -> None:
        """Gọi khi đăng nhập phiên mới (client_id mới -> stream_id mới)."""
        with self._lock:
            self._dm_streams.clear()

    # ================================================================== gửi
    def send_broadcast(self, text: str) -> dict:
        return self._send(MessageType.MSG_BROADCAST, "ALL", text, self.client.streams.broadcast_stream_id)

    def send_private(self, recipient: str, text: str) -> dict:
        if recipient == self.client.username:
            raise MessageError("Không thể nhắn tin cho chính mình.")
        if recipient not in {p["username"] for p in self.client.peers}:
            raise MessageError(f"{recipient} không online.")
        with self._lock:
            stream_id = self._dm_streams.get(recipient)
            if stream_id is None:
                stream_id = self._dm_streams[recipient] = self.client.streams.new_stream_id()
        return self._send(MessageType.MSG_UNICAST, recipient, text, stream_id)

    def _send(self, msg_type: MessageType, recipient: str, text: str, stream_id: int) -> dict:
        text = text.strip()
        if not text:
            raise MessageError("Tin nhắn rỗng.")
        data = {"sender": self.client.username, "recipient": recipient, "content": text, "timestamp": time.time()}
        pkt = seal_json(msg_type, data, stream_id=stream_id)
        if len(pkt.payload) > config.MAX_UDP_PAYLOAD:
            raise MessageError(f"Tin nhắn quá dài ({len(text.encode('utf-8'))} byte UTF-8), "
                               f"vượt giới hạn một gói {config.MAX_UDP_PAYLOAD} byte.")
        if not self.client.send_reliable(pkt):
            raise MessageError("Không gửi được: mất kết nối tới Server.")
        return data

    # ================================================================== nhận
    def handle(self, pkt: Packet) -> None:
        """Gọi trên luồng nhận UDP với gói MSG_BROADCAST / MSG_UNICAST đã đúng thứ tự."""
        try:
            data = open_json(pkt)
        except PacketError as exc:
            log.warning("Tin nhắn không đọc được trên luồng %#010x: %s", pkt.stream_id, exc)
            return
        data["kind"] = "broadcast" if pkt.msg_type == MessageType.MSG_BROADCAST else "private"
        self.client.emit("message", data)
