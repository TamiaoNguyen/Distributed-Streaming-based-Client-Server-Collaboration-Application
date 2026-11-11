"""
Mã hóa payload bằng AES-256-GCM - xem docs/protocol_specification/specification.md, mục 6.

Payload trên dây:  nonce (12 B) | ciphertext | GCM tag (16 B) -> overhead cố định 28 B.

Ngoài hai hàm cơ bản encrypt()/decrypt(), module cung cấp:
- seal_json(): tạo Packet có payload JSON đã mã hóa (bật cờ ENC).
- open_json(): đọc payload JSON của Packet, tự giải mã nếu có cờ ENC và
  bắt buộc ENC với các loại bản tin không nằm trong PLAINTEXT_TYPES.
"""

from __future__ import annotations

import json
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import config
from protocol.packet import CONTROL_STREAM_ID, MessageType, Packet, PacketError, PacketFlag

NONCE_SIZE = 12
TAG_SIZE = 16
OVERHEAD = NONCE_SIZE + TAG_SIZE  # 28 bytes

# Các bản tin được phép gửi không mã hóa (diễn ra trước khi đăng nhập, không chứa dữ liệu nhạy cảm)
PLAINTEXT_TYPES = frozenset({
    MessageType.HANDSHAKE_SYN,
    MessageType.HANDSHAKE_ACK,
    MessageType.PEER_DISCOVER,
})

_aesgcm = AESGCM(config.AES_KEY)


class CryptoError(PacketError):
    """Giải mã thất bại (sai khóa, payload bị sửa, payload quá ngắn). Xử lý như gói hỏng."""


def encrypt(plaintext: bytes) -> bytes:
    """Mã hóa bytes, mỗi lần gọi dùng một nonce ngẫu nhiên mới."""
    nonce = os.urandom(NONCE_SIZE)
    return nonce + _aesgcm.encrypt(nonce, plaintext, None)


def decrypt(data: bytes) -> bytes:
    """Giải mã và xác thực tag GCM. Ném CryptoError nếu dữ liệu không hợp lệ."""
    if len(data) < OVERHEAD:
        raise CryptoError(f"Payload mã hóa quá ngắn: {len(data)} bytes (tối thiểu {OVERHEAD}).")
    try:
        return _aesgcm.decrypt(data[:NONCE_SIZE], data[NONCE_SIZE:], None)
    except InvalidTag:
        raise CryptoError("Giải mã thất bại: sai khóa hoặc payload đã bị sửa.") from None


def seal_json(
    msg_type: MessageType,
    data: dict,
    flags: PacketFlag = PacketFlag.EOM,
    stream_id: int = CONTROL_STREAM_ID,
    seq_num: int = 0,
    ack_num: int = 0,
) -> Packet:
    """Tạo Packet có payload JSON đã mã hóa AES-GCM (cờ ENC được bật tự động)."""
    raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
    return Packet(
        msg_type=msg_type,
        payload=encrypt(raw),
        flags=flags | PacketFlag.ENC,
        stream_id=stream_id,
        seq_num=seq_num,
        ack_num=ack_num,
    )


def open_json(packet: Packet) -> dict:
    """
    Đọc payload JSON của một Packet (giải mã nếu có cờ ENC).
    Ném PacketError/CryptoError nếu gói đáng lẽ phải mã hóa mà không có ENC,
    giải mã thất bại, hoặc payload không phải JSON object.
    """
    if packet.has_flag(PacketFlag.ENC):
        raw = decrypt(packet.payload)
    elif packet.msg_type in PLAINTEXT_TYPES:
        raw = packet.payload
    else:
        raise PacketError(f"{packet.msg_type.name} bắt buộc phải mã hóa (thiếu cờ ENC).")

    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise PacketError(f"Payload của {packet.msg_type.name} không phải JSON UTF-8 hợp lệ.") from None
    if not isinstance(data, dict):
        raise PacketError(f"Payload của {packet.msg_type.name} phải là JSON object.")
    return data
