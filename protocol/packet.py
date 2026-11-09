"""
Định nghĩa cấu trúc gói tin tùy biến (Custom Packet Structure),
cơ chế đóng gói/giải nén nhị phân (binary packing) và kiểm tra toàn vẹn (Checksum).
"""

import struct
import json
from enum import IntEnum, IntFlag

# Định dạng struct Big-Endian (Network Byte Order):
# !  : Network (= big-endian)
# 2s : Magic bytes (2 bytes)
# B  : Message Type (1 byte - uint8)
# B  : Flags (1 byte - uint8)
# I  : Stream ID (4 bytes - uint32)
# I  : Sequence Number (4 bytes - uint32)
# I  : ACK Number (4 bytes - uint32)
# H  : Payload Length (2 bytes - uint16)
# H  : Checksum (2 bytes - uint16)
# Tổng cộng = 2 + 1 + 1 + 4 + 4 + 4 + 2 + 2 = 20 bytes
HEADER_FORMAT = "!2sBBIIIHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAGIC_BYTES = b"NS"


class MessageType(IntEnum):
    """Các loại bản tin trong giao thức tầng ứng dụng (Step 1)."""
    # Nhóm bắt tay & xác thực (TCP / UDP)
    HANDSHAKE_SYN = 0x01
    HANDSHAKE_ACK = 0x02
    AUTH_REQ      = 0x03
    AUTH_RES      = 0x04
    DISCONNECT    = 0x05

    # Nhóm khám phá người dùng & duy trì kết nối
    PEER_DISCOVER = 0x10
    PEER_LIST     = 0x11
    HEARTBEAT     = 0x12

    # Nhóm nhắn tin Streaming
    MSG_BROADCAST = 0x20
    MSG_UNICAST   = 0x21

    # Nhóm truyền File tin cậy qua UDP
    FILE_INIT     = 0x30
    FILE_ACCEPT   = 0x31
    FILE_CHUNK    = 0x32
    FILE_END      = 0x33

    # Nhóm điều khiển luồng & báo lỗi
    PACKET_ACK    = 0x40
    ERROR         = 0xFF


class PacketFlag(IntFlag):
    """Các cờ điều khiển trạng thái gói tin (1 byte)."""
    NONE = 0x00
    EOM  = 0x01  # End-of-Message: Mảnh cuối cùng của luồng tin nhắn / file
    ENC  = 0x02  # Encrypted: Payload đã được mã hóa AES
    ACK  = 0x04  # Acknowledgment: Trường ack_num có hiệu lực
    RET  = 0x08  # Retransmitted: Gói tin được gửi lại do timeout
    BIN  = 0x10  # Binary: Payload là dữ liệu nhị phân thô (dùng cho FILE_CHUNK)


def calculate_checksum(data: bytes) -> int:
    """
    Tính toán Internet Checksum (16-bit one's complement) để phát hiện lỗi bit
    trên đường truyền UDP/TCP.
    """
    if len(data) % 2 == 1:
        data += b"\x00"
    total = sum(struct.unpack(f"!{len(data) // 2}H", data))
    total = (total >> 16) + (total & 0xFFFF)
    total += total >> 16
    return ~total & 0xFFFF


class Packet:
    """Lớp đại diện cho một gói tin tầng ứng dụng."""

    def __init__(
        self,
        msg_type: MessageType,
        payload: bytes = b"",
        flags: PacketFlag = PacketFlag.NONE,
        stream_id: int = 0,
        seq_num: int = 0,
        ack_num: int = 0,
    ):
        self.msg_type = MessageType(msg_type)
        self.flags = PacketFlag(flags)
        self.stream_id = stream_id
        self.seq_num = seq_num
        self.ack_num = ack_num
        self.payload = payload

    def to_bytes(self) -> bytes:
        """Đóng gói (Serialize) đối tượng Packet thành chuỗi bytes để gửi qua Socket."""
        payload_len = len(self.payload)
        # Đóng gói header tạm với checksum = 0 để tính checksum trên toàn bộ gói tin
        temp_header = struct.pack(
            HEADER_FORMAT,
            MAGIC_BYTES,
            int(self.msg_type),
            int(self.flags),
            self.stream_id,
            self.seq_num,
            self.ack_num,
            payload_len,
            0,
        )
        checksum = calculate_checksum(temp_header + self.payload)

        # Đóng gói lại header chính thức với giá trị checksum đã tính
        final_header = struct.pack(
            HEADER_FORMAT,
            MAGIC_BYTES,
            int(self.msg_type),
            int(self.flags),
            self.stream_id,
            self.seq_num,
            self.ack_num,
            payload_len,
            checksum,
        )
        return final_header + self.payload

    @classmethod
    def from_bytes(cls, raw_bytes: bytes) -> "Packet":
        """Giải nén (Deserialize) chuỗi bytes nhận từ Socket thành đối tượng Packet."""
        if len(raw_bytes) < HEADER_SIZE:
            raise ValueError(f"Gói tin quá ngắn: {len(raw_bytes)} bytes (cần ít nhất {HEADER_SIZE} bytes).")

        header_bytes = raw_bytes[:HEADER_SIZE]
        magic, msg_type, flags, stream_id, seq_num, ack_num, payload_len, received_checksum = struct.unpack(
            HEADER_FORMAT, header_bytes
        )

        if magic != MAGIC_BYTES:
            raise ValueError(f"Sai Magic bytes: {magic!r} (kỳ vọng {MAGIC_BYTES!r}).")

        payload = raw_bytes[HEADER_SIZE : HEADER_SIZE + payload_len]
        if len(payload) < payload_len:
            raise ValueError(f"Payload bị thiếu byte: nhận {len(payload)}/{payload_len} bytes.")

        # Kiểm tra toàn vẹn bằng cách đặt trường checksum về 0 và tính lại
        zero_cksum_header = struct.pack(
            HEADER_FORMAT,
            magic,
            msg_type,
            flags,
            stream_id,
            seq_num,
            ack_num,
            payload_len,
            0,
        )
        expected_checksum = calculate_checksum(zero_cksum_header + payload)
        if received_checksum != expected_checksum:
            raise ValueError("Lỗi Checksum: Gói tin bị hỏng trên đường truyền (Data Corruption).")

        return cls(
            msg_type=MessageType(msg_type),
            payload=payload,
            flags=PacketFlag(flags),
            stream_id=stream_id,
            seq_num=seq_num,
            ack_num=ack_num,
        )

    @classmethod
    def from_json(
        cls,
        msg_type: MessageType,
        data: dict,
        flags: PacketFlag = PacketFlag.EOM,
        stream_id: int = 0,
        seq_num: int = 0,
    ) -> "Packet":
        """Hàm tiện ích đóng gói nhanh dữ liệu từ điển (JSON) thành Packet."""
        raw_payload = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return cls(
            msg_type=msg_type,
            payload=raw_payload,
            flags=flags,
            stream_id=stream_id,
            seq_num=seq_num,
        )

    def get_json(self) -> dict:
        """Giải mã payload thành từ điển JSON."""
        return json.loads(self.payload.decode("utf-8"))

    def __repr__(self) -> str:
        return (
            f"<Packet type={self.msg_type.name} flags={self.flags!r} "
            f"stream={self.stream_id} seq={self.seq_num} ack={self.ack_num} "
            f"len={len(self.payload)}>"
        )

class TCPStreamBuffer:
    """Bộ đệm tích lũy byte để cắt chính xác từng Packet trên kết nối TCP."""

    def __init__(self):
        self.buffer = bytearray()

    def feed(self, data: bytes) -> None:
        """Đẩy dữ liệu mới đọc từ recv() vào bộ đệm."""
        self.buffer.extend(data)

    def extract_packets(self) -> list[Packet]:
        """Trích xuất toàn bộ các Packet đã nhận đủ byte trong bộ đệm."""
        packets = []
        while len(self.buffer) >= HEADER_SIZE:
            # Đọc trước độ dài payload ở vị trí byte 16-18 trong Header
            payload_len = struct.unpack("!H", self.buffer[16:18])[0]
            total_packet_size = HEADER_SIZE + payload_len

            if len(self.buffer) < total_packet_size:
                # Chưa nhận đủ byte của gói tin này, đợi lần recv() tiếp theo
                break

            raw_packet = bytes(self.buffer[:total_packet_size])
            del self.buffer[:total_packet_size]
            packets.append(Packet.from_bytes(raw_packet))

        return packets