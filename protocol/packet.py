"""
Định nghĩa cấu trúc gói tin (Custom Packet Structure),
cơ chế đóng gói/giải nén nhị phân (binary packing) và kiểm tra toàn vẹn (Checksum).

Việc mã hóa payload (cờ ENC) do protocol/crypto.py
đảm nhiệm trước khi tạo Packet (bên gửi) và sau khi from_bytes() thành công (bên nhận).
"""

import json
import struct
from enum import IntEnum, IntFlag

# Định dạng struct Big-Endian (Network Byte Order):
# !  : Network (= big-endian)
# 2s : Magic bytes            (2 bytes)
# B  : Message Type           (1 byte  - uint8)
# B  : Flags                  (1 byte  - uint8)
# I  : Stream ID              (4 bytes - uint32)
# I  : Sequence Number        (4 bytes - uint32)
# I  : ACK Number             (4 bytes - uint32)
# H  : Payload Length         (2 bytes - uint16)
# H  : Checksum               (2 bytes - uint16)
# Tổng 20 bytes
HEADER_FORMAT = "!2sBBIIIHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAGIC_BYTES = b"NS"

PAYLOAD_LEN_OFFSET = 16          # Vị trí trường payload_len trong header (dùng cho TCPStreamBuffer)
CHECKSUM_OFFSET = 18             # Vị trí trường checksum trong header
MAX_PAYLOAD_LEN = 0xFFFF         # Giới hạn của trường uint16 (TCP); UDP bị giới hạn chặt hơn bởi config.MAX_UDP_PAYLOAD

CONTROL_STREAM_ID = 0            # stream 0: gói điều khiển (TCP) và HEARTBEAT (UDP, không cần ACK)


class PacketError(ValueError):
    """Gói tin không hợp lệ (sai magic, sai checksum, sai độ dài, loại bản tin lạ)."""


class MessageType(IntEnum):
    """Các loại bản tin trong giao thức tầng ứng dụng có 16 loại."""
    # Nhóm bắt tay & xác thực (TCP :5000)
    HANDSHAKE_SYN = 0x01
    HANDSHAKE_ACK = 0x02
    AUTH_REQ      = 0x03
    AUTH_RES      = 0x04
    DISCONNECT    = 0x05

    # Nhóm khám phá & duy trì kết nối
    PEER_DISCOVER = 0x10   # UDP :5002 - Client broadcast tìm Server; Server trả lời cùng type + cờ ACK
    PEER_LIST     = 0x11   # TCP :5000 - Server đẩy danh sách người dùng online
    HEARTBEAT     = 0x12   # UDP :5001 - Client -> Server, không cần ACK

    # Nhóm nhắn tin Streaming (UDP :5001)
    MSG_BROADCAST = 0x20
    MSG_UNICAST   = 0x21

    # Nhóm truyền File tin cậy qua UDP (UDP :5001)
    FILE_INIT     = 0x30
    FILE_ACCEPT   = 0x31
    FILE_CHUNK    = 0x32
    FILE_END      = 0x33

    # Nhóm điều khiển luồng & báo lỗi
    PACKET_ACK    = 0x40   # UDP :5001 - xác nhận một gói (stream_id, ack_num = seq_num)
    ERROR         = 0xFF   # TCP :5000 - Server báo lỗi cho Client


class PacketFlag(IntFlag):
    """Các cờ điều khiển trạng thái gói tin (1 byte)."""
    NONE = 0x00
    EOM  = 0x01  # End-of-Message: gói cuối của một thông điệp (tin nhắn, mảnh file cuối)
    ENC  = 0x02  # Encrypted: Payload đã được mã hóa AES-256-GCM
    ACK  = 0x04  # Acknowledgment: Trường ack_num có hiệu lực / gói có phản hồi
    RET  = 0x08  # Retransmitted: Gói tin được gửi lại do timeout
    BIN  = 0x10  # Binary: Payload là dữ liệu nhị phân thô (dùng cho FILE_CHUNK)


def make_stream_id(client_id: int, local_id: int) -> int:
    """
    Tạo stream_id duy nhất toàn hệ thống: 16 bit cao = client_id (Server cấp trong AUTH_RES),
    16 bit thấp = số thứ tự luồng do Client tự tăng. Nhờ vậy hai Client khác nhau
    không bao giờ đụng stream_id khi Server chuyển tiếp tới cùng một người nhận.
    """
    if not (1 <= client_id <= 0xFFFF and 1 <= local_id <= 0xFFFF):
        raise ValueError("client_id và local_id phải nằm trong khoảng 1..65535")
    return (client_id << 16) | local_id


def calculate_checksum(data: bytes) -> int:
    """
    Tính Internet Checksum (16-bit one's complement, RFC 1071) để phát hiện lỗi bit.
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
        stream_id: int = CONTROL_STREAM_ID,
        seq_num: int = 0,
        ack_num: int = 0,
    ):
        self.msg_type = MessageType(msg_type)
        self.flags = PacketFlag(flags)
        self.stream_id = stream_id
        self.seq_num = seq_num
        self.ack_num = ack_num
        self.payload = bytes(payload)

    def _pack_header(self, checksum: int) -> bytes:
        return struct.pack(
            HEADER_FORMAT,
            MAGIC_BYTES,
            int(self.msg_type),
            int(self.flags),
            self.stream_id,
            self.seq_num,
            self.ack_num,
            len(self.payload),
            checksum,
        )

    def to_bytes(self) -> bytes:
        """Đóng gói (Serialize) Packet thành bytes để gửi qua Socket."""
        if len(self.payload) > MAX_PAYLOAD_LEN:
            raise PacketError(f"Payload quá lớn: {len(self.payload)} bytes (tối đa {MAX_PAYLOAD_LEN}).")
        # Checksum tính trên header (trường checksum = 0) + payload
        checksum = calculate_checksum(self._pack_header(0) + self.payload)
        return self._pack_header(checksum) + self.payload

    @classmethod
    def from_bytes(cls, raw_bytes: bytes) -> "Packet":
        """
        Giải nén (Deserialize) bytes nhận từ Socket thành Packet.
        `raw_bytes` phải chứa ĐÚNG một gói (một datagram UDP, hoặc một khung do TCPStreamBuffer cắt ra).
        Ném PacketError nếu gói không hợp lệ.
        """
        if len(raw_bytes) < HEADER_SIZE:
            raise PacketError(f"Gói tin quá ngắn: {len(raw_bytes)} bytes (cần ít nhất {HEADER_SIZE} bytes).")

        magic, msg_type, flags, stream_id, seq_num, ack_num, payload_len, received_checksum = struct.unpack(
            HEADER_FORMAT, raw_bytes[:HEADER_SIZE]
        )

        if magic != MAGIC_BYTES:
            raise PacketError(f"Sai Magic bytes: {magic!r} (kỳ vọng {MAGIC_BYTES!r}).")

        if len(raw_bytes) != HEADER_SIZE + payload_len:
            raise PacketError(
                f"Độ dài gói không khớp: nhận {len(raw_bytes) - HEADER_SIZE} bytes payload, "
                f"header khai báo {payload_len} bytes."
            )

        # Kiểm tra toàn vẹn: đặt trường checksum về 0 rồi tính lại
        zeroed = raw_bytes[:CHECKSUM_OFFSET] + b"\x00\x00" + raw_bytes[HEADER_SIZE:]
        if calculate_checksum(zeroed) != received_checksum:
            raise PacketError("Lỗi Checksum: Gói tin bị hỏng trên đường truyền (Data Corruption).")

        try:
            msg_type = MessageType(msg_type)
        except ValueError:
            raise PacketError(f"Loại bản tin không xác định: 0x{msg_type:02X}.") from None

        return cls(
            msg_type=msg_type,
            payload=raw_bytes[HEADER_SIZE:],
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
        stream_id: int = CONTROL_STREAM_ID,
        seq_num: int = 0,
        ack_num: int = 0,
    ) -> "Packet":
        """Hàm tiện ích đóng gói nhanh dữ liệu dict thành Packet có payload JSON (UTF-8, chưa mã hóa)."""
        raw_payload = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return cls(
            msg_type=msg_type,
            payload=raw_payload,
            flags=flags,
            stream_id=stream_id,
            seq_num=seq_num,
            ack_num=ack_num,
        )

    def get_json(self) -> dict:
        """Giải mã payload JSON. Nếu gói có cờ ENC, phải giải mã AES trước khi gọi hàm này."""
        return json.loads(self.payload.decode("utf-8"))

    def has_flag(self, flag: PacketFlag) -> bool:
        return bool(self.flags & flag)

    def __repr__(self) -> str:
        return (
            f"<Packet type={self.msg_type.name} flags={self.flags!r} "
            f"stream={self.stream_id} seq={self.seq_num} ack={self.ack_num} "
            f"len={len(self.payload)}>"
        )


class TCPStreamBuffer:
    """
    Bộ đệm tích lũy byte để cắt chính xác từng Packet trên kết nối TCP
    (xử lý dính gói và gói bị cắt đôi giữa các lần recv()).
    """

    def __init__(self):
        self.buffer = bytearray()

    def feed(self, data: bytes) -> None:
        """Đẩy dữ liệu mới đọc từ recv() vào bộ đệm."""
        self.buffer.extend(data)

    def extract_packets(self) -> list[Packet]:
        """
        Trích xuất toàn bộ các Packet đã nhận đủ byte trong bộ đệm.

        Nếu gặp dữ liệu hỏng (sai magic/checksum), TCP stream coi như mất đồng bộ:
        - Các gói hợp lệ đứng trước vẫn được trả về.
        - Phần hỏng được giữ lại, lần gọi kế tiếp sẽ ném PacketError để caller đóng kết nối.
        """
        packets = []
        while len(self.buffer) >= HEADER_SIZE:
            if self.buffer[:2] != MAGIC_BYTES:
                if packets:
                    break
                raise PacketError("Mất đồng bộ TCP stream: sai Magic bytes.")

            # Đọc trước payload_len ở byte 16,17 của header
            (payload_len,) = struct.unpack_from("!H", self.buffer, PAYLOAD_LEN_OFFSET)
            total_packet_size = HEADER_SIZE + payload_len
            if len(self.buffer) < total_packet_size:
                break  # Chưa đủ byte của gói này, đợi lần recv() tiếp theo

            try:
                packet = Packet.from_bytes(bytes(self.buffer[:total_packet_size]))
            except PacketError:
                if packets:
                    break
                raise
            del self.buffer[:total_packet_size]
            packets.append(packet)

        return packets
