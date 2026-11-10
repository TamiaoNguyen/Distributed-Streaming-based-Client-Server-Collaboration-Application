"""
Kiểm thử đóng gói nhị phân (protocol/packet.py):
header 20 bytes, checksum 16-bit, TCPStreamBuffer (dính gói / cắt gói).

Chạy: python3 -m unittest tests.test_packet_serialization -v
"""

import struct
import unittest

from protocol.packet import (
    HEADER_SIZE,
    MAGIC_BYTES,
    MessageType,
    Packet,
    PacketError,
    PacketFlag,
    TCPStreamBuffer,
    calculate_checksum,
    make_stream_id,
)


class TestPacket(unittest.TestCase):
    def test_header_size_is_20(self):
        self.assertEqual(HEADER_SIZE, 20)
        self.assertEqual(len(Packet(MessageType.HEARTBEAT).to_bytes()), 20)

    def test_roundtrip_all_fields(self):
        pkt = Packet(
            MessageType.FILE_CHUNK,
            payload=b"\x00\x01binary\xff",
            flags=PacketFlag.BIN | PacketFlag.ENC | PacketFlag.EOM,
            stream_id=make_stream_id(1, 3),
            seq_num=42,
            ack_num=7,
        )
        out = Packet.from_bytes(pkt.to_bytes())
        self.assertEqual(out.msg_type, MessageType.FILE_CHUNK)
        self.assertEqual(out.flags, PacketFlag.BIN | PacketFlag.ENC | PacketFlag.EOM)
        self.assertEqual(int(out.flags), 0x13)
        self.assertEqual(out.stream_id, 0x00010003)
        self.assertEqual((out.seq_num, out.ack_num), (42, 7))
        self.assertEqual(out.payload, pkt.payload)

    def test_json_roundtrip_unicode(self):
        data = {"sender": "alice", "content": "Xin chào cả nhóm!"}
        pkt = Packet.from_json(MessageType.MSG_BROADCAST, data, seq_num=1)
        out = Packet.from_bytes(pkt.to_bytes())
        self.assertEqual(out.get_json(), data)
        self.assertTrue(out.has_flag(PacketFlag.EOM))

    def test_checksum_detects_bit_flip(self):
        raw = bytearray(Packet.from_json(MessageType.AUTH_REQ, {"username": "alice"}).to_bytes())
        raw[-1] ^= 0x01  # lật 1 bit trong payload
        with self.assertRaises(PacketError):
            Packet.from_bytes(bytes(raw))

    def test_checksum_of_valid_packet_sums_to_zero(self):
        # Tính chất của Internet Checksum: checksum trên cả gói (kể cả trường checksum) = 0
        raw = Packet.from_json(MessageType.HANDSHAKE_SYN, {"v": "1.0"}).to_bytes()
        self.assertEqual(calculate_checksum(raw), 0)

    def test_bad_magic(self):
        raw = b"XX" + Packet(MessageType.HEARTBEAT).to_bytes()[2:]
        with self.assertRaises(PacketError):
            Packet.from_bytes(raw)

    def test_truncated_and_trailing_bytes(self):
        raw = Packet(MessageType.MSG_UNICAST, payload=b"hello").to_bytes()
        with self.assertRaises(PacketError):
            Packet.from_bytes(raw[:-1])
        with self.assertRaises(PacketError):
            Packet.from_bytes(raw + b"x")
        with self.assertRaises(PacketError):
            Packet.from_bytes(raw[:10])

    def test_unknown_message_type(self):
        raw = bytearray(Packet(MessageType.HEARTBEAT).to_bytes())
        raw[2] = 0x99
        raw[18:20] = b"\x00\x00"
        raw[18:20] = struct.pack("!H", calculate_checksum(bytes(raw)))
        with self.assertRaises(PacketError):
            Packet.from_bytes(bytes(raw))

    def test_payload_too_large(self):
        with self.assertRaises(PacketError):
            Packet(MessageType.FILE_CHUNK, payload=b"x" * 70000).to_bytes()

    def test_make_stream_id(self):
        self.assertEqual(make_stream_id(1, 1), 65537)
        with self.assertRaises(ValueError):
            make_stream_id(0, 1)


class TestTCPStreamBuffer(unittest.TestCase):
    def setUp(self):
        self.p1 = Packet.from_json(MessageType.HANDSHAKE_SYN, {"protocol_version": "1.0"}, seq_num=1)
        self.p2 = Packet.from_json(MessageType.AUTH_REQ, {"username": "alice"}, seq_num=2)

    def test_sticky_packets(self):
        buf = TCPStreamBuffer()
        buf.feed(self.p1.to_bytes() + self.p2.to_bytes())
        out = buf.extract_packets()
        self.assertEqual([p.msg_type for p in out], [MessageType.HANDSHAKE_SYN, MessageType.AUTH_REQ])
        self.assertEqual(len(buf.buffer), 0)

    def test_fragmented_packet_byte_by_byte(self):
        buf = TCPStreamBuffer()
        out = []
        for b in self.p1.to_bytes():
            buf.feed(bytes([b]))
            out.extend(buf.extract_packets())
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].get_json(), {"protocol_version": "1.0"})

    def test_valid_packets_before_garbage_are_kept(self):
        buf = TCPStreamBuffer()
        buf.feed(self.p1.to_bytes() + b"GARBAGE-GARBAGE-GARBAGE")
        out = buf.extract_packets()
        self.assertEqual(len(out), 1)  # gói hợp lệ vẫn được trả về
        with self.assertRaises(PacketError):  # lần sau báo lỗi để caller đóng kết nối
            buf.extract_packets()

    def test_magic_constant(self):
        self.assertEqual(MAGIC_BYTES, b"NS")


if __name__ == "__main__":
    unittest.main()
