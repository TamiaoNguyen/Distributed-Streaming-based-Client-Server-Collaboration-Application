"""
Kiểm thử mã hóa payload AES-256-GCM (protocol/crypto.py).

Chạy: python3 -m unittest tests.test_crypto -v
"""

import json
import unittest

from protocol.crypto import OVERHEAD, CryptoError, decrypt, encrypt, open_json, seal_json
from protocol.packet import MessageType, Packet, PacketError, PacketFlag


class TestEncryptDecrypt(unittest.TestCase):
    def test_roundtrip_and_random_nonce(self):
        a, b = encrypt(b"hello"), encrypt(b"hello")
        self.assertNotEqual(a, b)                      # nonce khác nhau -> ciphertext khác nhau
        self.assertEqual(len(a), len(b"hello") + OVERHEAD)
        self.assertEqual(decrypt(a), b"hello")

    def test_overhead_is_28_bytes(self):
        self.assertEqual(OVERHEAD, 28)                 # nonce 12 B + tag 16 B

    def test_empty_plaintext(self):
        self.assertEqual(decrypt(encrypt(b"")), b"")

    def test_tampered_payload_rejected(self):
        data = bytearray(encrypt(b"secret"))
        data[15] ^= 0x01                               # lật 1 bit trong ciphertext
        with self.assertRaises(CryptoError):
            decrypt(bytes(data))

    def test_tampered_nonce_rejected(self):
        data = bytearray(encrypt(b"secret"))
        data[0] ^= 0x01
        with self.assertRaises(CryptoError):
            decrypt(bytes(data))

    def test_too_short_payload_rejected(self):
        with self.assertRaises(CryptoError):
            decrypt(b"\x00" * (OVERHEAD - 1))

    def test_crypto_error_is_packet_error(self):
        # Caller chỉ cần bắt PacketError để xử lý cả gói hỏng lẫn giải mã lỗi
        self.assertTrue(issubclass(CryptoError, PacketError))


class TestSealOpenJson(unittest.TestCase):
    def test_seal_sets_enc_and_hides_content(self):
        pkt = seal_json(MessageType.AUTH_REQ, {"username": "alice", "password": "mmt2026"})
        self.assertTrue(pkt.has_flag(PacketFlag.ENC))
        self.assertTrue(pkt.has_flag(PacketFlag.EOM))  # cờ mặc định vẫn được giữ
        wire = pkt.to_bytes()
        self.assertNotIn(b"alice", wire)               # không đọc được bằng packet sniffing
        self.assertNotIn(b"mmt2026", wire)

    def test_roundtrip_through_wire_unicode(self):
        data = {"sender": "alice", "content": "Xin chào cả nhóm!"}
        pkt = seal_json(MessageType.MSG_BROADCAST, data, stream_id=0x00010001, seq_num=3, ack_num=1)
        out = Packet.from_bytes(pkt.to_bytes())
        self.assertEqual(open_json(out), data)
        self.assertEqual((out.stream_id, out.seq_num, out.ack_num), (0x00010001, 3, 1))

    def test_unencrypted_sensitive_type_rejected(self):
        with self.assertRaises(PacketError):
            open_json(Packet.from_json(MessageType.AUTH_REQ, {"username": "alice"}))

    def test_plaintext_allowed_for_handshake(self):
        pkt = Packet.from_json(MessageType.HANDSHAKE_SYN, {"protocol_version": "1.0"})
        self.assertEqual(open_json(pkt), {"protocol_version": "1.0"})

    def test_tampered_sealed_packet_rejected(self):
        pkt = seal_json(MessageType.PEER_LIST, {"peers": []})
        pkt.payload = pkt.payload[:-1] + bytes([pkt.payload[-1] ^ 0x01])
        with self.assertRaises(CryptoError):
            open_json(pkt)

    def test_non_object_json_rejected(self):
        pkt = Packet(MessageType.ERROR, encrypt(json.dumps([1, 2]).encode()), flags=PacketFlag.ENC)
        with self.assertRaises(PacketError):
            open_json(pkt)

    def test_invalid_json_rejected(self):
        pkt = Packet(MessageType.ERROR, encrypt(b"not json"), flags=PacketFlag.ENC)
        with self.assertRaises(PacketError):
            open_json(pkt)


if __name__ == "__main__":
    unittest.main()
