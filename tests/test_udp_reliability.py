"""
Kiểm thử truyền tin cậy trên UDP (protocol/reliable_udp.py, stream_multiplexer.py, congestion_control.py).

Hai ReliableEndpoint chạy trên 127.0.0.1, có giả lập mất gói (loss_rate) để chứng minh:
gói đến đủ, đúng thứ tự, không trùng; chỉ gói mất mới bị gửi lại; luồng này mất gói không chặn luồng khác.

Chạy: python3 -m unittest tests.test_udp_reliability -v
"""

import logging
import socket
import threading
import time
import unittest

import config
from protocol.congestion_control import CubicCongestionControl
from protocol.packet import MessageType, Packet, PacketFlag
from protocol.reliable_udp import ReliableEndpoint
from protocol.stream_multiplexer import ReceiveBuffer, StreamIdAllocator

logging.disable(logging.CRITICAL)


def wait_until(predicate, timeout=5.0, interval=0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def data_packet(stream_id, payload, seq=0):
    return Packet(MessageType.MSG_UNICAST, payload=payload, flags=PacketFlag.EOM, stream_id=stream_id, seq_num=seq)


# ====================================================================== đơn vị
class TestReceiveBuffer(unittest.TestCase):
    def test_in_order(self):
        buf = ReceiveBuffer(window=8)
        ack, out, dup = buf.accept(data_packet(1, b"a", 0))
        self.assertEqual((ack, [p.seq_num for p in out], dup), (True, [0], False))

    def test_out_of_order_is_buffered_then_released(self):
        buf = ReceiveBuffer(window=8)
        self.assertEqual(buf.accept(data_packet(1, b"", 2))[1], [])
        self.assertEqual(buf.accept(data_packet(1, b"", 1))[1], [])
        self.assertEqual(buf.buffered, 2)
        _, out, _ = buf.accept(data_packet(1, b"", 0))
        self.assertEqual([p.seq_num for p in out], [0, 1, 2])
        self.assertEqual(buf.expected, 3)

    def test_duplicate_is_acked_but_not_delivered(self):
        buf = ReceiveBuffer(window=8)
        buf.accept(data_packet(1, b"", 0))
        self.assertEqual(buf.accept(data_packet(1, b"", 0)), (True, [], True))   # trùng (đã giao)
        buf.accept(data_packet(1, b"", 3))
        self.assertEqual(buf.accept(data_packet(1, b"", 3)), (True, [], True))   # trùng (đang đệm)

    def test_outside_window_is_dropped_without_ack(self):
        buf = ReceiveBuffer(window=8)
        self.assertEqual(buf.accept(data_packet(1, b"", 8)), (False, [], False))


class TestStreamIdAllocator(unittest.TestCase):
    def test_ids(self):
        alloc = StreamIdAllocator(client_id=3)
        self.assertEqual(alloc.broadcast_stream_id, 0x00030001)
        self.assertEqual([alloc.new_stream_id(), alloc.new_stream_id()], [0x00030002, 0x00030003])


class TestCubic(unittest.TestCase):
    def setUp(self):
        self.now = 0.0
        self.cc = CubicCongestionControl(initial_window=8, min_window=2, max_window=64,
                                         beta=0.7, c=0.4, clock=lambda: self.now)

    def test_slow_start_and_cap(self):
        self.assertEqual(self.cc.window, 8)
        for _ in range(8):
            self.cc.on_ack()
        self.assertEqual(self.cc.window, 16)          # tăng gấp đôi sau một vòng
        for _ in range(500):
            self.cc.on_ack()
        self.assertEqual(self.cc.window, 64)          # không vượt MAX_WINDOW_SIZE

    def test_loss_then_cubic_recovery(self):
        for _ in range(100):
            self.cc.on_ack()
        self.cc.on_loss()
        self.assertEqual(self.cc.window, int(64 * 0.7))   # 44
        self.assertEqual(self.cc.phase, "congestion_avoidance")
        self.cc.on_ack()
        early = self.cc.cwnd
        self.now += self.cc.k                              # tại t = K, cwnd quay lại W_max
        self.cc.on_ack()
        self.assertAlmostEqual(self.cc.cwnd, 64, delta=0.5)
        self.assertGreater(self.cc.cwnd, early)

    def test_never_below_min(self):
        for _ in range(20):
            self.cc.on_loss()
        self.assertEqual(self.cc.window, 2)   # min_window=2 truyền vào setUp


# ====================================================================== tích hợp 2 endpoint
class EndpointPair(unittest.TestCase):
    loss_rate = 0.0

    def make_endpoint(self, endpoint_cls=ReliableEndpoint, **kwargs):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("127.0.0.1", 0))
        received = []
        lock = threading.Lock()

        def on_packet(addr, pkt):
            with lock:
                received.append((time.monotonic(), pkt))

        ep = endpoint_cls(sock, on_packet=on_packet, loss_rate=self.loss_rate, **kwargs)
        ep.received = received
        ep.addr = sock.getsockname()
        ep.start()
        self.addCleanup(ep.close)
        return ep

    def payloads(self, ep, stream_id):
        return [p.payload for _, p in list(ep.received) if p.stream_id == stream_id]


class TestReliableDelivery(EndpointPair):
    loss_rate = 0.10      # 10% gói (dữ liệu lẫn ACK) bị bỏ ở mỗi chiều

    def test_all_packets_arrive_in_order_exactly_once(self):
        a, b = self.make_endpoint(), self.make_endpoint()
        expected = [f"msg-{i}".encode() for i in range(300)]
        for p in expected:
            self.assertTrue(a.send(b.addr, data_packet(0x00010002, p)))
        self.assertTrue(a.wait_until_acked(b.addr, 0x00010002, timeout=30))
        self.assertTrue(wait_until(lambda: len(self.payloads(b, 0x00010002)) == 300))
        self.assertEqual(self.payloads(b, 0x00010002), expected)
        self.assertGreater(a.stats["retransmitted"], 0)        # đã có gửi lại
        self.assertGreater(b.stats["duplicates"], 0)           # ACK mất -> gói trùng được ACK lại, không giao lại
        info = a.stream_info(b.addr, 0x00010002)
        self.assertEqual(info["acked"], 300)
        self.assertGreater(info["loss_events"], 0)             # CUBIC đã phản ứng với mất gói


class DropFirstTransmission(ReliableEndpoint):
    """Bỏ lần gửi ĐẦU TIÊN của các gói (stream_id, seq) chỉ định - giả lập mất đúng một gói."""
    drop = set()

    def _sendto(self, pkt, addr):
        key = (pkt.stream_id, pkt.seq_num)
        if pkt.msg_type != MessageType.PACKET_ACK and key in self.drop and not pkt.has_flag(PacketFlag.RET):
            return
        super()._sendto(pkt, addr)


class TestSelectiveRepeatAndHoL(EndpointPair):
    def test_fast_retransmit_without_waiting_timeout(self):
        DropFirstTransmission.drop = {(0x00010004, 0)}
        a, b = self.make_endpoint(DropFirstTransmission), self.make_endpoint()
        start = time.monotonic()
        for i in range(8):
            a.send(b.addr, data_packet(0x00010004, bytes([i])))
        self.assertTrue(a.wait_until_acked(b.addr, 0x00010004, timeout=5))
        self.assertLess(time.monotonic() - start, config.RETRANSMIT_TIMEOUT / 2)   # không phải chờ RTO
        self.assertEqual((a.stats["retransmitted"], a.stats["fast_retransmitted"]), (1, 1))
        self.assertTrue(wait_until(lambda: len(self.payloads(b, 0x00010004)) == 8))
        self.assertEqual(self.payloads(b, 0x00010004), [bytes([i]) for i in range(8)])

    def test_only_lost_packet_is_retransmitted(self):
        DropFirstTransmission.drop = {(0x00010003, 2)}
        a, b = self.make_endpoint(DropFirstTransmission), self.make_endpoint()
        for i in range(6):
            a.send(b.addr, data_packet(0x00010003, bytes([i])))
        self.assertTrue(a.wait_until_acked(b.addr, 0x00010003, timeout=5))
        self.assertEqual(a.stats["retransmitted"], 1)          # chỉ gửi lại đúng seq=2
        self.assertTrue(wait_until(lambda: len(self.payloads(b, 0x00010003)) == 6))
        self.assertEqual(self.payloads(b, 0x00010003), [bytes([i]) for i in range(6)])

    def test_loss_on_file_stream_does_not_block_chat_stream(self):
        FILE, CHAT = 0x00010003, 0x00010002
        DropFirstTransmission.drop = {(FILE, 0)}
        a, b = self.make_endpoint(DropFirstTransmission), self.make_endpoint()
        # Chỉ 3 chunk: seq 0 mất, 1-2 đến -> chưa đủ 3 ACK để Fast Retransmit, phải chờ timeout 0.5 s
        for i in range(3):
            a.send(b.addr, data_packet(FILE, b"chunk%d" % i))
        a.send(b.addr, data_packet(CHAT, b"hello"))

        self.assertTrue(wait_until(lambda: self.payloads(b, CHAT) == [b"hello"], timeout=1))
        self.assertEqual(self.payloads(b, FILE), [])           # luồng file đang chờ seq=0 bị mất
        self.assertTrue(wait_until(lambda: len(self.payloads(b, FILE)) == 3, timeout=3))
        chat_time = next(t for t, p in b.received if p.stream_id == CHAT)
        file_time = next(t for t, p in b.received if p.stream_id == FILE)
        self.assertGreater(file_time - chat_time, config.RETRANSMIT_TIMEOUT * 0.8)   # chat không phải đợi gửi lại


class TestWindowAndFailure(EndpointPair):
    def test_window_limits_packets_in_flight(self):
        a = self.make_endpoint()
        dead = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)   # nhận nhưng không bao giờ ACK
        dead.bind(("127.0.0.1", 0))
        self.addCleanup(dead.close)
        for i in range(100):
            a.send(dead.getsockname(), data_packet(0x00010002, b"x"))
        info = a.stream_info(dead.getsockname(), 0x00010002)
        self.assertEqual(info["in_flight"], config.INITIAL_WINDOW_SIZE)
        self.assertEqual(info["pending"], 100 - config.INITIAL_WINDOW_SIZE)
        self.assertFalse(a.wait_for_capacity(dead.getsockname(), 0x00010002, limit=50, timeout=0.2))

    def test_stream_fails_after_max_retries(self):
        failures = []
        a = self.make_endpoint(on_failure=lambda addr, sid, reason: failures.append((addr, sid)))
        dead = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        dead.bind(("127.0.0.1", 0))
        self.addCleanup(dead.close)
        a.send(dead.getsockname(), data_packet(0x00010002, b"x"))
        limit = config.RETRANSMIT_TIMEOUT * (config.MAX_RETRIES + 2)
        self.assertTrue(wait_until(lambda: failures, timeout=limit))
        self.assertEqual(failures, [(dead.getsockname(), 0x00010002)])
        self.assertFalse(a.send(dead.getsockname(), data_packet(0x00010002, b"y")))   # luồng hỏng: bỏ gói mới

    def test_unreliable_and_filter(self):
        got = []
        b = self.make_endpoint(on_unreliable=lambda addr, pkt: got.append(pkt.msg_type),
                               accept_from=lambda addr: addr[1] != 9)
        a = self.make_endpoint()
        a.send_unreliable(b.addr, Packet(MessageType.HEARTBEAT))
        self.assertTrue(wait_until(lambda: got == [MessageType.HEARTBEAT], timeout=1))
        self.assertEqual(b.stats["acks_sent"], 0)              # HEARTBEAT không cần ACK


if __name__ == "__main__":
    unittest.main()
