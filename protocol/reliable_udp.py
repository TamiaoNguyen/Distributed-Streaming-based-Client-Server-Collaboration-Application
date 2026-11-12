"""
Truyền tin cậy trên UDP: Sliding Window + Selective Repeat + CUBIC.

Mỗi socket UDP (1 ở Server, 1 ở mỗi Client) được bọc bởi MỘT ReliableEndpoint, gồm 2 luồng:
- Luồng nhận (_recv_loop): đọc datagram, xử lý PACKET_ACK, ACK + sắp xếp gói dữ liệu qua
  StreamMultiplexer rồi gọi on_packet() theo đúng thứ tự TRONG TỪNG LUỒNG.
- Luồng timer (_timer_loop): gói nào quá RETRANSMIT_TIMEOUT chưa được ACK thì gửi lại ĐÚNG gói đó
  (cờ RET). Quá MAX_RETRIES lần thì luồng bị đánh dấu hỏng và gọi on_failure().
- Fast Retransmit (_on_ack): vì mỗi ACK xác nhận đúng một gói, khi đã có FAST_RETRANSMIT_THRESHOLD gói
  SAU gói s được ACK mà s vẫn chưa có ACK, s gần như chắc chắn đã mất -> gửi lại ngay, không chờ timeout.

Quy ước trên dây:
- stream_id = 0 : gói không tin cậy (HEARTBEAT) -> on_unreliable(), không đánh số, không ACK.
- stream_id != 0: gói tin cậy; seq_num do endpoint cấp, bắt đầu từ 0 cho mỗi (địa chỉ đích, stream_id).
- PACKET_ACK (stream_id, ack_num = seq) xác nhận đúng một gói.

send() KHÔNG BAO GIỜ CHẶN: gói được xếp hàng và gửi khi cửa sổ cho phép. Nhờ vậy Server có thể chuyển tiếp
ngay trên luồng nhận mà không deadlock. Luồng gửi file dùng wait_for_capacity() để tự điều tiết.
Callback (on_packet, on_unreliable, on_failure) chạy trên luồng nội bộ: phải xử lý nhanh, không được chặn.
"""

from __future__ import annotations

import logging
import random
import socket
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable

import config
from protocol.congestion_control import CubicCongestionControl
from protocol.packet import CONTROL_STREAM_ID, MessageType, Packet, PacketError, PacketFlag
from protocol.stream_multiplexer import StreamMultiplexer
from protocol.tcp_channel import describe_socket_error

log = logging.getLogger("protocol.rudp")

Addr = tuple[str, int]
TIMER_TICK = 0.05          # chu kỳ luồng timer quét gói quá hạn (giây)
RECV_POLL_INTERVAL = 0.5   # recvfrom() thức dậy định kỳ để kiểm tra cờ dừng
SOCKET_BUFFER_SIZE = 1 << 20


@dataclass
class _InFlight:
    packet: Packet
    sent_at: float
    tx_id: int                   # thứ tự lần phát gần nhất (tăng dần trên toàn endpoint)
    retries: int = 0
    acked_after: int = 0         # số gói seq lớn hơn, phát SAU gói này, đã được ACK


class _SendStream:
    """Trạng thái gửi của một luồng theo một chiều (tới một địa chỉ đích)."""

    def __init__(self):
        self.next_seq = 0
        self.unacked: dict[int, _InFlight] = {}
        self.pending: deque[Packet] = deque()      # gói chờ cửa sổ có chỗ
        self.cc = CubicCongestionControl()
        self.failed = False
        self.acked = 0
        self.last_loss = float("-inf")

    @property
    def window(self) -> int:
        return min(self.cc.window, config.MAX_WINDOW_SIZE)

    @property
    def base(self) -> int:
        """seq nhỏ nhất chưa được ACK (đáy cửa sổ trượt)."""
        return min(self.unacked) if self.unacked else self.next_seq

    def can_send(self) -> bool:
        # Selective Repeat: chỉ gửi seq nằm trong [base, base + window) để bên nhận chắc chắn chấp nhận
        return self.next_seq - self.base < self.window

    @property
    def backlog(self) -> int:
        return len(self.pending) + len(self.unacked)


class ReliableEndpoint:
    def __init__(
        self,
        sock: socket.socket,
        on_packet: Callable[[Addr, Packet], None],
        on_unreliable: Callable[[Addr, Packet], None] | None = None,
        on_failure: Callable[[Addr, int, str], None] | None = None,
        accept_from: Callable[[Addr], bool] | None = None,
        loss_rate: float = config.SIMULATED_LOSS_RATE,
        name: str = "udp",
    ):
        self.sock = sock
        self.on_packet = on_packet
        self.on_unreliable = on_unreliable
        self.on_failure = on_failure
        self.accept_from = accept_from
        self.loss_rate = loss_rate
        self.name = name

        self.mux = StreamMultiplexer()
        self._streams: dict[tuple[Addr, int], _SendStream] = {}
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._tx_counter = 0
        self.stats = {
            "sent": 0, "retransmitted": 0, "fast_retransmitted": 0, "acks_sent": 0, "received": 0,
            "duplicates": 0, "corrupted": 0, "sim_dropped": 0, "failed_streams": 0,
        }

    # ================================================================== vòng đời
    def start(self) -> None:
        for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
            try:
                self.sock.setsockopt(socket.SOL_SOCKET, opt, SOCKET_BUFFER_SIZE)
            except OSError:
                pass
        self.sock.settimeout(RECV_POLL_INTERVAL)
        threading.Thread(target=self._recv_loop, name=f"{self.name}-recv", daemon=True).start()
        threading.Thread(target=self._timer_loop, name=f"{self.name}-timer", daemon=True).start()

    def close(self) -> None:
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        try:
            self.sock.close()
        except OSError:
            pass

    # ================================================================== API gửi
    def send(self, addr: Addr, packet: Packet) -> bool:
        """
        Gửi tin cậy một gói (stream_id != 0). seq_num được endpoint cấp.
        Trả về False nếu endpoint đã đóng hoặc luồng đã hỏng (gói bị bỏ).
        """
        if packet.stream_id == CONTROL_STREAM_ID:
            raise ValueError("Gói tin cậy phải có stream_id khác 0.")
        if len(packet.payload) > config.MAX_UDP_PAYLOAD:
            raise PacketError(f"Payload {len(packet.payload)} B vượt MAX_UDP_PAYLOAD = {config.MAX_UDP_PAYLOAD} B.")
        with self._cond:
            if self._stop.is_set():
                return False
            key = (addr, packet.stream_id)
            stream = self._streams.get(key)
            if stream is None:
                stream = self._streams[key] = _SendStream()
            if stream.failed:
                return False
            stream.pending.append(packet)
            self._pump(addr, stream)
        return True

    def send_unreliable(self, addr: Addr, packet: Packet) -> None:
        """Gửi một gói không cần ACK (HEARTBEAT)."""
        self._sendto(packet, addr)

    def wait_for_capacity(self, addr: Addr, stream_id: int, limit: int | None = None,
                          timeout: float | None = None) -> bool:
        """
        Chặn tới khi luồng còn ít hơn `limit` gói chưa xong (đang chờ + đang bay).
        Dùng cho luồng gửi file để không đọc cả file vào bộ nhớ. KHÔNG gọi từ callback.
        Trả về False nếu luồng hỏng, endpoint đóng hoặc hết thời gian.
        """
        limit = limit or config.MAX_WINDOW_SIZE
        return self._wait(addr, stream_id, lambda s: s.backlog < limit, timeout)

    def wait_until_acked(self, addr: Addr, stream_id: int, timeout: float | None = None) -> bool:
        """Chặn tới khi mọi gói đã gửi trên luồng được ACK."""
        return self._wait(addr, stream_id, lambda s: s.backlog == 0, timeout)

    def _wait(self, addr, stream_id, ready, timeout) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            while True:
                if self._stop.is_set():
                    return False
                stream = self._streams.get((addr, stream_id))
                if stream is None:
                    return True
                if stream.failed:
                    return False
                if ready(stream):
                    return True
                remaining = 0.5 if deadline is None else deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(min(remaining, 0.5))

    # ================================================================== truy vấn / dọn dẹp
    def stream_info(self, addr: Addr, stream_id: int) -> dict | None:
        with self._cond:
            s = self._streams.get((addr, stream_id))
            if s is None:
                return None
            return {"sent": s.next_seq, "acked": s.acked, "in_flight": len(s.unacked),
                    "pending": len(s.pending), "cwnd": s.window,
                    "loss_events": s.cc.loss_events, "failed": s.failed}

    def close_peer(self, addr: Addr) -> None:
        """Xóa mọi trạng thái gửi/nhận với một địa chỉ (khi Client rời phòng)."""
        with self._cond:
            for key in [k for k in self._streams if k[0] == addr]:
                del self._streams[key]
            self._cond.notify_all()
        self.mux.close_peer(addr)

    # ================================================================== nội bộ: gửi
    def _pump(self, addr: Addr, stream: _SendStream) -> None:
        """Gửi các gói đang chờ khi cửa sổ còn chỗ. Phải giữ self._cond."""
        while stream.pending and stream.can_send():
            pkt = stream.pending.popleft()
            pkt.seq_num = stream.next_seq
            stream.next_seq += 1
            self._tx_counter += 1
            stream.unacked[pkt.seq_num] = _InFlight(pkt, time.monotonic(), self._tx_counter)
            self.stats["sent"] += 1
            self._sendto(pkt, addr)

    def _sendto(self, pkt: Packet, addr: Addr) -> None:
        data = pkt.to_bytes()
        if self.loss_rate and random.random() < self.loss_rate:
            self.stats["sim_dropped"] += 1
            log.debug("[%s] (giả lập mất gói) bỏ %r -> %s:%d", self.name, pkt, *addr)
            return
        try:
            self.sock.sendto(data, addr)
        except OSError as exc:
            if not self._stop.is_set():
                log.debug("[%s] sendto %s:%d lỗi: %s", self.name, *addr, describe_socket_error(exc))

    def _retransmit(self, addr: Addr, stream: _SendStream, inflight: _InFlight, now: float) -> None:
        """Gửi lại đúng một gói (cờ RET) và báo mất gói cho CUBIC. Phải giữ self._cond."""
        self._tx_counter += 1
        inflight.tx_id = self._tx_counter
        inflight.retries += 1
        inflight.sent_at = now
        inflight.acked_after = 0
        inflight.packet.flags |= PacketFlag.RET
        self.stats["retransmitted"] += 1
        self._sendto(inflight.packet, addr)
        # Giảm cwnd tối đa 1 lần cho mỗi RTO, tránh cắt cửa sổ liên tục khi mất nhiều gói cùng lúc
        if now - stream.last_loss >= config.RETRANSMIT_TIMEOUT:
            stream.cc.on_loss()
            stream.last_loss = now

    def _timer_loop(self) -> None:
        while not self._stop.wait(TIMER_TICK):
            failures: list[tuple[Addr, int, str]] = []
            now = time.monotonic()
            with self._cond:
                for (addr, sid), stream in self._streams.items():
                    if stream.failed or not stream.unacked:
                        continue
                    for seq in sorted(stream.unacked):
                        inflight = stream.unacked[seq]
                        if now - inflight.sent_at < config.RETRANSMIT_TIMEOUT:
                            continue
                        if inflight.retries >= config.MAX_RETRIES:
                            stream.failed = True
                            stream.unacked.clear()
                            stream.pending.clear()
                            failures.append((addr, sid, f"gói seq={seq} quá {config.MAX_RETRIES} lần gửi lại không có ACK"))
                            break
                        self._retransmit(addr, stream, inflight, now)
                if failures:
                    self._cond.notify_all()

            for addr, sid, reason in failures:
                self.stats["failed_streams"] += 1
                log.warning("[%s] Luồng %#010x tới %s:%d hỏng: %s", self.name, sid, *addr, reason)
                self._safe_callback(self.on_failure, addr, sid, reason)

    # ================================================================== nội bộ: nhận
    def _recv_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(config.UDP_RECV_SIZE)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue      # Windows: ICMP port unreachable của một lần sendto trước
            except OSError as exc:
                if self._stop.is_set() or self.sock.fileno() == -1:
                    break
                log.warning("[%s] recvfrom() lỗi: %s", self.name, describe_socket_error(exc))
                continue

            try:
                pkt = Packet.from_bytes(data)
            except PacketError as exc:
                self.stats["corrupted"] += 1
                log.debug("[%s] Bỏ datagram hỏng từ %s:%d: %s", self.name, *addr, exc)
                continue
            if self.accept_from is not None and not self.accept_from(addr):
                log.debug("[%s] Bỏ gói từ địa chỉ lạ %s:%d", self.name, *addr)
                continue
            self.stats["received"] += 1
            self._handle(pkt, addr)

    def _handle(self, pkt: Packet, addr: Addr) -> None:
        if pkt.msg_type == MessageType.PACKET_ACK:
            self._on_ack(addr, pkt.stream_id, pkt.ack_num)
            return
        if pkt.stream_id == CONTROL_STREAM_ID:
            self._safe_callback(self.on_unreliable, addr, pkt)
            return

        send_ack, deliverable, duplicate = self.mux.on_data(addr, pkt)
        if send_ack:
            self.stats["acks_sent"] += 1
            self._sendto(Packet(MessageType.PACKET_ACK, flags=PacketFlag.ACK,
                                stream_id=pkt.stream_id, ack_num=pkt.seq_num), addr)
        if duplicate:
            self.stats["duplicates"] += 1
        for p in deliverable:
            self._safe_callback(self.on_packet, addr, p)

    def _on_ack(self, addr: Addr, stream_id: int, seq: int) -> None:
        with self._cond:
            stream = self._streams.get((addr, stream_id))
            if stream is None:
                return
            inflight = stream.unacked.pop(seq, None)
            if inflight is None:
                return        # ACK trùng (gói đã được ACK trước đó)
            stream.acked += 1
            if inflight.retries == 0:
                stream.cc.on_ack()   # Karn: không dùng ACK của gói gửi lại để tăng cửa sổ

            # Fast Retransmit: gói nhỏ hơn seq, phát TRƯỚC gói vừa được ACK, mà vẫn chưa có ACK.
            # Chỉ đếm ACK của gói phát sau lần phát gần nhất của gói cũ, để không gửi lại lặp vô ích.
            now = time.monotonic()
            for older_seq in [s for s in stream.unacked if s < seq]:
                older = stream.unacked[older_seq]
                if older.tx_id > inflight.tx_id:
                    continue
                older.acked_after += 1
                if older.acked_after >= config.FAST_RETRANSMIT_THRESHOLD and older.retries < config.MAX_RETRIES:
                    self.stats["fast_retransmitted"] += 1
                    self._retransmit(addr, stream, older, now)
            self._pump(addr, stream)
            self._cond.notify_all()

    def _safe_callback(self, callback, *args) -> None:
        if callback is None:
            return
        try:
            callback(*args)
        except Exception:  # noqa: BLE001 - lỗi ở tầng trên không được làm chết luồng mạng
            log.exception("[%s] Lỗi trong callback %s", self.name, getattr(callback, "__name__", callback))
