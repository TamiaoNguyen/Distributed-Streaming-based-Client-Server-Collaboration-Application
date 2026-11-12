"""
Điều khiển tắc nghẽn CUBIC đơn giản hóa (docs/protocol_specification/specification.md, mục 5.4).

Mỗi luồng gửi (theo từng chặng) có một bộ CubicCongestionControl riêng:
- Slow start (cwnd < ssthresh): mỗi ACK cộng 1  -> cửa sổ tăng gấp đôi sau mỗi vòng.
- Congestion avoidance (cwnd >= ssthresh): cwnd = max(W_cubic, W_tcp), trong đó
    W_cubic = W_max + C*(t - K)^3, K = cbrt(W_max*(1-beta)/C), t = số giây kể từ lần mất gói gần nhất;
    W_tcp  += 1/cwnd mỗi ACK (tăng 1 gói mỗi vòng RTT như Reno) - "vùng thân thiện TCP" của RFC 8312.
  Trên LAN RTT rất nhỏ nên W_tcp giúp cửa sổ hồi phục nhanh; W_cubic thắng khi RTT lớn.
- Mất gói (timeout): W_max = cwnd; cwnd = ssthresh = max(MIN, cwnd*beta).
Phạm vi: chỉ dùng timeout để phát hiện mất gói, không ước lượng RTT (xem specification mục 5.4).
"""

from __future__ import annotations

import time

import config


class CubicCongestionControl:
    def __init__(
        self,
        initial_window: int = config.INITIAL_WINDOW_SIZE,
        min_window: int = config.MIN_WINDOW_SIZE,
        max_window: int = config.MAX_WINDOW_SIZE,
        beta: float = config.CUBIC_BETA,
        c: float = config.CUBIC_C,
        clock=time.monotonic,
    ):
        self.min_window = min_window
        self.max_window = max_window
        self.beta = beta
        self.c = c
        self._clock = clock

        self.cwnd = float(initial_window)
        self.ssthresh = float(max_window)
        self.w_max = float(max_window)
        self.k = 0.0
        self.w_tcp = float(initial_window)
        self.epoch_start: float | None = None   # thời điểm bắt đầu chu kỳ CUBIC (lần mất gói gần nhất)
        self.loss_events = 0

    @property
    def window(self) -> int:
        """Số gói được phép (trong [min_window, max_window])."""
        return int(self._clamp(self.cwnd))

    @property
    def phase(self) -> str:
        return "slow_start" if self.cwnd < self.ssthresh else "congestion_avoidance"

    def on_ack(self) -> None:
        """Gọi khi một gói (gửi lần đầu, không phải gói gửi lại) được ACK."""
        if self.cwnd < self.ssthresh:
            self.cwnd = self._clamp(self.cwnd + 1)
            return
        if self.epoch_start is None:
            # Vào congestion avoidance khi chưa từng mất gói: lấy cwnd hiện tại làm W_max
            self.epoch_start = self._clock()
            self.w_max = self.cwnd
            self.w_tcp = self.cwnd
            self.k = 0.0
        t = self._clock() - self.epoch_start
        w_cubic = self.w_max + self.c * (t - self.k) ** 3
        self.w_tcp += 1.0 / self.cwnd
        self.cwnd = self._clamp(max(w_cubic, self.w_tcp))

    def on_loss(self) -> None:
        """Gọi khi phát hiện mất gói (timeout). Bên gọi đảm bảo tối đa 1 lần cho mỗi RTO."""
        self.loss_events += 1
        self.w_max = self.cwnd
        self.cwnd = self.ssthresh = self._clamp(self.cwnd * self.beta)
        self.w_tcp = self.cwnd
        self.k = (self.w_max * (1 - self.beta) / self.c) ** (1 / 3)
        self.epoch_start = self._clock()

    def _clamp(self, value: float) -> float:
        return max(float(self.min_window), min(float(self.max_window), value))

    def __repr__(self) -> str:
        return f"<CUBIC cwnd={self.cwnd:.1f} ssthresh={self.ssthresh:.1f} phase={self.phase}>"
