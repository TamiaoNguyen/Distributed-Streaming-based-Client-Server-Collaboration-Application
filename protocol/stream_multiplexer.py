"""
Ghép kênh nhiều luồng logic trên một socket UDP (chống Head-of-Line blocking).

- ReceiveBuffer: bộ đệm nhận của MỘT luồng theo một chiều (Selective Repeat): giữ gói đến sớm,
  giao lên tầng trên các gói liên tiếp bắt đầu từ `expected`.
- StreamMultiplexer: ánh xạ (địa chỉ nguồn, stream_id) -> ReceiveBuffer. Mất gói ở luồng A chỉ
  làm luồng A phải chờ; gói của luồng B vẫn được giao ngay.
- StreamIdAllocator: cấp stream_id = (client_id << 16) | n cho các luồng do Client mở.
"""

from __future__ import annotations

import threading

import config
from protocol.packet import Packet, make_stream_id

Addr = tuple[str, int]

BROADCAST_LOCAL_ID = 1   # n = 1: luồng chat broadcast của mỗi Client (specification mục 5.2)


class ReceiveBuffer:
    """Bộ đệm nhận Selective Repeat với cửa sổ nhận cố định (flow control)."""

    def __init__(self, window: int = config.MAX_WINDOW_SIZE):
        self.window = window
        self.expected = 0                    # seq nhỏ nhất chưa giao lên tầng trên
        self._buffer: dict[int, Packet] = {}

    def accept(self, packet: Packet) -> tuple[bool, list[Packet], bool]:
        """
        Xử lý một gói dữ liệu vừa đến.
        Trả về (có_gửi_ACK, danh_sách_gói_giao_lên_theo_thứ_tự, là_gói_trùng).
        - seq < expected hoặc đã có trong bộ đệm: gói trùng -> vẫn ACK (ACK cũ có thể đã mất), không giao lại.
        - seq ngoài cửa sổ [expected, expected + window): bỏ, không ACK.
        """
        seq = packet.seq_num
        if seq < self.expected or seq in self._buffer:
            return True, [], True
        if seq >= self.expected + self.window:
            return False, [], False

        self._buffer[seq] = packet
        deliverable = []
        while self.expected in self._buffer:
            deliverable.append(self._buffer.pop(self.expected))
            self.expected += 1
        return True, deliverable, False

    @property
    def buffered(self) -> int:
        """Số gói đến sớm đang chờ gói còn thiếu."""
        return len(self._buffer)


class StreamMultiplexer:
    def __init__(self, window: int = config.MAX_WINDOW_SIZE):
        self.window = window
        self._streams: dict[tuple[Addr, int], ReceiveBuffer] = {}
        self._lock = threading.Lock()

    def on_data(self, addr: Addr, packet: Packet) -> tuple[bool, list[Packet], bool]:
        with self._lock:
            key = (addr, packet.stream_id)
            buf = self._streams.get(key)
            if buf is None:
                buf = self._streams[key] = ReceiveBuffer(self.window)
            return buf.accept(packet)

    def close_peer(self, addr: Addr) -> None:
        with self._lock:
            for key in [k for k in self._streams if k[0] == addr]:
                del self._streams[key]

    def __len__(self) -> int:
        with self._lock:
            return len(self._streams)


class StreamIdAllocator:
    """Cấp stream_id duy nhất toàn hệ thống cho các luồng do một Client mở."""

    def __init__(self, client_id: int):
        self.client_id = client_id
        self._next_local = BROADCAST_LOCAL_ID + 1
        self._lock = threading.Lock()

    @property
    def broadcast_stream_id(self) -> int:
        return make_stream_id(self.client_id, BROADCAST_LOCAL_ID)

    def new_stream_id(self) -> int:
        with self._lock:
            if self._next_local > 0xFFFF:
                raise RuntimeError("Đã dùng hết 65535 luồng trong phiên này, hãy đăng nhập lại.")
            local_id = self._next_local
            self._next_local += 1
        return make_stream_id(self.client_id, local_id)
