"""
Kênh UDP Streaming của Server: định tuyến tin nhắn và file (Step 5, 6).

Độ tin cậy theo từng chặng (hop-by-hop, specification mục 0 quyết định 5):
- Chặng Client -> Server: ReliableEndpoint của Server ACK cho người gửi.
- Chặng Server -> Client: Server tự gửi tin cậy tới từng người nhận (seq_num riêng cho mỗi người nhận,
  stream_id giữ nguyên). Payload đã mã hóa được chuyển tiếp NGUYÊN VẸN, Server chỉ giải mã các gói JSON
  để đọc `sender` / `recipient`.

Bảng định tuyến file: khi nhận FILE_INIT, Server lưu 2 chiều
    (địa chỉ người gửi, stream_id) -> người nhận   và   (địa chỉ người nhận, stream_id) -> người gửi
để chuyển tiếp FILE_CHUNK (payload nhị phân, không có trường người nhận), FILE_ACCEPT, FILE_END.
"""

from __future__ import annotations

import logging
import socket
import threading
from typing import Callable

import config
from protocol.crypto import open_json
from protocol.packet import MessageType, Packet, PacketError, PacketFlag
from protocol.reliable_udp import ReliableEndpoint
from server.auth_tracker import PeerInfo, PeerRegistry

log = logging.getLogger("server.udp")

Addr = tuple[str, int]
FILE_FOLLOWUP_TYPES = (MessageType.FILE_ACCEPT, MessageType.FILE_CHUNK, MessageType.FILE_END)


def _without_ret(flags: PacketFlag) -> PacketFlag:
    """Gói chuyển tiếp là gói gửi lần đầu trên chặng mới: bỏ cờ RET của chặng trước."""
    return PacketFlag(int(flags) & ~int(PacketFlag.RET) & 0xFF)


class StreamRouter:
    def __init__(self, registry: PeerRegistry, host: str = config.SERVER_BIND_HOST,
                 port: int = config.UDP_STREAM_PORT, loss_rate: float = config.SIMULATED_LOSS_RATE):
        self.registry = registry
        self.host = host
        self.port = port
        self.loss_rate = loss_rate
        self.endpoint: ReliableEndpoint | None = None

        # Gửi ERROR qua TCP: (username, code, message, stream_id) -> bool. main.py gán ConnectionManager.send_error.
        self.send_error: Callable[[str, str, str, int], bool] = lambda *args: False

        self._lock = threading.Lock()
        self._file_routes: dict[tuple[Addr, int], str] = {}     # (địa chỉ nguồn, stream_id) -> username đích
        self._origin: dict[tuple[Addr, int], str] = {}          # (địa chỉ đích, stream_id) -> username người gửi gốc

    # ================================================================== vòng đời
    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind((self.host, self.port))
        self.port = sock.getsockname()[1]
        self.endpoint = ReliableEndpoint(
            sock,
            on_packet=self._on_packet,
            on_unreliable=self._on_unreliable,
            on_failure=self._on_failure,
            accept_from=lambda addr: self.registry.get_by_udp(addr) is not None,   # chỉ Client đã đăng nhập
            loss_rate=self.loss_rate,
            name="server-udp",
        )
        self.endpoint.start()
        log.info("Kênh UDP Streaming lắng nghe tại %s:%d (giả lập mất gói %.0f%%)",
                 self.host, self.port, self.loss_rate * 100)

    def stop(self) -> None:
        if self.endpoint:
            self.endpoint.close()

    # ================================================================== Client rời phòng
    def on_peer_left(self, peer: PeerInfo) -> None:
        """Gọi bởi ConnectionManager sau khi xóa Client: dọn trạng thái UDP và hủy các phiên file dang dở."""
        if self.endpoint:
            self.endpoint.close_peer(peer.udp_addr)
        aborted: list[tuple[str, int]] = []
        with self._lock:
            for (addr, sid), dst in list(self._file_routes.items()):
                if addr == peer.udp_addr:
                    aborted.append((dst, sid))          # đối phương của phiên file
                if addr == peer.udp_addr or dst == peer.username:
                    del self._file_routes[(addr, sid)]
            for key in [k for k in self._origin if k[0] == peer.udp_addr]:
                del self._origin[key]
        for other, sid in aborted:
            log.info("[FILE] Hủy luồng %#010x vì %s rời phòng", sid, peer.username)
            self.send_error(other, "TRANSFER_ABORTED", f"{peer.username} đã rời phòng, phiên truyền file bị hủy.", sid)

    # ================================================================== callback của ReliableEndpoint
    def _on_unreliable(self, addr: Addr, pkt: Packet) -> None:
        if pkt.msg_type == MessageType.HEARTBEAT:
            self.registry.touch(addr)

    def _on_packet(self, addr: Addr, pkt: Packet) -> None:
        sender = self.registry.get_by_udp(addr)
        if sender is None or not sender.ready:
            return
        if pkt.msg_type in (MessageType.MSG_BROADCAST, MessageType.MSG_UNICAST):
            self._route_message(sender, pkt)
        elif pkt.msg_type == MessageType.FILE_INIT:
            self._route_file_init(sender, pkt)
        elif pkt.msg_type in FILE_FOLLOWUP_TYPES:
            self._route_file_followup(sender, pkt)
        else:
            log.debug("Bỏ qua %r từ %s", pkt, sender.username)

    def _on_failure(self, addr: Addr, stream_id: int, reason: str) -> None:
        """Gửi tới một Client quá MAX_RETRIES: báo DELIVERY_FAILED cho người gửi gốc."""
        dst = self.registry.get_by_udp(addr)
        with self._lock:
            origin = self._origin.pop((addr, stream_id), None)
        if origin and (dst is None or origin != dst.username):
            target = dst.username if dst else f"{addr[0]}:{addr[1]}"
            self.send_error(origin, "DELIVERY_FAILED", f"Không chuyển được dữ liệu tới {target} ({reason}).", stream_id)

    # ================================================================== định tuyến tin nhắn
    def _route_message(self, sender: PeerInfo, pkt: Packet) -> None:
        data = self._read_json(sender, pkt)
        if data is None:
            return
        if pkt.msg_type == MessageType.MSG_BROADCAST:
            if data.get("recipient") != "ALL":
                self.send_error(sender.username, "BAD_REQUEST", "MSG_BROADCAST phải có recipient = ALL.", pkt.stream_id)
                return
            targets = [p for p in self.registry.ready_peers() if p.username != sender.username]
        else:
            target = self._lookup_recipient(sender, data.get("recipient"), pkt.stream_id)
            if target is None:
                return
            targets = [target]

        for target in targets:
            self._forward(pkt, target, origin=sender.username)
        log.info("[MSG] %s -> %s (%d người nhận, luồng %#010x)", sender.username,
                 data.get("recipient"), len(targets), pkt.stream_id)

    # ================================================================== định tuyến file
    def _route_file_init(self, sender: PeerInfo, pkt: Packet) -> None:
        data = self._read_json(sender, pkt)
        if data is None:
            return
        target = self._lookup_recipient(sender, data.get("recipient"), pkt.stream_id)
        if target is None:
            return
        with self._lock:
            self._file_routes[(sender.udp_addr, pkt.stream_id)] = target.username
            self._file_routes[(target.udp_addr, pkt.stream_id)] = sender.username
        log.info("[FILE] %s -> %s: %s (%s byte, %s mảnh, luồng %#010x)", sender.username, target.username,
                 data.get("filename"), data.get("filesize"), data.get("total_chunks"), pkt.stream_id)
        self._forward(pkt, target, origin=sender.username)

    def _route_file_followup(self, sender: PeerInfo, pkt: Packet) -> None:
        with self._lock:
            dst_name = self._file_routes.get((sender.udp_addr, pkt.stream_id))
        target = self.registry.get(dst_name) if dst_name else None
        if target is None:
            log.debug("Không có tuyến file cho %r từ %s", pkt, sender.username)
            return
        self._forward(pkt, target, origin=sender.username)

        # Kết thúc phiên: bên nhận từ chối (FILE_ACCEPT accepted=false) hoặc báo kết quả (FILE_END|ACK)
        finished = pkt.msg_type == MessageType.FILE_END and pkt.has_flag(PacketFlag.ACK)
        if pkt.msg_type == MessageType.FILE_ACCEPT:
            data = self._read_json(sender, pkt, check_sender=False)
            finished = data is not None and not data.get("accepted")
        if finished:
            with self._lock:
                self._file_routes.pop((sender.udp_addr, pkt.stream_id), None)
                self._file_routes.pop((target.udp_addr, pkt.stream_id), None)
            if pkt.msg_type == MessageType.FILE_END:
                status = (self._read_json(sender, pkt, check_sender=False) or {}).get("status")
                log.info("[FILE] Luồng %#010x kết thúc: %s báo %s", pkt.stream_id, sender.username, status)

    # ================================================================== tiện ích
    def _forward(self, pkt: Packet, target: PeerInfo, origin: str) -> None:
        out = Packet(pkt.msg_type, pkt.payload, _without_ret(pkt.flags), stream_id=pkt.stream_id)
        with self._lock:
            self._origin[(target.udp_addr, pkt.stream_id)] = origin
        self.endpoint.send(target.udp_addr, out)

    def _lookup_recipient(self, sender: PeerInfo, recipient, stream_id: int) -> PeerInfo | None:
        target = self.registry.get(recipient) if isinstance(recipient, str) else None
        if target is None or not target.ready or target.username == sender.username:
            self.send_error(sender.username, "PEER_NOT_FOUND", f"Người dùng {recipient!r} không online.", stream_id)
            return None
        return target

    def _read_json(self, sender: PeerInfo, pkt: Packet, check_sender: bool = True) -> dict | None:
        """Giải mã payload JSON; kiểm tra trường `sender` khớp với địa chỉ UDP nguồn (chống giả mạo tên)."""
        try:
            data = open_json(pkt)
        except PacketError as exc:
            log.warning("%s gửi %s không đọc được: %s", sender.username, pkt.msg_type.name, exc)
            self.send_error(sender.username, "BAD_REQUEST", f"{pkt.msg_type.name} không hợp lệ.", pkt.stream_id)
            return None
        if check_sender and pkt.msg_type != MessageType.FILE_ACCEPT and data.get("sender") != sender.username:
            log.warning("%s giả mạo sender=%r", sender.username, data.get("sender"))
            self.send_error(sender.username, "BAD_REQUEST", "Trường sender không khớp với người gửi.", pkt.stream_id)
            return None
        return data
