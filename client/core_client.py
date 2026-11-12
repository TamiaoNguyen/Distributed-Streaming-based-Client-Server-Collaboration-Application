"""
CoreClient: quản lý phiên kết nối của Client và các socket (tầng mạng, không chứa UI).

Vòng đời (docs/protocol_specification/state_diagrams.md, State Machine 1):
    DISCONNECTED -> CONNECTING -> HANDSHAKING -> AUTHENTICATING -> ONLINE -> CLOSING -> DISCONNECTED

Tầng UI (CLI / Web) không gọi socket trực tiếp: nó gọi các hàm public của CoreClient
(send_broadcast, send_private, send_file, transfers, status...) và đọc sự kiện từ hàng đợi `events`
(thread-safe). Mỗi sự kiện là ClientEvent(kind, data):
    "state"        data = ClientState mới
    "peer_list"    data = list[dict] (username, ip, udp_port)
    "message"      data = dict tin nhắn (sender, recipient, content, timestamp, kind = broadcast|private)
    "file"         data = dict trạng thái phiên truyền file (FileTransfer.to_dict())
    "error"        data = dict ERROR từ Server (code, message, stream_id)
    "disconnected" data = str lý do

Sau khi đăng nhập, mọi dữ liệu UDP đi qua một ReliableEndpoint (protocol/reliable_udp.py):
MessagingService xử lý MSG_*, FileTransferManager xử lý FILE_*.
"""

from __future__ import annotations

import logging
import queue
import socket
import threading
import time
from enum import Enum
from typing import Any, NamedTuple

import config
from client.file_streamer import FileTransfer, FileTransferManager
from client.messaging_service import MessagingService
from protocol.crypto import open_json, seal_json
from protocol.packet import MessageType, Packet, PacketError, PacketFlag
from protocol.reliable_udp import ReliableEndpoint
from protocol.stream_multiplexer import StreamIdAllocator
from protocol.tcp_channel import TCPChannel, describe_socket_error

log = logging.getLogger("client.core")

AUTH_FAIL_REASONS = {
    "USERNAME_TAKEN": "Tên đăng nhập đã có người dùng",
    "WRONG_PASSWORD": "Sai mật khẩu phòng",
    "INVALID_USERNAME": "Tên không hợp lệ (1-20 ký tự: chữ, số, _ . -; không dùng ALL/SERVER)",
    "INVALID_UDP_PORT": "Cổng UDP của Client không hợp lệ",
    "BAD_SESSION": "Sai session_id (handshake lỗi)",
    "SERVER_FULL": "Server đã đầy",
}


class ClientState(Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    HANDSHAKING = "HANDSHAKING"
    AUTHENTICATING = "AUTHENTICATING"
    ONLINE = "ONLINE"
    CLOSING = "CLOSING"


class ClientEvent(NamedTuple):
    kind: str
    data: Any


class ConnectionFailed(Exception):
    """Không vào được trạng thái ONLINE (Server tắt, sai mật khẩu, trùng tên...)."""


def discover_server(timeout: float = config.DISCOVERY_TIMEOUT, port: int = config.UDP_DISCOVERY_PORT,
                    targets: tuple[str, ...] = ("<broadcast>", "127.0.0.1")) -> tuple[str, int] | None:
    """
    Trạng thái DISCOVERING (tùy chọn, --discover): broadcast PEER_DISCOVER tới cổng 5002 và chờ
    PEER_DISCOVER|ACK đầu tiên. Gửi thêm tới 127.0.0.1 vì một số hệ điều hành không đưa gói broadcast
    về chính máy gửi. Trả về (IP Server, cổng TCP) hoặc None nếu hết thời gian.
    """
    request = Packet.from_json(MessageType.PEER_DISCOVER, {"protocol_version": config.PROTOCOL_VERSION})
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        for target in targets:
            try:
                sock.sendto(request.to_bytes(), (target, port))
            except OSError as exc:
                log.debug("Không gửi được PEER_DISCOVER tới %s: %s", target, describe_socket_error(exc))
        deadline = time.monotonic() + timeout
        while (remaining := deadline - time.monotonic()) > 0:
            sock.settimeout(remaining)
            try:
                data, addr = sock.recvfrom(config.UDP_RECV_SIZE)
                reply = Packet.from_bytes(data)
                if reply.msg_type == MessageType.PEER_DISCOVER and reply.has_flag(PacketFlag.ACK):
                    info = open_json(reply)
                    # Dùng địa chỉ nguồn của gói trả lời: luôn tới được, kể cả khi Server có nhiều card mạng
                    return addr[0], int(info.get("tcp_control_port", config.TCP_CONTROL_PORT))
            except socket.timeout:
                break
            except (PacketError, OSError, ValueError):
                continue
    return None


class CoreClient:
    def __init__(
        self,
        username: str,
        password: str = config.AUTH_PASSWORD,
        server_host: str = config.SERVER_HOST,
        tcp_port: int = config.TCP_CONTROL_PORT,
        download_dir: str = config.DOWNLOAD_DIR,
        loss_rate: float = config.SIMULATED_LOSS_RATE,
    ):
        self.username = username
        self.password = password
        self.server_host = server_host
        self.tcp_port = tcp_port

        self.events: queue.Queue[ClientEvent] = queue.Queue()
        self.state = ClientState.DISCONNECTED
        self.session_id: str | None = None
        self.client_id: int | None = None
        self.heartbeat_interval = config.HEARTBEAT_INTERVAL

        self._channel: TCPChannel | None = None
        self.udp_sock: socket.socket | None = None
        self.server_udp_addr: tuple[str, int] | None = None
        self.loss_rate = loss_rate
        self.endpoint: ReliableEndpoint | None = None
        self.streams: StreamIdAllocator | None = None
        self.messaging = MessagingService(self)
        self.files = FileTransferManager(self, download_dir)

        self._peers: list[dict] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()

    # ================================================================== API cho tầng UI
    @property
    def peers(self) -> list[dict]:
        with self._lock:
            return list(self._peers)

    @property
    def udp_port(self) -> int | None:
        return self.udp_sock.getsockname()[1] if self.udp_sock else None

    def status(self) -> dict:
        return {
            "state": self.state.value,
            "username": self.username,
            "client_id": self.client_id,
            "server": f"{self.server_host}:{self.tcp_port}",
            "server_udp": f"{self.server_udp_addr[0]}:{self.server_udp_addr[1]}" if self.server_udp_addr else None,
            "local_udp_port": self.udp_port,
            "online_peers": len(self.peers),
            "active_transfers": sum(1 for t in self.files.transfers() if t["status"] not in ("COMPLETED", "FAILED")),
            "udp_stats": dict(self.endpoint.stats) if self.endpoint else None,
        }

    # ------------------------------------------------------------------ tin nhắn & file (Step 5, 6)
    def send_broadcast(self, text: str) -> dict:
        """Gửi tin nhắn cho mọi người. Ném MessageError nếu không gửi được."""
        return self.messaging.send_broadcast(text)

    def send_private(self, recipient: str, text: str) -> dict:
        return self.messaging.send_private(recipient, text)

    def send_file(self, recipient: str, path: str) -> FileTransfer:
        """Bắt đầu gửi file (chạy nền). Ném FileTransferError nếu không thể bắt đầu."""
        return self.files.send_file(recipient, path)

    def transfers(self) -> list[dict]:
        return self.files.transfers()

    # ------------------------------------------------------------------ dùng bởi MessagingService / FileTransferManager
    def send_reliable(self, packet: Packet) -> bool:
        return self.state == ClientState.ONLINE and self.endpoint.send(self.server_udp_addr, packet)

    def wait_for_capacity(self, stream_id: int, limit: int) -> bool:
        return self.state == ClientState.ONLINE and self.endpoint.wait_for_capacity(
            self.server_udp_addr, stream_id, limit=limit)

    def stream_info(self, stream_id: int) -> dict | None:
        return self.endpoint.stream_info(self.server_udp_addr, stream_id) if self.endpoint else None

    def emit(self, kind: str, data: Any) -> None:
        self.events.put(ClientEvent(kind, data))

    def connect(self, timeout: float = config.HANDSHAKE_TIMEOUT) -> None:
        """Kết nối + Handshake + Đăng nhập. Ném ConnectionFailed nếu không thành công."""
        if self.state != ClientState.DISCONNECTED:
            raise RuntimeError(f"Không thể connect() ở trạng thái {self.state.value}")
        self._stop.clear()
        try:
            self._set_state(ClientState.CONNECTING)
            sock = socket.create_connection((self.server_host, self.tcp_port), timeout=timeout)
            self._channel = TCPChannel(sock)

            self._set_state(ClientState.HANDSHAKING)
            udp_stream_port = self._handshake()

            self._set_state(ClientState.AUTHENTICATING)
            self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_sock.bind(("0.0.0.0", 0))      # cổng UDP ngẫu nhiên: nhiều Client chạy được trên 1 máy
            self.server_udp_addr = (sock.getpeername()[0], udp_stream_port)
            self._authenticate()
            self._channel.settimeout(None)
            self._start_udp()
        except ConnectionFailed:
            self._close_sockets()
            self._set_state(ClientState.DISCONNECTED)
            raise
        except (OSError, PacketError) as exc:
            self._close_sockets()
            self._set_state(ClientState.DISCONNECTED)
            reason = describe_socket_error(exc) if isinstance(exc, OSError) else str(exc)
            raise ConnectionFailed(reason) from exc

        self._set_state(ClientState.ONLINE)
        threading.Thread(target=self._tcp_reader_loop, name="tcp-reader", daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True).start()


    def disconnect(self) -> None:
        """Thoát chủ động: gửi DISCONNECT rồi đóng mọi socket."""
        if self.state != ClientState.ONLINE:
            return
        self._set_state(ClientState.CLOSING)
        self._stop.set()
        try:
            self._channel.send(Packet(MessageType.DISCONNECT))
        except OSError:
            pass
        self.files.abort_all("Bạn đã thoát.")
        self._close_sockets()
        self._set_state(ClientState.DISCONNECTED)
        self.events.put(ClientEvent("disconnected", "Bạn đã thoát."))

    # ================================================================== Handshake & Auth
    def _handshake(self) -> int:
        """Gửi HANDSHAKE_SYN, nhận HANDSHAKE_ACK. Trả về cổng UDP Streaming của Server."""
        self._channel.send(Packet.from_json(
            MessageType.HANDSHAKE_SYN, {"protocol_version": config.PROTOCOL_VERSION}, seq_num=0))
        data = open_json(self._recv_expected(MessageType.HANDSHAKE_ACK))
        if data.get("status") != "OK":
            raise ConnectionFailed(f"Handshake bị từ chối: {data}")
        self.session_id = data["session_id"]
        return int(data["udp_stream_port"])

    def _authenticate(self) -> None:
        """Gửi AUTH_REQ đã mã hóa, nhận AUTH_RES."""
        self._channel.send(seal_json(MessageType.AUTH_REQ, {
            "session_id": self.session_id,
            "username": self.username,
            "password": self.password,
            "client_udp_port": self.udp_port,
        }, seq_num=1))
        data = open_json(self._recv_expected(MessageType.AUTH_RES))
        if data.get("status") != "OK":
            reason = data.get("reason", "UNKNOWN")
            raise ConnectionFailed(AUTH_FAIL_REASONS.get(reason, reason))
        self.client_id = int(data["client_id"])
        self.heartbeat_interval = float(data.get("heartbeat_interval", config.HEARTBEAT_INTERVAL))

    def _recv_expected(self, msg_type: MessageType) -> Packet:
        """Đọc TCP cho tới khi gặp gói `msg_type`. ERROR hoặc đóng kết nối -> ConnectionFailed."""
        while True:
            pkt = self._channel.recv()
            if pkt is None:
                raise ConnectionFailed("Server đã đóng kết nối.")
            if pkt.msg_type == msg_type:
                return pkt
            if pkt.msg_type == MessageType.ERROR:
                raise ConnectionFailed(open_json(pkt).get("message", "Server báo lỗi"))
            if pkt.msg_type == MessageType.PEER_LIST:
                self._on_peer_list(open_json(pkt))
                continue
            raise ConnectionFailed(f"Nhận gói không mong đợi: {pkt.msg_type.name} (chờ {msg_type.name}).")

    def _start_udp(self) -> None:
        """Sau AUTH_RES OK: bọc socket UDP bằng ReliableEndpoint, chỉ nhận gói từ Server."""
        self.streams = StreamIdAllocator(self.client_id)
        self.messaging.reset()
        self.endpoint = ReliableEndpoint(
            self.udp_sock,
            on_packet=self._on_udp_packet,
            on_failure=self._on_stream_failed,
            accept_from=lambda addr: addr == self.server_udp_addr,
            loss_rate=self.loss_rate,
            name=f"{self.username}-udp",
        )
        self.endpoint.start()

    def _on_udp_packet(self, addr, pkt: Packet) -> None:
        """Gói tin cậy đã đúng thứ tự trong luồng của nó (chạy trên luồng nhận UDP)."""
        if pkt.msg_type in (MessageType.MSG_BROADCAST, MessageType.MSG_UNICAST):
            self.messaging.handle(pkt)
        elif pkt.msg_type in (MessageType.FILE_INIT, MessageType.FILE_ACCEPT,
                              MessageType.FILE_CHUNK, MessageType.FILE_END):
            self.files.handle(pkt)
        else:
            log.debug("Bỏ qua gói UDP %r", pkt)

    def _on_stream_failed(self, addr, stream_id: int, reason: str) -> None:
        if not self.files.handle_stream_failure(stream_id, reason):
            self.emit("error", {"code": "DELIVERY_FAILED", "stream_id": stream_id,
                                "message": f"Không gửi được tới Server: {reason}"})

    # ================================================================== Luồng nền
    def _tcp_reader_loop(self) -> None:
        """Đọc kênh điều khiển: PEER_LIST, ERROR, DISCONNECT từ Server."""
        reason = "Mất kết nối tới Server."
        try:
            while not self._stop.is_set():
                pkt = self._channel.recv()
                if pkt is None:
                    reason = "Server đã đóng kết nối."
                    break
                if pkt.msg_type == MessageType.DISCONNECT:
                    reason = "Server kết thúc phiên (Server dừng hoặc quá thời gian không nhận HEARTBEAT)."
                    break
                if pkt.msg_type == MessageType.PEER_LIST:
                    self._on_peer_list(open_json(pkt))
                elif pkt.msg_type == MessageType.ERROR:
                    error = open_json(pkt)
                    self.files.handle_error(error)      # lỗi thuộc một phiên file -> phiên đó FAILED
                    self.events.put(ClientEvent("error", error))
                else:
                    log.debug("Bỏ qua gói TCP %r", pkt)
        except OSError as exc:
            reason = describe_socket_error(exc)
        except PacketError as exc:
            reason = f"Dữ liệu từ Server không hợp lệ: {exc}"
        self._on_connection_lost(reason)

    def _heartbeat_loop(self) -> None:
        """Gửi HEARTBEAT (UDP, stream 0, không cần ACK) ngay lập tức rồi mỗi heartbeat_interval giây."""
        heartbeat = Packet(MessageType.HEARTBEAT)
        while True:
            self.endpoint.send_unreliable(self.server_udp_addr, heartbeat)
            if self._stop.wait(self.heartbeat_interval):
                return

    # ================================================================== Nội bộ
    def _on_peer_list(self, data: dict) -> None:
        peers = data.get("peers", [])
        with self._lock:
            self._peers = peers
        self.events.put(ClientEvent("peer_list", peers))

    def _on_connection_lost(self, reason: str) -> None:
        if self._stop.is_set():      # disconnect() chủ động đã dọn dẹp
            return
        self._stop.set()
        self.files.abort_all(reason)
        self._close_sockets()
        self._set_state(ClientState.DISCONNECTED)
        self.events.put(ClientEvent("disconnected", reason))

    def _set_state(self, state: ClientState) -> None:
        self.state = state
        self.events.put(ClientEvent("state", state))

    def _close_sockets(self) -> None:
        if self.endpoint:
            self.endpoint.close()
        if self._channel:
            self._channel.close()
        if self.udp_sock:
            try:
                self.udp_sock.close()
            except OSError:
                pass
