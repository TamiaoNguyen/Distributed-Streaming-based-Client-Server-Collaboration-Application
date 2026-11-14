"""
Kênh điều khiển TCP của Server.

Mô hình đồng thời: 1 luồng accept() + mỗi Client 1 luồng riêng (thread-per-client)
+ 1 luồng Reaper loại Client quá CLIENT_TIMEOUT không gửi HEARTBEAT.

Vòng đời một kết nối (xem docs/protocol_specification/state_diagrams.md):
    HANDSHAKE_SYN -> HANDSHAKE_ACK -> AUTH_REQ -> AUTH_RES(OK) -> ONLINE -> (DISCONNECT | đóng TCP | timeout)
Khi một Client vào hoặc rời phòng, Server đẩy PEER_LIST mới cho mọi Client đang online.

DiscoveryResponder (UDP :5002, tùy chọn): trả lời PEER_DISCOVER do Client broadcast trong LAN để
Client tìm được địa chỉ Server mà không cần gõ --server <IP>.
"""

from __future__ import annotations

import hmac
import logging
import secrets
import socket
import threading
from typing import Callable

import config
from protocol.crypto import open_json, seal_json
from protocol.packet import MessageType, Packet, PacketError, PacketFlag
from protocol.tcp_channel import TCPChannel
from server.auth_tracker import PeerInfo, PeerRegistry
from server.error_handler import describe_socket_error, safe_send

log = logging.getLogger("server.conn")

ACCEPT_POLL_INTERVAL = 1.0   # accept() thức dậy định kỳ để kiểm tra cờ dừng


class ConnectionManager:
    def __init__(
        self,
        registry: PeerRegistry,
        host: str = config.SERVER_BIND_HOST,
        port: int = config.TCP_CONTROL_PORT,
        udp_stream_port: int = config.UDP_STREAM_PORT,
        heartbeat_interval: float = config.HEARTBEAT_INTERVAL,
        client_timeout: float = config.CLIENT_TIMEOUT,
        on_peer_removed: Callable[[PeerInfo], None] | None = None,
    ):
        self.registry = registry
        self.host = host
        self.port = port                       # cập nhật thành cổng thật sau start() (hữu ích khi port=0 trong test)
        self.udp_stream_port = udp_stream_port
        self.heartbeat_interval = heartbeat_interval
        self.client_timeout = client_timeout
        self.on_peer_removed = on_peer_removed   # StreamRouter.on_peer_left: dọn trạng thái UDP, hủy phiên file

        self._listener: socket.socket | None = None
        self._stop = threading.Event()
        self._channels: set[TCPChannel] = set()
        self._channels_lock = threading.Lock()
        self._peer_list_lock = threading.Lock()

    # ================================================================== khởi động / dừng
    def start(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen(64)
        listener.settimeout(ACCEPT_POLL_INTERVAL)
        self._listener = listener
        self.port = listener.getsockname()[1]

        threading.Thread(target=self._accept_loop, name="tcp-accept", daemon=True).start()
        threading.Thread(target=self._reaper_loop, name="reaper", daemon=True).start()
        log.info("Kênh điều khiển TCP lắng nghe tại %s:%d", self.host, self.port)

    def stop(self) -> None:
        self._stop.set()
        if self._listener:
            self._listener.close()
        with self._channels_lock:
            channels = list(self._channels)
        for channel in channels:
            safe_send(channel, Packet(MessageType.DISCONNECT))
            channel.close()

    # ================================================================== luồng accept
    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                sock, addr = self._listener.accept()
            except socket.timeout:
                continue
            except OSError as exc:
                if self._stop.is_set():
                    break
                log.warning("accept() lỗi: %s", describe_socket_error(exc))
                continue
            threading.Thread(
                target=self._handle_client, args=(sock, addr),
                name=f"client-{addr[0]}:{addr[1]}", daemon=True,
            ).start()

    # ================================================================== luồng phục vụ 1 Client
    def _handle_client(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        channel = TCPChannel(sock)
        with self._channels_lock:
            self._channels.add(channel)
        log.debug("Kết nối TCP mới từ %s:%d", *addr)

        peer: PeerInfo | None = None
        try:
            # Giới hạn thời gian cho Handshake + Auth, tránh Client treo kết nối giữ luồng mãi
            channel.settimeout(config.HANDSHAKE_TIMEOUT)
            session_id = self._do_handshake(channel)
            if session_id is None:
                return
            peer = self._do_auth(channel, addr, session_id)
            if peer is None:
                return
            channel.settimeout(None)

            log.info("[+] %s đăng nhập (client_id=%d, %s, UDP %d). Online: %d",
                     peer.username, peer.client_id, peer.ip, peer.udp_port, len(self.registry))
            self.broadcast_peer_list()
            self._serve(channel, peer)

        except PacketError as exc:
            log.warning("%s:%d gửi dữ liệu không hợp lệ, đóng kết nối: %s", *addr, exc)
        except OSError as exc:
            log.info("%s:%d %s", *addr, describe_socket_error(exc))
        except Exception:  # noqa: BLE001 - Fault isolation: không để lỗi bất ngờ làm sập Server
            log.exception("Lỗi không mong đợi khi phục vụ %s:%d", *addr)
        finally:
            with self._channels_lock:
                self._channels.discard(channel)
            channel.close()
            if peer is not None and self.registry.remove(peer.username, channel=channel):
                log.info("[-] %s rời phòng. Online: %d", peer.username, len(self.registry))
                self._notify_removed(peer)
                self.broadcast_peer_list()

    def _do_handshake(self, channel: TCPChannel) -> str | None:
        """Bước 1: nhận HANDSHAKE_SYN, trả HANDSHAKE_ACK kèm session_id."""
        syn = channel.recv()
        if syn is None:
            return None
        if syn.msg_type != MessageType.HANDSHAKE_SYN:
            self._send_error(channel, "BAD_REQUEST", "Phải gửi HANDSHAKE_SYN trước.")
            return None
        data = open_json(syn)
        if data.get("protocol_version") != config.PROTOCOL_VERSION:
            self._send_error(channel, "BAD_REQUEST",
                             f"Không hỗ trợ phiên bản giao thức {data.get('protocol_version')!r}.")
            return None

        session_id = secrets.token_hex(4)
        channel.send(Packet.from_json(
            MessageType.HANDSHAKE_ACK,
            {"status": "OK", "session_id": session_id, "udp_stream_port": self.udp_stream_port},
            flags=PacketFlag.EOM | PacketFlag.ACK,
            ack_num=syn.seq_num,
        ))
        return session_id

    def _do_auth(self, channel: TCPChannel, addr: tuple[str, int], session_id: str) -> PeerInfo | None:
        """Bước 2: nhận AUTH_REQ (mã hóa), kiểm tra, đăng ký vào PeerRegistry, trả AUTH_RES."""
        req = channel.recv()
        if req is None:
            return None
        if req.msg_type != MessageType.AUTH_REQ:
            self._send_error(channel, "BAD_REQUEST", "Phải gửi AUTH_REQ sau HANDSHAKE_ACK.")
            return None
        data = open_json(req)   # bắt buộc có cờ ENC

        peer, reason = None, "OK"
        password = str(data.get("password", ""))
        if data.get("session_id") != session_id:
            reason = "BAD_SESSION"
        elif not hmac.compare_digest(password.encode(), config.AUTH_PASSWORD.encode()):
            reason = "WRONG_PASSWORD"
        else:
            peer, reason = self.registry.register(
                username=data.get("username"),
                ip=addr[0],
                tcp_port=addr[1],
                udp_port=data.get("client_udp_port"),
                session_id=session_id,
                channel=channel,
            )

        flags = PacketFlag.EOM | PacketFlag.ACK
        if peer is None:
            log.info("Từ chối đăng nhập %r từ %s:%d: %s", data.get("username"), *addr, reason)
            channel.send(seal_json(MessageType.AUTH_RES, {"status": "FAIL", "reason": reason},
                                   flags=flags, ack_num=req.seq_num))
            return None

        channel.send(seal_json(MessageType.AUTH_RES, {
            "status": "OK",
            "client_id": peer.client_id,
            "heartbeat_interval": self.heartbeat_interval,
            "client_timeout": self.client_timeout,
            "max_window_size": config.MAX_WINDOW_SIZE,
        }, flags=flags, ack_num=req.seq_num))
        self.registry.mark_ready(peer.username)
        return peer

    def _serve(self, channel: TCPChannel, peer: PeerInfo) -> None:
        """Trạng thái ONLINE: chờ DISCONNECT hoặc Client đóng TCP. Dữ liệu chat/file đi qua UDP."""
        while True:
            pkt = channel.recv()
            if pkt is None:
                log.info("%s đóng kết nối TCP.", peer.username)
                return
            if pkt.msg_type == MessageType.DISCONNECT:
                log.info("%s gửi DISCONNECT.", peer.username)
                return
            log.debug("%s gửi %s trên TCP (không hỗ trợ).", peer.username, pkt)
            self._send_error(channel, "BAD_REQUEST", f"{pkt.msg_type.name} không được gửi qua TCP.")

    # ================================================================== luồng Reaper
    def _reaper_loop(self) -> None:
        """Loại Client quá client_timeout không gửi HEARTBEAT (mất mạng mà TCP chưa báo lỗi)."""
        while not self._stop.wait(config.REAPER_INTERVAL):
            removed = []
            for peer in self.registry.expired(self.client_timeout):
                if self.registry.remove(peer.username, channel=peer.channel):
                    log.warning("[x] Loại %s: quá %.1fs không nhận HEARTBEAT.", peer.username, self.client_timeout)
                    safe_send(peer.channel, Packet(MessageType.DISCONNECT))
                    peer.channel.close()   # đánh thức luồng phục vụ Client để nó tự kết thúc
                    self._notify_removed(peer)
                    removed.append(peer)
            if removed:
                self.broadcast_peer_list()

    def _notify_removed(self, peer: PeerInfo) -> None:
        if self.on_peer_removed is None:
            return
        try:
            self.on_peer_removed(peer)
        except Exception:  # noqa: BLE001
            log.exception("Lỗi khi dọn dẹp phiên của %s", peer.username)

    # ================================================================== tiện ích gửi
    def broadcast_peer_list(self) -> None:
        """Đẩy PEER_LIST (đã mã hóa) tới mọi Client đang online."""
        # Chụp + gửi trong cùng khóa: nếu không, bản chụp cũ của luồng khác có thể tới sau bản mới
        # và Client kẹt ở danh sách thiếu người (nhiều Client vào/rời cùng lúc).
        with self._peer_list_lock:
            peers = self.registry.ready_peers()
            payload = {"peers": self.registry.public_list()}
            for peer in peers:
                safe_send(peer.channel, seal_json(MessageType.PEER_LIST, payload))

    def send_error(self, username: str, code: str, message: str, stream_id: int = 0) -> bool:
        """Gửi ERROR qua TCP tới một Client theo username (dùng cho StreamRouter)."""
        peer = self.registry.get(username)
        return peer is not None and self._send_error(peer.channel, code, message, stream_id)

    @staticmethod
    def _send_error(channel: TCPChannel, code: str, message: str, stream_id: int = 0) -> bool:
        return safe_send(channel, seal_json(
            MessageType.ERROR, {"code": code, "stream_id": stream_id, "message": message}))


class DiscoveryResponder:
    """Lắng nghe UDP :5002, trả lời PEER_DISCOVER bằng PEER_DISCOVER|ACK chứa địa chỉ và các cổng của Server."""

    def __init__(self, host: str = config.SERVER_BIND_HOST, port: int = config.UDP_DISCOVERY_PORT,
                 tcp_port: int = config.TCP_CONTROL_PORT, udp_stream_port: int = config.UDP_STREAM_PORT):
        self.host, self.port = host, port
        self.tcp_port, self.udp_stream_port = tcp_port, udp_stream_port
        self.sock: socket.socket | None = None
        self._stop = threading.Event()

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(ACCEPT_POLL_INTERVAL)
        self.sock = sock
        self.port = sock.getsockname()[1]
        threading.Thread(target=self._loop, name="discovery", daemon=True).start()
        log.info("Dò tìm LAN (UDP broadcast) lắng nghe tại %s:%d", self.host, self.port)

    def stop(self) -> None:
        self._stop.set()
        if self.sock:
            self.sock.close()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(config.UDP_RECV_SIZE)
                pkt = Packet.from_bytes(data)
                if pkt.msg_type != MessageType.PEER_DISCOVER or pkt.has_flag(PacketFlag.ACK):
                    continue
                if open_json(pkt).get("protocol_version") != config.PROTOCOL_VERSION:
                    continue
                reply = Packet.from_json(MessageType.PEER_DISCOVER, {
                    "server_host": self._local_ip_towards(addr[0]),
                    "tcp_control_port": self.tcp_port,
                    "udp_stream_port": self.udp_stream_port,
                }, flags=PacketFlag.EOM | PacketFlag.ACK, ack_num=pkt.seq_num)
                self.sock.sendto(reply.to_bytes(), addr)
                log.info("Trả lời PEER_DISCOVER từ %s:%d", *addr)
            except socket.timeout:
                continue
            except PacketError as exc:
                log.debug("Bỏ gói dò tìm không hợp lệ: %s", exc)
            except OSError as exc:
                if self._stop.is_set():
                    break
                log.debug("Lỗi kênh dò tìm: %s", describe_socket_error(exc))

    @staticmethod
    def _local_ip_towards(remote_ip: str) -> str:
        """IP của card mạng mà Server dùng để tới Client (connect() UDP không gửi gói nào)."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect((remote_ip, 9))
                return probe.getsockname()[0]
        except OSError:
            return "127.0.0.1"
