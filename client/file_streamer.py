"""
Truyền file tin cậy qua UDP (Step 6) - docs/protocol_specification/state_diagrams.md, State Machine 2.

Bên gửi (một luồng riêng cho mỗi file, không chặn chat):
    PREPARING   tính SHA-256, số mảnh = ceil(filesize / FILE_CHUNK_SIZE)
    WAIT_ACCEPT gửi FILE_INIT (seq 0), chờ FILE_ACCEPT tối đa FILE_ACCEPT_TIMEOUT
    TRANSFERRING đọc từng mảnh 1024 B, mã hóa, gửi FILE_CHUNK; wait_for_capacity() điều tiết theo cửa sổ
    WAIT_RESULT gửi FILE_END, chờ FILE_END|ACK {"status": "OK" | "SHA256_MISMATCH"}
    COMPLETED / FAILED
Bên nhận (chạy trên luồng nhận UDP, mỗi gói chỉ ghi ~1 KB nên rất nhanh):
    FILE_INIT  -> tạo file tạm downloads/<username>/.<stream_id>.part, trả FILE_ACCEPT
    FILE_CHUNK -> giải mã, ghi theo đúng thứ tự (ReliableEndpoint đã sắp xếp), cập nhật SHA-256 dần
    FILE_END   -> so khớp số mảnh, số byte, SHA-256 -> đổi tên file tạm thành file chính thức, trả kết quả
Mọi thay đổi trạng thái được đưa lên UI qua ClientEvent("file", FileTransfer.to_dict()).
"""

from __future__ import annotations

import hashlib
import logging
import math
import os
import threading
import time
from dataclasses import dataclass, field
from typing import IO, TYPE_CHECKING

import config
from protocol.crypto import decrypt, encrypt, open_json, seal_json
from protocol.packet import MessageType, Packet, PacketError, PacketFlag

if TYPE_CHECKING:
    from client.core_client import CoreClient

log = logging.getLogger("client.file")

FILE_RESULT_TIMEOUT = 60.0      # chờ bên nhận kiểm tra SHA-256 sau FILE_END (giây)
PROGRESS_INTERVAL = 0.2         # chu kỳ tối thiểu giữa hai sự kiện tiến độ (giây)
SEND_AHEAD = config.MAX_WINDOW_SIZE * 2   # số mảnh tối đa đã đọc từ đĩa nhưng chưa được ACK


class FileTransferError(Exception):
    """Không bắt đầu được phiên gửi file (file không tồn tại, người nhận không online...)."""


@dataclass
class FileTransfer:
    stream_id: int
    direction: str                  # "send" | "recv"
    peer: str                       # người nhận (send) hoặc người gửi (recv)
    filename: str
    filesize: int
    total_chunks: int = 0
    done_chunks: int = 0
    status: str = "PREPARING"       # PREPARING, WAIT_ACCEPT, TRANSFERRING, WAIT_RESULT, COMPLETED, FAILED
    message: str = ""
    path: str = ""
    started_at: float = field(default_factory=time.monotonic)
    finished_at: float | None = None

    # Nội bộ
    sha256: str = ""
    _hasher: object = field(default=None, repr=False)
    _file: IO[bytes] | None = field(default=None, repr=False)
    _received_bytes: int = 0
    _accepted: bool | None = None
    _accept_event: threading.Event = field(default_factory=threading.Event, repr=False)
    _result_event: threading.Event = field(default_factory=threading.Event, repr=False)
    # Khóa I/O: luồng nhận UDP (ghi chunk) và luồng hủy phiên (đóng file khi thoát / lỗi) không được chen nhau
    _io_lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    _last_emit: float = 0.0

    @property
    def active(self) -> bool:
        return self.status not in ("COMPLETED", "FAILED")

    @property
    def progress(self) -> float:
        if self.status == "COMPLETED":
            return 100.0
        if self.total_chunks == 0:
            return 0.0
        return min(100.0, 100.0 * self.done_chunks / self.total_chunks)

    def to_dict(self) -> dict:
        elapsed = (self.finished_at or time.monotonic()) - self.started_at
        done_bytes = min(self.filesize, self.done_chunks * config.FILE_CHUNK_SIZE)
        return {
            "id": self.stream_id, "direction": self.direction, "peer": self.peer,
            "filename": self.filename, "filesize": self.filesize,
            "done_chunks": self.done_chunks, "total_chunks": self.total_chunks,
            "progress": round(self.progress, 1), "status": self.status, "message": self.message,
            "path": self.path, "speed_kbps": round(done_bytes / 1000 / elapsed, 1) if elapsed > 0 else 0.0,
        }


def safe_filename(name) -> str:
    """Chỉ giữ tên file (bỏ thư mục), chống path traversal kiểu '../../etc/passwd'."""
    name = os.path.basename(str(name).replace("\\", "/")).strip().lstrip(".")
    return name[:200] or "file"


class FileTransferManager:
    def __init__(self, client: "CoreClient", download_dir: str = config.DOWNLOAD_DIR):
        self.client = client
        self.download_dir = download_dir
        self._transfers: dict[int, FileTransfer] = {}
        self._lock = threading.Lock()

    # ================================================================== API cho UI
    def transfers(self) -> list[dict]:
        with self._lock:
            return [t.to_dict() for t in self._transfers.values()]

    def send_file(self, recipient: str, path: str) -> FileTransfer:
        """Bắt đầu gửi file (chạy nền). Ném FileTransferError nếu không thể bắt đầu."""
        if recipient == self.client.username:
            raise FileTransferError("Không thể gửi file cho chính mình.")
        if recipient not in {p["username"] for p in self.client.peers}:
            raise FileTransferError(f"{recipient} không online.")
        path = os.path.expanduser(path)
        if not os.path.isfile(path):
            raise FileTransferError(f"Không tìm thấy file: {path}")

        transfer = FileTransfer(
            stream_id=self.client.streams.new_stream_id(), direction="send", peer=recipient,
            filename=safe_filename(os.path.basename(path)), filesize=os.path.getsize(path), path=path,
        )
        with self._lock:
            self._transfers[transfer.stream_id] = transfer
        self._emit(transfer, force=True)
        threading.Thread(target=self._run_send, args=(transfer,), name=f"file-send-{transfer.stream_id:#x}",
                         daemon=True).start()
        return transfer

    # ================================================================== bên gửi
    def _run_send(self, t: FileTransfer) -> None:
        try:
            t.sha256 = self._sha256_of(t.path)
            t.total_chunks = math.ceil(t.filesize / config.FILE_CHUNK_SIZE)

            self._set_status(t, "WAIT_ACCEPT")
            self.client.send_reliable(seal_json(MessageType.FILE_INIT, {
                "sender": self.client.username, "recipient": t.peer, "filename": t.filename,
                "filesize": t.filesize, "chunk_size": config.FILE_CHUNK_SIZE,
                "total_chunks": t.total_chunks, "sha256": t.sha256,
            }, stream_id=t.stream_id))
            if not t._accept_event.wait(config.FILE_ACCEPT_TIMEOUT):
                self._fail(t, f"{t.peer} không phản hồi sau {config.FILE_ACCEPT_TIMEOUT:.0f} s.")
                return
            if not t.active:
                return
            if not t._accepted:
                self._fail(t, t.message or f"{t.peer} từ chối nhận file.")
                return

            self._set_status(t, "TRANSFERRING")
            with open(t.path, "rb") as f:
                for index in range(t.total_chunks):
                    if not self.client.wait_for_capacity(t.stream_id, SEND_AHEAD) or not t.active:
                        self._fail(t, "Mất kết nối tới Server trong lúc gửi.")
                        return
                    chunk = f.read(config.FILE_CHUNK_SIZE)
                    flags = PacketFlag.BIN | PacketFlag.ENC
                    if index == t.total_chunks - 1:
                        flags |= PacketFlag.EOM
                    self.client.send_reliable(Packet(MessageType.FILE_CHUNK, encrypt(chunk), flags,
                                                     stream_id=t.stream_id))
                    self._update_send_progress(t)

            self.client.send_reliable(seal_json(MessageType.FILE_END, {
                "total_chunks": t.total_chunks, "sha256": t.sha256}, stream_id=t.stream_id))
            self._set_status(t, "WAIT_RESULT")
            deadline = time.monotonic() + FILE_RESULT_TIMEOUT
            while not t._result_event.wait(PROGRESS_INTERVAL):
                self._update_send_progress(t)
                if time.monotonic() > deadline:
                    self._fail(t, "Không nhận được kết quả kiểm tra từ người nhận.")
                    return
        except OSError as exc:
            self._fail(t, f"Lỗi đọc file: {exc}")

    def _update_send_progress(self, t: FileTransfer) -> None:
        info = self.client.stream_info(t.stream_id)
        if info:
            # acked gồm cả FILE_INIT (seq 0) và FILE_END: chỉ đếm các mảnh
            t.done_chunks = max(0, min(t.total_chunks, info["acked"] - 1))
        self._emit(t)

    def _handle_reply(self, t: FileTransfer, pkt: Packet) -> None:
        """Gói đi ngược chiều trên luồng file của mình: FILE_ACCEPT hoặc FILE_END|ACK."""
        data = open_json(pkt)
        if pkt.msg_type == MessageType.FILE_ACCEPT:
            t._accepted = bool(data.get("accepted"))
            if not t._accepted:
                t.message = f"{t.peer} từ chối: {data.get('reason', 'không rõ lý do')}"
            t._accept_event.set()
        elif pkt.msg_type == MessageType.FILE_END and pkt.has_flag(PacketFlag.ACK):
            if data.get("status") == "OK":
                t.done_chunks = t.total_chunks
                self._finish(t, "COMPLETED", f"{t.peer} đã nhận đủ, SHA-256 khớp.")
            else:
                self._fail(t, f"{t.peer} báo lỗi: {data.get('status')}")
            t._result_event.set()

    # ================================================================== bên nhận
    def handle(self, pkt: Packet) -> None:
        """Gọi trên luồng nhận UDP với các gói FILE_* đã đúng thứ tự trong luồng."""
        with self._lock:
            t = self._transfers.get(pkt.stream_id)
        try:
            if t is not None and t.direction == "send":
                self._handle_reply(t, pkt)
            elif pkt.msg_type == MessageType.FILE_INIT:
                self._on_file_init(pkt)
            elif t is not None:
                with t._io_lock:              # kiểm tra trạng thái và ghi file trong cùng một khóa
                    if not t.active:
                        return
                    if pkt.msg_type == MessageType.FILE_CHUNK:
                        self._on_chunk(t, pkt)
                    elif pkt.msg_type == MessageType.FILE_END:
                        self._on_file_end(t, pkt)
        except PacketError as exc:
            log.warning("Gói file không hợp lệ trên luồng %#010x: %s", pkt.stream_id, exc)
            if t is not None and t.direction == "recv" and t.active:
                self._reply_result(t, "DECRYPT_ERROR")
                self._fail(t, f"Dữ liệu hỏng: {exc}")

    def _on_file_init(self, pkt: Packet) -> None:
        data = open_json(pkt)
        t = FileTransfer(
            stream_id=pkt.stream_id, direction="recv", peer=str(data.get("sender")),
            filename=safe_filename(data.get("filename")), filesize=int(data.get("filesize", 0)),
            total_chunks=int(data.get("total_chunks", 0)), sha256=str(data.get("sha256", "")),
        )
        with self._lock:
            self._transfers[t.stream_id] = t
        try:
            folder = os.path.join(self.download_dir, self.client.username)
            os.makedirs(folder, exist_ok=True)
            t.path = os.path.join(folder, f".{t.stream_id:08x}.part")
            t._file = open(t.path, "wb")
        except OSError as exc:
            self.client.send_reliable(seal_json(MessageType.FILE_ACCEPT, {"accepted": False, "reason": "DISK_ERROR"},
                                                stream_id=t.stream_id))
            self._fail(t, f"Không tạo được file: {exc}")
            return
        t._hasher = hashlib.sha256()
        self.client.send_reliable(seal_json(MessageType.FILE_ACCEPT, {"accepted": True}, stream_id=t.stream_id))
        self._set_status(t, "TRANSFERRING")

    def _on_chunk(self, t: FileTransfer, pkt: Packet) -> None:
        data = decrypt(pkt.payload)
        t._file.write(data)
        t._hasher.update(data)          # gói đến đúng thứ tự nên băm dần được, không cần đọc lại file
        t._received_bytes += len(data)
        t.done_chunks += 1
        self._emit(t)

    def _on_file_end(self, t: FileTransfer, pkt: Packet) -> None:
        data = open_json(pkt)
        t._file.close()
        actual = t._hasher.hexdigest()
        ok = (t.done_chunks == t.total_chunks == int(data.get("total_chunks", -1))
              and t._received_bytes == t.filesize and actual == t.sha256 == data.get("sha256"))
        if not ok:
            self._reply_result(t, "SHA256_MISMATCH")
            self._fail(t, f"File nhận được không khớp (SHA-256 {actual[:12]}..., {t._received_bytes} byte).")
            return
        final_path = self._unique_path(os.path.join(os.path.dirname(t.path), t.filename))
        os.replace(t.path, final_path)
        t.path = final_path
        self._reply_result(t, "OK")
        self._finish(t, "COMPLETED", f"Đã lưu tại {final_path} (SHA-256 khớp).")

    def _reply_result(self, t: FileTransfer, status: str) -> None:
        self.client.send_reliable(seal_json(MessageType.FILE_END, {"status": status},
                                            flags=PacketFlag.EOM | PacketFlag.ACK, stream_id=t.stream_id))

    # ================================================================== lỗi & dọn dẹp
    def handle_error(self, error: dict) -> bool:
        """ERROR từ Server có stream_id thuộc một phiên file -> phiên đó thất bại. Trả về True nếu đã xử lý."""
        with self._lock:
            t = self._transfers.get(error.get("stream_id") or -1)
        if t is None or not t.active:
            return False
        self._fail(t, error.get("message") or error.get("code", "Lỗi từ Server"))
        return True

    def handle_stream_failure(self, stream_id: int, reason: str) -> bool:
        with self._lock:
            t = self._transfers.get(stream_id)
        if t is None or not t.active:
            return False
        self._fail(t, f"Mất kết nối: {reason}")
        return True

    def abort_all(self, reason: str) -> None:
        with self._lock:
            active = [t for t in self._transfers.values() if t.active]
        for t in active:
            self._fail(t, reason)

    def _fail(self, t: FileTransfer, message: str) -> None:
        with t._io_lock:
            if not t.active:
                return
            if t.direction == "recv" and t._file is not None:
                t._file.close()
                if t.path.endswith(".part"):
                    try:
                        os.remove(t.path)
                    except OSError:
                        pass
            self._finish(t, "FAILED", message)

    def _finish(self, t: FileTransfer, status: str, message: str) -> None:
        t.status, t.message, t.finished_at = status, message, time.monotonic()
        t._accept_event.set()
        t._result_event.set()
        log.info("File %s %s/%s: %s", t.filename, t.direction, t.peer, message)
        self._emit(t, force=True)

    def _set_status(self, t: FileTransfer, status: str) -> None:
        if t.active:
            t.status = status
            self._emit(t, force=True)

    def _emit(self, t: FileTransfer, force: bool = False) -> None:
        now = time.monotonic()
        if force or now - t._last_emit >= PROGRESS_INTERVAL:
            t._last_emit = now
            self.client.emit("file", t.to_dict())

    @staticmethod
    def _sha256_of(path: str) -> str:
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for block in iter(lambda: f.read(1 << 16), b""):
                h.update(block)
        return h.hexdigest()

    @staticmethod
    def _unique_path(path: str) -> str:
        """report.pdf đã tồn tại -> report (1).pdf, report (2).pdf, ..."""
        root, ext = os.path.splitext(path)
        candidate, n = path, 1
        while os.path.exists(candidate):
            candidate, n = f"{root} ({n}){ext}", n + 1
        return candidate
