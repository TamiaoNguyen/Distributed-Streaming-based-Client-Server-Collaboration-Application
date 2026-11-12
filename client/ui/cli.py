"""
Giao diện dòng lệnh (CLI). Chỉ gọi API của CoreClient và đọc CoreClient.events,
không thao tác socket (tách biệt UI và tầng mạng).
"""

from __future__ import annotations

import shlex
import threading
from datetime import datetime

from client.core_client import ClientEvent, ClientState, CoreClient
from client.file_streamer import FileTransferError
from client.messaging_service import MessageError

HELP = """\
Các lệnh:
  <nội dung>                   Gửi tin nhắn cho mọi người (giống /broadcast)
  /broadcast <nội dung>        Gửi tin nhắn cho mọi người
  /msg <user> <nội dung>       Gửi tin nhắn riêng
  /sendfile <user> <đường dẫn> Gửi file (đường dẫn có dấu cách thì đặt trong "...")
  /transfers                   Danh sách phiên truyền file
  /peers                       Danh sách người dùng online
  /status                      Trạng thái kết nối và thống kê UDP
  /help                        Xem trợ giúp
  /quit                        Thoát"""

PROMPT = "> "
STATUS_TEXT = {
    "PREPARING": "chuẩn bị", "WAIT_ACCEPT": "chờ chấp nhận", "TRANSFERRING": "đang truyền",
    "WAIT_RESULT": "chờ kiểm tra SHA-256", "COMPLETED": "hoàn tất", "FAILED": "thất bại",
}


def _bar(progress: float, width: int = 20) -> str:
    filled = int(width * progress / 100)
    return "[" + "#" * filled + "-" * (width - filled) + f"] {progress:5.1f}%"


def _size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n} B"


class CLI:
    def __init__(self, client: CoreClient):
        self.client = client
        self._print_lock = threading.Lock()
        self._last_bucket: dict[int, tuple[str, int]] = {}   # stream_id -> (status, mốc 25%) đã in

    def run(self) -> int:
        self._print(f"Đã đăng nhập: {self.client.username} (client_id={self.client.client_id}). Gõ /help để xem lệnh.")
        threading.Thread(target=self._event_loop, name="cli-events", daemon=True).start()
        try:
            while self.client.state == ClientState.ONLINE:
                line = input(PROMPT).strip()
                if line and not self._handle(line):
                    break
        except (EOFError, KeyboardInterrupt):
            pass
        self.client.disconnect()
        return 0

    # ------------------------------------------------------------------ lệnh
    def _handle(self, line: str) -> bool:
        """Xử lý một dòng lệnh. Trả về False nếu người dùng muốn thoát."""
        cmd, _, rest = line.partition(" ")
        rest = rest.strip()
        try:
            if not cmd.startswith("/"):
                self._broadcast(line)
            elif cmd == "/quit":
                return False
            elif cmd == "/help":
                self._print(HELP)
            elif cmd == "/peers":
                self._print_peers(self.client.peers)
            elif cmd == "/status":
                for key, value in self.client.status().items():
                    self._print(f"  {key:16}: {value}")
            elif cmd == "/broadcast":
                self._broadcast(rest)
            elif cmd == "/msg":
                to, _, text = rest.partition(" ")
                if not to or not text.strip():
                    self._print("Cú pháp: /msg <user> <nội dung>")
                else:
                    self.client.send_private(to, text)
                    self._print(f"[{self._now()}] [bạn -> {to}] {text.strip()}")
            elif cmd == "/sendfile":
                self._send_file(rest)
            elif cmd == "/transfers":
                self._print_transfers()
            else:
                self._print(f"Lệnh không hợp lệ: {cmd}. Gõ /help.")
        except (MessageError, FileTransferError) as exc:
            self._print(f"[!] {exc}")
        return True

    def _broadcast(self, text: str) -> None:
        if not text.strip():
            self._print("Cú pháp: /broadcast <nội dung>")
            return
        self.client.send_broadcast(text)
        self._print(f"[{self._now()}] [bạn -> mọi người] {text.strip()}")

    def _send_file(self, rest: str) -> None:
        try:
            parts = shlex.split(rest)
        except ValueError:
            parts = []
        if len(parts) != 2:
            self._print('Cú pháp: /sendfile <user> <đường dẫn>   (ví dụ: /sendfile bob "~/Bao cao.pdf")')
            return
        t = self.client.send_file(parts[0], parts[1])
        self._print(f"[File] Bắt đầu gửi {t.filename} ({_size(t.filesize)}) tới {t.peer}...")

    # ------------------------------------------------------------------ sự kiện từ tầng mạng
    def _event_loop(self) -> None:
        while True:
            event: ClientEvent = self.client.events.get()
            if event.kind == "message":
                self._print_message(event.data)
            elif event.kind == "file":
                self._print_file_event(event.data)
            elif event.kind == "peer_list":
                names = ", ".join(p["username"] for p in event.data) or "(trống)"
                self._print(f"[Hệ thống] Online ({len(event.data)}): {names}", redraw_prompt=True)
            elif event.kind == "error":
                self._print(f"[Lỗi {event.data.get('code')}] {event.data.get('message')}", redraw_prompt=True)
            elif event.kind == "disconnected":
                self._print(f"[Hệ thống] Ngắt kết nối: {event.data} (nhấn Enter để thoát)")
                return

    def _print_message(self, m: dict) -> None:
        when = datetime.fromtimestamp(m.get("timestamp", 0)).strftime("%H:%M:%S")
        target = "mọi người" if m.get("kind") == "broadcast" else "bạn"
        self._print(f"[{when}] [{m.get('sender')} -> {target}] {m.get('content')}", redraw_prompt=True)

    def _print_file_event(self, t: dict) -> None:
        """In khi đổi trạng thái hoặc qua mỗi mốc 25% (tránh làm ngập màn hình)."""
        bucket = (t["status"], int(t["progress"] // 25))
        if self._last_bucket.get(t["id"]) == bucket:
            return
        self._last_bucket[t["id"]] = bucket
        arrow = f"-> {t['peer']}" if t["direction"] == "send" else f"<- {t['peer']}"
        line = f"[File] {t['filename']} {arrow}: {STATUS_TEXT.get(t['status'], t['status'])}"
        if t["status"] in ("TRANSFERRING", "WAIT_RESULT"):
            line += f" {_bar(t['progress'])} {t['speed_kbps']:.0f} KB/s"
        if t["message"] and t["status"] in ("COMPLETED", "FAILED"):
            line += f" - {t['message']}"
        self._print(line, redraw_prompt=True)

    def _print_transfers(self) -> None:
        transfers = self.client.transfers()
        if not transfers:
            self._print("Chưa có phiên truyền file nào.")
            return
        for t in transfers:
            arrow = "->" if t["direction"] == "send" else "<-"
            self._print(f"  {t['filename'][:30]:30} {arrow} {t['peer']:12} {_size(t['filesize']):>9} "
                        f"{_bar(t['progress'], 12)} {STATUS_TEXT.get(t['status'], t['status'])}")

    def _print_peers(self, peers: list[dict]) -> None:
        if not peers:
            self._print("Không có ai online.")
            return
        self._print(f"  {'Tên':20} {'IP':16} UDP")
        for p in peers:
            me = "  (bạn)" if p["username"] == self.client.username else ""
            self._print(f"  {p['username']:20} {p['ip']:16} {p['udp_port']}{me}")

    @staticmethod
    def _now() -> str:
        return datetime.now().strftime("%H:%M:%S")

    def _print(self, text: str, redraw_prompt: bool = False) -> None:
        with self._print_lock:
            if redraw_prompt:
                print(f"\r{text}\n{PROMPT}", end="", flush=True)
            else:
                print(text, flush=True)
