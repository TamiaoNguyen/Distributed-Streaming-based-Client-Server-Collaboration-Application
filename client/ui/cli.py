"""
Giao diện dòng lệnh (CLI). Chỉ gọi API của CoreClient và đọc CoreClient.events,
không thao tác socket (tách biệt UI và tầng mạng).
"""

from __future__ import annotations

import threading

from client.core_client import ClientEvent, ClientState, CoreClient

HELP = """\
Các lệnh:
  /peers                      Danh sách người dùng online
  /status                     Trạng thái kết nối
  /broadcast <nội dung>       Gửi tin nhắn cho mọi người      (Ngày 2)
  /msg <user> <nội dung>      Gửi tin nhắn riêng               (Ngày 2)
  /sendfile <user> <đường dẫn> Gửi file                       (Ngày 3)
  /help                       Xem trợ giúp
  /quit                       Thoát"""

PROMPT = "> "


class CLI:
    def __init__(self, client: CoreClient):
        self.client = client
        self._print_lock = threading.Lock()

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
        if not cmd.startswith("/"):
            self._print("Dùng /broadcast <nội dung> để chat (Ngày 2). Gõ /help để xem lệnh.")
        elif cmd == "/quit":
            return False
        elif cmd == "/help":
            self._print(HELP)
        elif cmd == "/peers":
            self._print_peers(self.client.peers)
        elif cmd == "/status":
            for key, value in self.client.status().items():
                self._print(f"  {key:15}: {value}")
        elif cmd in ("/broadcast", "/msg", "/sendfile"):
            self._print(f"{cmd} chưa được hiện thực.")
        else:
            self._print(f"Lệnh không hợp lệ: {cmd}. Gõ /help.")
        return True

    # ------------------------------------------------------------------ sự kiện từ tầng mạng
    def _event_loop(self) -> None:
        while True:
            event: ClientEvent = self.client.events.get()
            if event.kind == "peer_list":
                names = ", ".join(p["username"] for p in event.data) or "(trống)"
                self._print(f"[Hệ thống] Online ({len(event.data)}): {names}", redraw_prompt=True)
            elif event.kind == "error":
                self._print(f"[Lỗi {event.data.get('code')}] {event.data.get('message')}", redraw_prompt=True)
            elif event.kind == "disconnected":
                self._print(f"[Hệ thống] Ngắt kết nối: {event.data} (nhấn Enter để thoát)")
                return

    def _print_peers(self, peers: list[dict]) -> None:
        if not peers:
            self._print("Không có ai online.")
            return
        self._print(f"  {'Tên':20} {'IP':16} UDP")
        for p in peers:
            me = "  (bạn)" if p["username"] == self.client.username else ""
            self._print(f"  {p['username']:20} {p['ip']:16} {p['udp_port']}{me}")

    def _print(self, text: str, redraw_prompt: bool = False) -> None:
        with self._print_lock:
            if redraw_prompt:
                print(f"\r{text}\n{PROMPT}", end="", flush=True)
            else:
                print(text, flush=True)
