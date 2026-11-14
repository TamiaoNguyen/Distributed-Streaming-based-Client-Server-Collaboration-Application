"""
Web UI (Step 9): HTTP server tự viết bằng raw socket (không Flask/Django/WebSocket), chỉ lắng nghe 127.0.0.1.

Trình duyệt chạy index.html + app.js (JavaScript thuần) và gọi các API JSON sau bằng fetch() định kỳ:
    GET  /                       index.html  (cùng /app.js, /style.css)
    GET  /api/state?since=<id>   trạng thái, người online, phiên file, nhật ký mới hơn <id>
    POST /api/message            {"to": "ALL" | "<user>", "text": "..."}
    POST /api/file?to=<user>&name=<tên file>   body = nội dung file (raw bytes)
    POST /api/quit               thoát phiên

Giống CLI, lớp này chỉ gọi API của CoreClient và đọc CoreClient.events, không đụng tới socket của Server.
"""

from __future__ import annotations

import collections
import json
import os
import socket
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

import config
from client.core_client import ClientState, CoreClient
from client.file_streamer import FileTransferError, safe_filename
from client.messaging_service import MessageError

WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
STATIC_FILES = {                                   # chỉ phục vụ đúng các file này (chống path traversal)
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
}
MAX_HEADER_BYTES = 16 * 1024
MAX_JSON_BODY = 64 * 1024
MAX_UPLOAD_BYTES = 2 * 1024 ** 3                   # 2 GB
LOG_SIZE = 500                                     # số dòng nhật ký (tin nhắn + thông báo) giữ trong RAM
REASONS = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed",
           413: "Payload Too Large", 500: "Internal Server Error"}


class HTTPError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


class WebUI:
    def __init__(self, client: CoreClient, port: int = config.UI_HTTP_PORT, host: str = config.UI_HTTP_HOST):
        self.client = client
        self.host = host
        self.upload_dir = os.path.join(client.files.download_dir, client.username, ".outbox")
        self._log: collections.deque[dict] = collections.deque(maxlen=LOG_SIZE)
        self._log_id = 0
        self._lock = threading.Lock()
        self._done = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((host, port))
        self._sock.listen(16)
        self.port = self._sock.getsockname()[1]

    # ================================================================== vòng đời
    def start(self) -> None:
        threading.Thread(target=self._event_loop, name="web-events", daemon=True).start()
        threading.Thread(target=self._accept_loop, name="web-accept", daemon=True).start()

    def run(self) -> int:
        """Chặn tới khi phiên kết thúc (bấm Thoát trên web, Server ngắt, hoặc Ctrl+C)."""
        self.start()
        print(f"Đã đăng nhập: {self.client.username}. Mở trình duyệt tại http://{self.host}:{self.port}  (Ctrl+C để thoát)",
              flush=True)
        try:
            while not self._done.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        self.client.disconnect()
        self.stop()
        return 0

    def stop(self) -> None:
        self._done.set()
        try:
            self._sock.close()
        except OSError:
            pass

    # ================================================================== sự kiện từ tầng mạng -> nhật ký
    def _add_log(self, entry: dict) -> None:
        with self._lock:
            self._log_id += 1
            self._log.append({"id": self._log_id, "time": time.time(), **entry})

    def _event_loop(self) -> None:
        known = None                       # PEER_LIST đầu tiên (lúc đăng nhập) chỉ là ảnh chụp ban đầu
        while True:
            event = self.client.events.get()
            if event.kind == "peer_list":
                now = {p["username"] for p in event.data}
                if known is None:
                    known = now
                    continue
                for name in sorted(now - known):
                    self._add_log({"type": "system", "text": f"{name} vừa vào phòng"})
                for name in sorted(known - now):
                    self._add_log({"type": "system", "text": f"{name} đã rời phòng"})
                known = now
            elif event.kind == "message":
                m = event.data
                self._add_log({"type": "message", "sender": m.get("sender"), "recipient": m.get("recipient"),
                               "kind": m.get("kind"), "content": m.get("content"), "time": m.get("timestamp")})
            elif event.kind == "error":
                self._add_log({"type": "error", "text": f"[{event.data.get('code')}] {event.data.get('message')}"})
            elif event.kind == "file" and event.data["status"] in ("COMPLETED", "FAILED"):
                t = event.data
                arrow = f"gửi tới {t['peer']}" if t["direction"] == "send" else f"nhận từ {t['peer']}"
                self._add_log({"type": "system" if t["status"] == "COMPLETED" else "error",
                               "text": f"File {t['filename']} ({arrow}): {t['message']}"})
                if t["direction"] == "send" and t["path"].startswith(self.upload_dir):
                    _remove_upload(t["path"])      # bản sao tạm của file upload từ trình duyệt
            elif event.kind == "disconnected":
                self._add_log({"type": "error", "text": f"Ngắt kết nối: {event.data}"})
                time.sleep(3)              # cho trình duyệt kịp lấy thông báo cuối trước khi tắt HTTP server
                self._done.set()
                return

    def _own_message(self, to: str, text: str) -> None:
        """Server không gửi lại tin cho chính người gửi, nên tự ghi vào nhật ký (giống CLI)."""
        self._add_log({"type": "message", "sender": self.client.username, "recipient": to,
                       "kind": "broadcast" if to == "ALL" else "private", "content": text.strip()})

    # ================================================================== HTTP
    def _accept_loop(self) -> None:
        while not self._done.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        conn.settimeout(30)
        with conn:
            try:
                method, path, query, headers, rest = self._read_request(conn)
                status, ctype, body = self._route(conn, method, path, query, headers, rest)
            except HTTPError as exc:
                status, ctype, body = exc.status, "application/json", _json({"error": str(exc)})
            except (OSError, ValueError) as exc:
                status, ctype, body = 400, "application/json", _json({"error": f"Yêu cầu không hợp lệ: {exc}"})
            except Exception as exc:       # lỗi lập trình không được làm sập UI
                status, ctype, body = 500, "application/json", _json({"error": str(exc)})
            head = (f"HTTP/1.1 {status} {REASONS.get(status, '')}\r\nContent-Type: {ctype}\r\n"
                    f"Content-Length: {len(body)}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n")
            try:
                conn.sendall(head.encode("latin-1") + body)
            except OSError:
                pass

    @staticmethod
    def _read_request(conn: socket.socket):
        """Đọc request line + header. Trả về (method, path, query, headers, byte body đã lỡ đọc)."""
        data = b""
        while b"\r\n\r\n" not in data:
            if len(data) > MAX_HEADER_BYTES:
                raise HTTPError(413, "Header quá lớn")
            chunk = conn.recv(4096)
            if not chunk:
                raise ValueError("kết nối đóng giữa chừng")
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        method, target, _ = lines[0].split(" ", 2)
        headers = {}
        for line in lines[1:]:
            key, _, value = line.partition(":")
            headers[key.strip().lower()] = value.strip()
        url = urlsplit(target)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        return method.upper(), unquote(url.path), query, headers, rest

    @staticmethod
    def _content_length(headers: dict, limit: int) -> int:
        length = int(headers.get("content-length", "0"))
        if length < 0:
            raise ValueError("Content-Length âm")
        if length > limit:
            raise HTTPError(413, f"Dữ liệu quá lớn (tối đa {limit} byte)")
        return length

    def _read_body(self, conn: socket.socket, headers: dict, rest: bytes) -> bytes:
        length = self._content_length(headers, MAX_JSON_BODY)
        body = rest
        while len(body) < length:
            chunk = conn.recv(min(65536, length - len(body)))
            if not chunk:
                raise ValueError("body bị cắt")
            body += chunk
        return body[:length]

    def _route(self, conn, method, path, query, headers, rest):
        if path in STATIC_FILES:
            if method != "GET":
                raise HTTPError(405, "Chỉ hỗ trợ GET")
            name, ctype = STATIC_FILES[path]
            with open(os.path.join(WEB_DIR, name), "rb") as f:
                return 200, ctype, f.read()
        if path == "/api/state" and method == "GET":
            return 200, "application/json", _json(self._state(int(query.get("since", "0") or 0)))
        if method != "POST":
            raise HTTPError(404 if not path.startswith("/api/") else 405, f"Không có {method} {path}")
        if path == "/api/message":
            data = json.loads(self._read_body(conn, headers, rest) or b"{}")
            return 200, "application/json", _json(self._send_message(str(data.get("to", "ALL")),
                                                                     str(data.get("text", ""))))
        if path == "/api/file":
            return 200, "application/json", _json(self._upload_file(conn, query, headers, rest))
        if path == "/api/quit":
            threading.Thread(target=self.client.disconnect, daemon=True).start()
            return 200, "application/json", _json({"ok": True})
        raise HTTPError(404, f"Không có {path}")

    # ================================================================== API
    def _state(self, since: int) -> dict:
        with self._lock:
            log = [e for e in self._log if e["id"] > since]
        return {
            "status": self.client.status(),
            "peers": self.client.peers,
            "transfers": self.client.transfers(),
            "log": log,
        }

    def _send_message(self, to: str, text: str) -> dict:
        try:
            if to == "ALL":
                self.client.send_broadcast(text)
            else:
                self.client.send_private(to, text)
        except MessageError as exc:
            raise HTTPError(400, str(exc)) from None
        self._own_message(to, text)
        return {"ok": True}

    def _upload_file(self, conn, query: dict, headers: dict, rest: bytes) -> dict:
        """Ghi body ra downloads/<user>/.outbox/<tên> theo từng khối (không giữ cả file trong RAM) rồi gửi."""
        to = query.get("to", "")
        length = self._content_length(headers, MAX_UPLOAD_BYTES)
        if self.client.state != ClientState.ONLINE:
            raise HTTPError(400, "Chưa kết nối tới Server")
        if to == self.client.username or to not in {p["username"] for p in self.client.peers}:
            raise HTTPError(400, f"{to or '(trống)'} không online hoặc là chính bạn")
        # Mỗi lần upload một thư mục con riêng: giữ đúng tên gốc mà không đè file đang gửi khác
        folder = os.path.join(self.upload_dir, str(time.time_ns()))
        os.makedirs(folder)
        path = os.path.join(folder, safe_filename(query.get("name", "file")))
        received = 0
        try:
            with open(path, "wb") as f:
                data = rest[:length]
                while True:
                    f.write(data)
                    received += len(data)
                    if received >= length:
                        break
                    data = conn.recv(min(65536, length - received))
                    if not data:
                        raise ValueError("upload bị cắt giữa chừng")
            t = self.client.send_file(to, path)
        except FileTransferError as exc:
            _remove_upload(path)
            raise HTTPError(400, str(exc)) from None
        except BaseException:
            _remove_upload(path)
            raise
        return {"ok": True, "id": t.stream_id}


def _remove_upload(path: str) -> None:
    try:
        os.remove(path)
        os.rmdir(os.path.dirname(path))
    except OSError:
        pass


def _json(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False).encode("utf-8")
