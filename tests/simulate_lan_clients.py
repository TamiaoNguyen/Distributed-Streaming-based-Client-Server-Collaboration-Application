"""
Giả lập nhiều Client chạy song song (mặc định 15) để kiểm tra Server chịu tải và không sập:

    1. Đăng nhập đồng thời          mọi Client thấy đủ danh sách online
    2. Chat                         mỗi Client gửi 1 tin chung + 1 tin riêng cho Client kế tiếp
    3. Truyền file đồng thời        mỗi Client gửi 1 file cho Client kế tiếp, kiểm tra SHA-256
    4. Ngắt đột ngột                vài Client bị "kill" (đóng socket, không gửi DISCONNECT),
                                    một trong số đó đang gửi file dở
    5. Server vẫn chạy              Client mới đăng nhập được và chat với các Client còn lại

Chạy: python3 -m tests.simulate_lan_clients --clients 15 --loss-rate 0.05
Mặc định script tự mở một Server riêng trên 127.0.0.1 (cổng ngẫu nhiên). Thêm --server <IP> để dùng
Server đang chạy sẵn trong LAN (khi đó chạy Server với cùng --loss-rate nếu muốn mất gói ở cả hai chiều).
Mã thoát 0 nếu mọi bước PASS, 1 nếu có bước FAIL.
"""

import argparse
import os
import shutil
import tempfile
import threading
import time

import config
from client.core_client import CoreClient
from server.auth_tracker import PeerRegistry
from server.connection_manager import ConnectionManager
from server.stream_router import StreamRouter
from tests.test_messaging_files import sha256_of, wait_until   # import này cũng tắt log để output gọn

FINAL = ("COMPLETED", "FAILED")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTL1 - giả lập nhiều Client song song")
    parser.add_argument("--clients", type=int, default=15, help="Số Client ảo (mặc định 15)")
    parser.add_argument("--loss-rate", type=float, default=config.SIMULATED_LOSS_RATE,
                        help="Tỷ lệ mất gói UDP giả lập (0.0-1.0)")
    parser.add_argument("--file-size", type=int, default=256, help="Kích thước mỗi file thử, tính bằng KB")
    parser.add_argument("--drop", type=int, default=3, help="Số Client bị ngắt đột ngột")
    parser.add_argument("--server", help="IP của Server đang chạy sẵn (mặc định: tự mở Server riêng)")
    parser.add_argument("--tcp-port", type=int, default=config.TCP_CONTROL_PORT, help="Cổng TCP khi dùng --server")
    args = parser.parse_args()
    if args.clients < 3:
        parser.error("--clients phải >= 3")
    if not 1 <= args.drop <= args.clients - 2:
        parser.error("--drop phải từ 1 tới clients - 2 (cần ít nhất 2 Client còn lại)")
    return args


class Simulation:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.tmp = tempfile.mkdtemp(prefix="btl1-sim-")
        self.clients: list[CoreClient] = []
        self.failed = 0
        self.server = None
        self.host, self.port = args.server, args.tcp_port
        if not args.server:                          # Server riêng trong cùng tiến trình, nối dây giống server/main.py
            registry = PeerRegistry()
            router = StreamRouter(registry, "127.0.0.1", 0, loss_rate=args.loss_rate)
            router.start()
            manager = ConnectionManager(registry, "127.0.0.1", 0, udp_stream_port=router.port,
                                        on_peer_removed=router.on_peer_left)
            router.send_error = manager.send_error
            manager.start()
            self.server = (manager, router)
            self.host, self.port = "127.0.0.1", manager.port

    # ------------------------------------------------------------------ tiện ích
    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.failed += not ok
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""), flush=True)
        return ok

    def connect(self, username: str) -> CoreClient:
        client = CoreClient(username, server_host=self.host, tcp_port=self.port,
                            download_dir=os.path.join(self.tmp, "downloads"), loss_rate=self.args.loss_rate)
        client.connect(timeout=5.0)
        client.messages = []                         # tin nhắn nhận được (CoreClient chỉ đưa qua hàng đợi events)

        def collect():
            while True:
                event = client.events.get()
                if event.kind == "message":
                    client.messages.append(event.data)
                elif event.kind == "disconnected":
                    return

        threading.Thread(target=collect, daemon=True).start()
        self.clients.append(client)
        return client

    def make_file(self, name: str, size: int) -> str:
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as f:
            f.write(os.urandom(size))
        return path

    @staticmethod
    def received(client: CoreClient, sender: str) -> dict | None:
        """Phiên nhận file (mới nhất) của `client` từ `sender`."""
        for t in reversed(client.transfers()):
            if t["direction"] == "recv" and t["peer"] == sender:
                return t
        return None

    @staticmethod
    def kill(client: CoreClient) -> None:
        """Giả lập tiến trình bị kill: dừng heartbeat và đóng socket, KHÔNG gửi DISCONNECT."""
        client._stop.set()
        client._close_sockets()

    # ------------------------------------------------------------------ kịch bản
    def run(self) -> int:
        n, a = self.args.clients, self.args
        where = f"Server sẵn có {self.host}:{self.port}" if a.server else f"Server riêng 127.0.0.1:{self.port}"
        print(f"Giả lập {n} Client, mất gói {a.loss_rate:.0%}, file {a.file_size} KB, ngắt đột ngột {a.drop}. {where}")
        started = time.monotonic()

        # 1. Đăng nhập đồng thời
        errors = []

        def login(i: int) -> None:
            try:
                self.connect(f"sim{i:02d}")
            except Exception as exc:                 # noqa: BLE001 - gom mọi lỗi để báo cáo
                errors.append(f"sim{i:02d}: {exc}")

        threads = [threading.Thread(target=login, args=(i,)) for i in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if not self.check(f"1. {n} Client đăng nhập đồng thời", not errors, "; ".join(errors)):
            return 1                                 # không đủ Client thì các bước sau vô nghĩa
        self.clients.sort(key=lambda c: c.username)
        clients = self.clients[:]
        # Dùng --server thì có thể có người thật đang online, nên chỉ đếm Client của script
        mine = lambda c: {p["username"] for p in c.peers if p["username"].startswith("sim")}  # noqa: E731
        ok = wait_until(lambda: all(len(mine(c)) == n for c in clients), timeout=10)
        self.check("   Mọi Client thấy đủ danh sách online", ok, f"min {min(len(mine(c)) for c in clients)}/{n}")
        ids = {c.client_id for c in clients}
        self.check("   client_id không trùng", len(ids) == n, f"{len(ids)} id")

        # 2. Chat: tin chung + tin riêng
        for i, c in enumerate(clients):
            c.send_broadcast(f"chào cả phòng, tôi là {c.username}")
            c.send_private(clients[(i + 1) % n].username, f"tin riêng từ {c.username}")

        def chat_ok(i: int) -> bool:
            c, prev = clients[i], clients[i - 1].username
            senders = {m["sender"] for m in c.messages if m["kind"] == "broadcast" and m["sender"].startswith("sim")}
            private = [m["sender"] for m in c.messages if m["kind"] == "private"]
            return len(senders) == n - 1 and private == [prev]

        ok = wait_until(lambda: all(chat_ok(i) for i in range(n)), timeout=30)
        bad = [clients[i].username for i in range(n) if not chat_ok(i)]
        self.check(f"2. Chat: mỗi Client nhận {n - 1} tin chung và đúng 1 tin riêng", ok, "thiếu: " + ", ".join(bad) if bad else "")

        # 3. Truyền file đồng thời: sim i -> sim i+1 (n luồng file cùng lúc qua Server)
        t0 = time.monotonic()
        sources = {}
        for i, c in enumerate(clients):
            path = self.make_file(f"file_{c.username}.bin", a.file_size * 1024)
            sources[c.username] = sha256_of(path)
            c.send_file(clients[(i + 1) % n].username, path)

        def file_done(i: int) -> bool:
            t = self.received(clients[i], clients[i - 1].username)
            return t is not None and t["status"] in FINAL

        wait_until(lambda: all(file_done(i) for i in range(n)), timeout=120, interval=0.1)
        bad = []
        for i, c in enumerate(clients):
            t = self.received(c, clients[i - 1].username)
            if t is None or t["status"] != "COMPLETED":
                bad.append(f"{c.username}: {t['status'] + ' ' + t['message'] if t else 'không nhận được'}")
            elif sha256_of(t["path"]) != sources[clients[i - 1].username]:
                bad.append(f"{c.username}: sai SHA-256")
        self.check(f"3. {n} file truyền đồng thời, SHA-256 khớp", not bad,
                   "; ".join(bad) if bad else f"{time.monotonic() - t0:.1f}s")

        # 4. Ngắt đột ngột: Client cuối đang gửi file lớn cho sim00 thì bị kill cùng các Client khác
        victims, survivors = clients[n - a.drop:], clients[:n - a.drop]
        sender, receiver = victims[0], survivors[0]
        sender.send_file(receiver.username, self.make_file("big.bin", max(a.file_size * 8, 4096) * 1024))

        def in_progress() -> bool:
            return any(t["filename"] == "big.bin" and t["done_chunks"] > 0 for t in receiver.transfers())

        wait_until(in_progress, timeout=15)
        for v in victims:
            self.kill(v)
        gone = {v.username for v in victims}
        ok = wait_until(lambda: all(not (mine(c) & gone) for c in survivors), timeout=10)
        self.check(f"4. {a.drop} Client ngắt đột ngột: {len(survivors)} Client còn lại thấy danh sách cập nhật", ok)
        big = lambda: next((t for t in receiver.transfers() if t["filename"] == "big.bin"), None)  # noqa: E731
        ok = wait_until(lambda: big() is not None and big()["status"] in FINAL, timeout=15)
        t = big()
        self.check("   Phiên file dang dở kết thúc, không treo", ok,
                   f"{'đã hủy' if t['status'] == 'FAILED' else 'đã xong'}: {t['message']}" if t
                   else "sim00 chưa nhận được FILE_INIT")

        # 5. Server vẫn phục vụ: Client mới vào được và chat với những Client còn lại
        try:
            late = self.connect("simlate")
            late.send_broadcast("tôi vào sau")
            ok = wait_until(lambda: all(any(m["sender"] == "simlate" for m in c.messages) for c in survivors), timeout=15)
            self.check("5. Server vẫn chạy: Client mới đăng nhập và chat được", ok)
        except Exception as exc:                     # noqa: BLE001
            self.check("5. Server vẫn chạy: Client mới đăng nhập và chat được", False, str(exc))

        stats = [c.endpoint.stats for c in self.clients if c.endpoint]
        total = lambda key: sum(s.get(key, 0) for s in stats)  # noqa: E731
        print(f"Thống kê UDP phía Client: gửi {total('sent')}, nhận {total('received')}, "
              f"gửi lại {total('retransmitted') + total('fast_retransmitted')}, trùng {total('duplicates')}")
        print(f"Kết quả: {'TẤT CẢ PASS' if not self.failed else f'{self.failed} bước FAIL'} "
              f"sau {time.monotonic() - started:.1f}s")
        return 1 if self.failed else 0

    def close(self) -> None:
        for c in self.clients:
            c.disconnect()
        if self.server:
            manager, router = self.server
            manager.stop()
            router.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)


def main() -> int:
    sim = Simulation(parse_args())
    try:
        return sim.run()
    finally:
        sim.close()


if __name__ == "__main__":
    raise SystemExit(main())
