"""
Điểm khởi chạy Client.

    python3 -m client.main --username alice --password mmt2026 [--server 127.0.0.1] [--ui cli | --ui web --http-port 8080]
"""

from __future__ import annotations

import argparse
import logging
import sys

import config
from client.core_client import ConnectionFailed, CoreClient, discover_server
from client.ui.cli import CLI
from client.ui.local_http_server import WebUI


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTL1 - Client")
    parser.add_argument("--username", "-u", required=True)
    parser.add_argument("--password", "-p", required=True, help="Mật khẩu phòng (Server kiểm tra trong AUTH_REQ)")
    parser.add_argument("--server", default=config.SERVER_HOST, help="Địa chỉ IP của Server")
    parser.add_argument("--tcp-port", type=int, default=config.TCP_CONTROL_PORT)
    parser.add_argument("--ui", choices=["cli", "web"], default="cli")
    parser.add_argument("--http-port", type=int, default=config.UI_HTTP_PORT)
    parser.add_argument("--discover", action="store_true", help="Tự tìm Server bằng UDP broadcast")
    parser.add_argument("--download-dir", default=config.DOWNLOAD_DIR, help="Thư mục lưu file nhận được")
    parser.add_argument("--loss-rate", type=float, default=config.SIMULATED_LOSS_RATE,
                        help="Giả lập tỷ lệ mất gói UDP khi gửi (0.0-1.0), để demo truyền tin cậy")
    parser.add_argument("--verbose", "-v", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%H:%M:%S")

    if args.discover:
        print(f"Đang dò tìm Server trong LAN (UDP broadcast :{config.UDP_DISCOVERY_PORT}) ...")
        found = discover_server()
        if found is None:
            print(f"Không tìm thấy Server sau {config.DISCOVERY_TIMEOUT:.0f} s. Hãy dùng --server <IP>.")
            return 1
        args.server, args.tcp_port = found
    client = CoreClient(args.username, args.password, args.server, args.tcp_port,
                        download_dir=args.download_dir, loss_rate=args.loss_rate)
    web = None
    if args.ui == "web":
        try:                                   # mở cổng HTTP trước khi đăng nhập để báo lỗi trùng cổng sớm
            web = WebUI(client, args.http_port)
        except OSError as exc:
            print(f"Không mở được Web UI tại {config.UI_HTTP_HOST}:{args.http_port}: {exc}. Thử --http-port khác.")
            return 1
    print(f"Đang kết nối tới {args.server}:{args.tcp_port} ...")
    try:
        client.connect()
    except ConnectionFailed as exc:
        print(f"Không kết nối được: {exc}")
        if web:
            web.stop()
        return 1
    return web.run() if web else CLI(client).run()


if __name__ == "__main__":
    sys.exit(main())
