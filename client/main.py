"""
Điểm khởi chạy Client.

    python3 -m client.main --username alice [--server 127.0.0.1] [--ui cli]
"""

from __future__ import annotations

import argparse
import logging
import sys

import config
from client.core_client import ConnectionFailed, CoreClient
from client.ui.cli import CLI


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTL1 - Client")
    parser.add_argument("--username", "-u", required=True)
    parser.add_argument("--password", default=config.AUTH_PASSWORD, help="Mật khẩu phòng (mặc định trong config)")
    parser.add_argument("--server", default=config.SERVER_HOST, help="Địa chỉ IP của Server")
    parser.add_argument("--tcp-port", type=int, default=config.TCP_CONTROL_PORT)
    parser.add_argument("--ui", choices=["cli", "web"], default="cli")
    parser.add_argument("--http-port", type=int, default=config.UI_HTTP_PORT)
    parser.add_argument("--discover", action="store_true", help="Tự tìm Server bằng UDP broadcast")
    parser.add_argument("--verbose", "-v", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s", datefmt="%H:%M:%S")

    if args.discover:
        print("--discover chưa được hiện thực, dùng --server <IP>.")  # TODO: PEER_DISCOVER qua UDP :5002
    if args.ui == "web":
        print("Web UI chưa được hiện thực (Ngày 5), hãy dùng --ui cli.")
        return 2

    client = CoreClient(args.username, args.password, args.server, args.tcp_port)
    print(f"Đang kết nối tới {args.server}:{args.tcp_port} ...")
    try:
        client.connect()
    except ConnectionFailed as exc:
        print(f"Không kết nối được: {exc}")
        return 1
    return CLI(client).run()


if __name__ == "__main__":
    sys.exit(main())
