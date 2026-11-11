"""
Điểm khởi chạy Server / Tracker.

    python3 -m server.main [--host 0.0.0.0] [--tcp-port 5000] [--udp-port 5001] [--verbose]
"""

from __future__ import annotations

import argparse
import logging
import sys
import time

import config
from server.auth_tracker import PeerRegistry
from server.connection_manager import ConnectionManager
from server.error_handler import describe_socket_error, setup_logging
from server.stream_router import StreamRouter

log = logging.getLogger("server")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTL1 - Server/Tracker")
    parser.add_argument("--host", default=config.SERVER_BIND_HOST, help="Địa chỉ lắng nghe (mặc định 0.0.0.0)")
    parser.add_argument("--tcp-port", type=int, default=config.TCP_CONTROL_PORT)
    parser.add_argument("--udp-port", type=int, default=config.UDP_STREAM_PORT)
    parser.add_argument("--verbose", "-v", action="store_true", help="In log DEBUG (từng gói tin)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    setup_logging(args.verbose)

    registry = PeerRegistry()
    router = StreamRouter(registry, args.host, args.udp_port)
    manager = ConnectionManager(registry, args.host, args.tcp_port, udp_stream_port=args.udp_port)
    try:
        router.start()
        manager.udp_stream_port = router.port
        manager.start()
    except OSError as exc:
        log.error("Không mở được cổng (%s). Có tiến trình khác đang dùng cổng này?", describe_socket_error(exc))
        router.stop()
        return 1

    log.info("Server đang chạy. Nhấn Ctrl+C để dừng.")
    try:
        while True:                # time.sleep()
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Đang dừng Server...")
    finally:
        manager.stop()
        router.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
