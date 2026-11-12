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
from server.connection_manager import ConnectionManager, DiscoveryResponder
from server.error_handler import describe_socket_error, setup_logging
from server.stream_router import StreamRouter

log = logging.getLogger("server")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BTL1 - Server/Tracker")
    parser.add_argument("--host", default=config.SERVER_BIND_HOST, help="Địa chỉ lắng nghe (mặc định 0.0.0.0)")
    parser.add_argument("--tcp-port", type=int, default=config.TCP_CONTROL_PORT)
    parser.add_argument("--udp-port", type=int, default=config.UDP_STREAM_PORT)
    parser.add_argument("--loss-rate", type=float, default=config.SIMULATED_LOSS_RATE,
                        help="Giả lập tỷ lệ mất gói UDP khi gửi (0.0-1.0), để demo truyền tin cậy")
    parser.add_argument("--verbose", "-v", action="store_true", help="In log DEBUG (từng gói tin)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    setup_logging(args.verbose)

    registry = PeerRegistry()
    router = StreamRouter(registry, args.host, args.udp_port, loss_rate=args.loss_rate)
    manager = ConnectionManager(registry, args.host, args.tcp_port, udp_stream_port=args.udp_port,
                                on_peer_removed=router.on_peer_left)
    router.send_error = manager.send_error
    for name, port, start in (("UDP", args.udp_port, router.start), ("TCP", args.tcp_port, manager.start)):
        try:
            manager.udp_stream_port = router.port
            start()
        except OSError as exc:
            log.error("Không mở được cổng %s %d (%s).", name, port, describe_socket_error(exc))
            log.error("Kiểm tra tiến trình đang dùng cổng: lsof -nP -i%s:%d (macOS/Linux) hoặc "
                      "netstat -ano | findstr :%d (Windows). Hoặc chạy với --%s-port <cổng khác>.",
                      name, port, port, name.lower())
            if name == "TCP" and port == 5000:
                log.error("macOS: cổng 5000 thường bị AirPlay Receiver chiếm -> tắt trong "
                          "System Settings > General > AirDrop & Handoff, hoặc dùng --tcp-port 6000.")
            router.stop()
            return 1

    # Dò tìm LAN là tùy chọn: nếu cổng 5002 bận thì Server vẫn chạy, Client dùng --server <IP>
    discovery = DiscoveryResponder(args.host, config.UDP_DISCOVERY_PORT, manager.port, router.port)
    try:
        discovery.start()
    except OSError as exc:
        log.warning("Không mở được cổng dò tìm UDP %d (%s), bỏ qua --discover.",
                    config.UDP_DISCOVERY_PORT, describe_socket_error(exc))

    log.info("Server đang chạy. Nhấn Ctrl+C để dừng.")
    try:
        while True:                # time.sleep()
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("Đang dừng Server...")
    finally:
        discovery.stop()
        manager.stop()
        router.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
