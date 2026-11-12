"""
Cấu hình toàn cục cho hệ thống Distributed & Streaming Collaboration Application.

Mọi hằng số dùng chung giữa Client, Server và bộ kiểm thử đặt tại đây.
Riêng các hằng số mô tả cấu trúc gói tin (HEADER_FORMAT, HEADER_SIZE, MAGIC_BYTES)
nằm trong protocol/packet.py để chỉ có MỘT nơi định nghĩa định dạng nhị phân.
"""

import os

# ---------------------------------------------------------------------------
# Mạng
# ---------------------------------------------------------------------------
PROTOCOL_VERSION = "1.0"     # Phiên bản giao thức, kiểm tra trong HANDSHAKE_SYN
SERVER_HOST = "127.0.0.1"    # Địa chỉ Client dùng để kết nối Server (đổi thành IP LAN, ví dụ 192.168.1.x)
SERVER_BIND_HOST = "0.0.0.0" # Địa chỉ Server lắng nghe (mọi card mạng)
TCP_CONTROL_PORT = 5000      # TCP: Handshake, Auth, PEER_LIST, DISCONNECT, ERROR
UDP_STREAM_PORT = 5001       # UDP: tin nhắn, file, HEARTBEAT, PACKET_ACK
UDP_DISCOVERY_PORT = 5002    # UDP Broadcast: Client dò tìm Server trong LAN (tùy chọn --discover)

# ---------------------------------------------------------------------------
# Kích thước gói tin
# ---------------------------------------------------------------------------
# Giới hạn payload của MỘT datagram UDP (đã tính cả phần mã hóa).
# 20B header + 1200B payload + 8B UDP + 20B IPv4 = 1248B < 1280B
# -> không bị phân mảnh IP kể cả trên VPN có MTU nhỏ (WireGuard/OpenVPN ~1400B).
MAX_UDP_PAYLOAD = 1200

# Số byte dữ liệu file GỐC trong mỗi FILE_CHUNK.
# Sau mã hóa AES-GCM (+28B: nonce 12B + tag 16B) = 1052B <= MAX_UDP_PAYLOAD.
FILE_CHUNK_SIZE = 1024

TCP_BUFFER_SIZE = 4096       # Số byte đọc mỗi lần recv() trên TCP
UDP_RECV_SIZE = 2048         # Bộ đệm recvfrom() trên UDP (lớn hơn 1 datagram tối đa)

# ---------------------------------------------------------------------------
# Sliding Window, Retransmission & Congestion Control (CUBIC)
# ---------------------------------------------------------------------------
INITIAL_WINDOW_SIZE = 8      # cwnd khởi điểm (số gói được gửi khi chưa nhận ACK)
MIN_WINDOW_SIZE = 4          # cwnd không giảm dưới ngưỡng này (>= FAST_RETRANSMIT_THRESHOLD + 1 để Fast Retransmit luôn hoạt động)
MAX_WINDOW_SIZE = 64         # Trần cwnd, đồng thời là cửa sổ nhận cố định (flow control)
CUBIC_BETA = 0.7             # Hệ số giảm cửa sổ khi mất gói: cwnd = cwnd * 0.7
CUBIC_C = 0.4                # Hằng số tăng trưởng của hàm bậc ba CUBIC
RETRANSMIT_TIMEOUT = 0.5     # Thời gian chờ ACK trước khi gửi lại (giây, cố định)
FAST_RETRANSMIT_THRESHOLD = 3 # Có >= 3 gói SAU gói s đã được ACK mà s chưa có ACK -> coi s đã mất, gửi lại ngay
MAX_RETRIES = 5              # Gửi lại quá số lần này -> hủy luồng (stream) và báo lỗi

# ---------------------------------------------------------------------------
# Heartbeat & Resilience
# ---------------------------------------------------------------------------
HEARTBEAT_INTERVAL = 5.0     # Chu kỳ Client gửi HEARTBEAT qua UDP (giây)
CLIENT_TIMEOUT = 15.0        # Quá thời gian này không có HEARTBEAT -> Server xóa Client
REAPER_INTERVAL = 1.0        # Chu kỳ luồng Reaper trên Server quét Client hết hạn (giây)
DISCOVERY_TIMEOUT = 2.0      # Client chờ PEER_DISCOVER|ACK tối đa (giây) khi chạy --discover
HANDSHAKE_TIMEOUT = 10.0     # Thời gian tối đa cho Handshake + Auth trên TCP (chống client treo kết nối)
FILE_ACCEPT_TIMEOUT = 10.0   # Thời gian chờ FILE_ACCEPT từ người nhận (giây)

# ---------------------------------------------------------------------------
# Xác thực & Bảo mật
# ---------------------------------------------------------------------------
# Mật khẩu chung của "phòng" LAN; Client gửi kèm username trong AUTH_REQ (đã mã hóa).
AUTH_PASSWORD = os.environ.get("BTL1_PASSWORD", "mmt2026")

# Khóa đối xứng AES-256 dùng chung (Pre-Shared Key, 32 bytes).
# Có thể ghi đè bằng biến môi trường BTL1_AES_KEY (64 ký tự hex).
_key_hex = os.environ.get("BTL1_AES_KEY")
AES_KEY = bytes.fromhex(_key_hex) if _key_hex else b"0123456789abcdef0123456789abcdef"
assert len(AES_KEY) == 32, "AES_KEY phải dài đúng 32 bytes (AES-256)"

# ---------------------------------------------------------------------------
# Giao diện HTTP Client-side UI
# ---------------------------------------------------------------------------
UI_HTTP_HOST = "127.0.0.1"
UI_HTTP_PORT = 8080          # Mỗi Client trên cùng máy cần một cổng riêng (--http-port)

# ---------------------------------------------------------------------------
# Lưu trữ & Kiểm thử
# ---------------------------------------------------------------------------
DOWNLOAD_DIR = "downloads"   # File nhận được lưu tại downloads/<username>/
SIMULATED_LOSS_RATE = 0.0    # Tỷ lệ cố ý bỏ gói UDP khi gửi (0.0-1.0)
