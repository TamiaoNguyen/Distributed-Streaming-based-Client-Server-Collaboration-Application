"""
Cấu hình toàn cục cho hệ thống Distributed & Streaming Collaboration Application.
"""

# Cấu hình mạng cơ bản
SERVER_HOST = "127.0.0.1"
TCP_CONTROL_PORT = 5000      # Cổng TCP dùng cho Handshake & Quản lý kết nối (Step 2)
UDP_STREAM_PORT = 5001       # Cổng UDP dùng cho Streaming tin nhắn, File & Heartbeat (Step 5, 6)
UDP_DISCOVERY_PORT = 5002    # Cổng UDP Broadcast để dò tìm peers trong mạng LAN

# Giới hạn gói tin & Streaming (Tránh IP Fragmentation trên UDP, MTU chuẩn = 1500 bytes)
HEADER_SIZE = 20             # Kích thước cố định của Custom Header (20 bytes)
MAX_UDP_PAYLOAD = 1400       # Kích thước tối đa của 1 chunk dữ liệu gửi qua UDP (bytes)
TCP_BUFFER_SIZE = 4096

# Tham số Sliding Window, Retransmission & Congestion Control (Mục 6)
INITIAL_WINDOW_SIZE = 8      # Số gói tin tối đa được phép gửi khi chưa nhận ACK
MAX_WINDOW_SIZE = 64         # Ngưỡng trần cửa sổ trượt (CUBIC/BBR scaling)
RETRANSMIT_TIMEOUT = 0.5     # Thời gian chờ ACK trước khi gửi lại gói bị mất (giây)
MAX_RETRIES = 5              # Số lần gửi lại tối đa trước khi báo lỗi đứt kết nối

# Heartbeat & Resilience (Step 7)
HEARTBEAT_INTERVAL = 5.0     # Chu kỳ gửi gói tin giữ kết nối (giây)
CLIENT_TIMEOUT = 15.0        # Thời gian tối đa không phản hồi trước khi xóa khỏi danh sách active

# Giao diện HTTP Client-side UI (Step 9)
UI_HTTP_HOST = "127.0.0.1"
UI_HTTP_PORT = 8080          # Cổng mở giao diện Web cục bộ cho từng Client

# Khóa mã hóa AES-256 mặc định cho môi trường LAN (32 bytes) (Step 8)
DEFAULT_AES_KEY = b"0123456789abcdef0123456789abcdef"