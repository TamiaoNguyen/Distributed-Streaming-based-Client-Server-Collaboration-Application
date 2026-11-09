# Báo Cáo Kỹ Thuật: Thách Thức Thiết Kế Mạng & Giải Pháp Kỹ Thuật (Network Challenges & Engineering Solutions)

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application (BTL1)  
** Kiến trúc Giao thức:** Hybrid TCP Control (`Port 5000`) & Multiplexed Reliable UDP Streaming (`Port 5001, 5002`)

---

## Tóm Tắt Điều Hành (Executive Summary)

Việc xây dựng một hệ thống cộng tác thời gian thực hỗ trợ đồng thời nhắn tin độ trễ thấp (Low-latency Messaging) và truyền tập tin dung lượng lớn (Reliable File Transfer) chỉ bằng thư viện `socket` thuần của Python đặt ra bốn bài toán kinh điển của hệ thống phân tán: (1) Mất gói, đảo thứ tự và phân mảnh IP trên UDP; (2) Nghẽn đầu hàng đợi (Head-of-Line Blocking) khi ghép chung luồng file và luồng chat; (3) Dính gói/phân mảnh dòng byte trên kênh điều khiển TCP; và (4) Xung đột tài nguyên đa luồng (Race Conditions/Deadlocks) cùng sự cố ngắt kết nối đột ngột từ phía Client. Báo cáo này phân tích nguyên nhân gốc rễ và trình bày giải pháp kỹ thuật đã được hiện thực hóa trong hệ thống.

---

## 1. Thách Thức 1: UDP Packet Loss, Out-of-Order Delivery & IP Fragmentation

### 1.1. Phân Tích Vấn Đề
Giao thức UDP (`SOCK_DGRAM`) không đảm bảo độ tin cậy: gói tin có thể bị rớt tại bộ đệm router LAN, đến đích sai thứ tự hoặc bị biến dạng bit. Nghiêm trọng hơn, nếu ứng dụng đẩy một khối dữ liệu lớn (ví dụ 8 KB – 64 KB) xuống một datagram UDP duy nhất vượt quá ngưỡng **MTU (Maximum Transmission Unit = 1500 bytes)** của tầng liên kết Ethernet, tầng IP sẽ buộc phải cắt nhỏ datagram đó thành nhiều mảnh IP (**IP Fragmentation**). Chỉ cần **một mảnh IP đơn lẻ bị thất lạc**, toàn bộ datagram UDP lớn sẽ bị hệ điều hành phía nhận vứt bỏ hoàn toàn, làm tỷ lệ mất gói tăng theo cấp số nhân và gây bão truyền lại.

### 1.2. Giải Pháp Kỹ Thuật Đã Hiện Thực
1. **Triệt tiêu IP Fragmentation từ Tầng Ứng Dụng (`config.py` & `file_streamer.py`):**
   - Ấn định hằng số `MAX_UDP_PAYLOAD = 1400` bytes và `HEADER_SIZE = 20` bytes (`HEADER_FORMAT = "!2sBBIIIHH"`).
   - Tổng kích thước mỗi gói UDP tầng ứng dụng tối đa là `1420 bytes`. Ngay cả khi cộng thêm `8 bytes` UDP Header và `20 bytes` IPv4 Header (`1448 bytes < 1500 bytes MTU`), gói tin vẫn nằm gọn trong một khung Ethernet duy nhất, loại bỏ 100% hiện tượng phân mảnh IP.
2. **Đảm bảo Độ tin cậy & Thứ tự bằng Sliding Window + Selective ACK (`protocol/reliable_udp.py`):**
   - Mỗi gói tin được gán số thứ tự tăng đơn điệu `seq_num` (`uint32`) và kiểm tra lỗi bit bằng **16-bit Internet Checksum** (`calculate_checksum()` trong `protocol/packet.py`) kết hợp kiểm tra **SHA-256** toàn cục khi kết thúc truyền file (`FILE_END = 0x33`).
   - Phía gửi duy trì cửa sổ trượt khởi tạo `INITIAL_WINDOW_SIZE = 8` và mở rộng động tới `MAX_WINDOW_SIZE = 64` nhờ mô-đun `CongestionControl` (mô phỏng CUBIC/BBR).
   - Phía nhận sử dụng bộ đệm **Out-of-Order Buffer** để lưu tạm các gói đến sớm và gửi xác nhận chọn lọc `PACKET_ACK (0x40)` với cờ `PacketFlag.ACK (0x04)` cho từng `seq_num` đã nhận.
   - Khi một gói quá hạn `RETRANSMIT_TIMEOUT = 0.5s` mà chưa có ACK, bên gửi **chỉ truyền lại đúng gói bị mất (Selective Retransmission)** với cờ `PacketFlag.RET (0x08)` được bật (tối đa `MAX_RETRIES = 5` lần), tiết kiệm tối đa băng thông LAN.

---

## 2. Thách Thức 2: Head-of-Line (HoL) Blocking Khi Vừa Truyền File Lớn Vừa Nhắn Tin

### 2.1. Phân Tích Vấn Đề
Nếu toàn bộ dữ liệu (cả các mảnh `FILE_CHUNK` lẫn tin nhắn `MSG_BROADCAST`/`MSG_UNICAST`) được truyền chung trên một dòng tuần tự duy nhất (như TCP truyền thống hoặc RUDP đơn kênh), sự cố rớt một gói `FILE_CHUNK` (ví dụ `seq_num = 2`) sẽ buộc tầng giao vận phải chặn đứng mọi gói tin đến sau trong suốt thời gian chờ truyền lại (`>= 0.5s`). Hệ quả là các tin nhắn chat khẩn cấp của người dùng bị kẹt cứng phía sau luồng tải file, gây ra hiện tượng **Head-of-Line (HoL) Blocking** và làm giảm trải nghiệm cộng tác thời gian thực.

### 2.2. Giải Pháp Kỹ Thuật Đã Hiện Thực
- **Ghép Kênh Đa Luồng Độc Lập Trên UDP (`protocol/stream_multiplexer.py`):**
  - Lấy cảm hứng từ kiến trúc của **QUIC (RFC 9000)** và **Steam GameNetworkingSockets**, tầng socket UDP chỉ đọc các khối byte thô và bàn giao việc tái tổ hợp lên tầng ứng dụng thông qua trường `stream_id` (`4 bytes uint32` tại offset `4..7` trong Header 20 bytes).
  - Mỗi phiên truyền file (`FILE_INIT`, `FILE_CHUNK`, `FILE_END`) và mỗi luồng tin nhắn (`MSG_BROADCAST`, `MSG_UNICAST`) được cấp phát một `stream_id` riêng biệt với không gian số thứ tự `seq_num` và hàng đợi `SlidingWindow` hoàn toàn độc lập.
  - Khi `stream_id = 101` (File Transfer) bị mất gói `seq_num = 2` và phải chờ `RETRANSMIT_TIMEOUT = 0.5s`, chỉ có bộ đệm của `stream_id = 101` tạm dừng; trong khi đó, gói tin nhắn trên `stream_id = 102` đến sau vẫn được `StreamMultiplexer` giải mã AES-256 (`PacketFlag.ENC = 0x02`) và đẩy thẳng lên giao diện người dùng ngay lập tức với độ trễ bằng `0`.

---

## 3. Thách Thức 3: TCP Byte-Stream Stickiness / Fragmentation Trên Kênh Điều Khiển

### 3.1. Phân Tích Vấn Đề
Trên kênh điều khiển **TCP Control Plane (`TCP_CONTROL_PORT = 5000`)**, hệ điều hành xử lý dữ liệu như một dòng byte liên tục không có ranh giới bản tin. Khi Client gửi liên tiếp `HANDSHAKE_SYN (0x01)` và `AUTH_REQ (0x03)`, hoặc khi Server gửi danh sách `PEER_LIST (0x11)` lớn, một lời gọi `socket.recv(TCP_BUFFER_SIZE = 4096)` có thể trả về:
- Nhiều gói tin bị gộp chung trong một buffer (**Sticky Packets / Coalescing**), hoặc
- Một gói tin bị cắt làm đôi qua hai lần `recv()` liên tiếp (**Partial / Fragmented Read**).
Nếu gọi trực tiếp `Packet.from_bytes()` trên kết quả trả về của `recv()`, ứng dụng sẽ gặp lỗi thiếu byte hoặc làm rơi mất các gói tin nối đuôi phía sau.

### 3.2. Giải Pháp Kỹ Thuật Đã Hiện Thực
- **Bộ Đệm Đóng Khung Độ Dài Trước `TCPStreamBuffer` (`protocol/packet.py`):**
  - Thiết kế lớp `TCPStreamBuffer` sử dụng cấu trúc `bytearray` tích lũy dữ liệu qua phương thức `feed(data)`.
  - Trong `extract_packets()`, vòng lặp kiểm tra điều kiện đủ Header tối thiểu (`len(self.buffer) >= HEADER_SIZE = 20`).
  - Tiếp theo, đọc trước trường `payload_len` (`2 bytes uint16`) nằm cố định tại offset `16:18` bằng lệnh `struct.unpack("!H", self.buffer[16:18])[0]`.
  - Tính tổng kích thước gói tin hoàn chỉnh `total_packet_size = 20 + payload_len`. Nếu `len(self.buffer) < total_packet_size`, bộ đệm giữ nguyên dữ liệu và thoát vòng lặp chờ lần `recv()` kế tiếp. Nếu đã đủ, bộ đệm cắt chính xác `self.buffer[:total_packet_size]`, xóa khỏi buffer và khởi tạo đối tượng `Packet`, xử lý hoàn hảo cả hai trường hợp dính gói lẫn phân mảnh gói trên TCP.

---

## 4. Thách Thức 4: Race Conditions, Deadlocks & Sudden Client Disconnections

### 4.1. Phân Tích Vấn Đề
Hệ thống phải phục vụ đồng thời **10–20+ Clients** trên Server và xử lý song song nhiều tác vụ (đọc/ghi TCP, đọc/ghi UDP, bộ định thời Retransmission, luồng Heartbeat, luồng UI CLI/HTTP) trên Client. Nếu nhiều luồng cùng truy cập và sửa đổi bảng danh sách người dùng trực tuyến (`Active Peer Registry`) hoặc bộ đệm cửa sổ trượt (`unacked_packets`) mà không có cơ chế đồng bộ hợp lý, hệ thống sẽ gặp **Race Condition** (`RuntimeError: dictionary changed size during iteration`) hoặc **Deadlock** (khi hai luồng giữ khóa chéo nhau trong lúc chờ I/O mạng). Ngoài ra, khi một Client bị sập nguồn hoặc rớt mạng đột ngột mà không gửi gói `DISCONNECT (0x05)`, Server có nguy cơ giữ lại "zombie session" và gặp lỗi `BrokenPipeError` / `ConnectionResetError` khi định tuyến tin nhắn tới Client đó.

### 4.2. Giải Pháp Kỹ Thuật Đã Hiện Thực
1. **Kiến Trúc Thread-Safe Locks & Non-Blocking Queues:**
   - Bảo vệ toàn bộ cấu trúc dữ liệu chia sẻ (`Active Peer Registry` trong `auth_tracker.py` và bảng `streams` trong `stream_multiplexer.py`) bằng khóa tái nhập `threading.RLock()`.
   - Áp dụng nguyên tắc **Zero I/O Inside Lock**: các luồng chỉ giữ khóa trong vài micro-giây để sao chép danh sách đích hoặc cập nhật trạng thái trong bộ nhớ, tuyệt đối không gọi `socket.send()` hay `socket.recv()` bên trong khối `with lock:` nhằm loại bỏ hoàn toàn nguy cơ Deadlock.
   - Tách biệt luồng mạng và luồng giao diện (`cli.py` và `local_http_server.py` tại cổng `8080`) thông qua hàng đợi an toàn luồng `queue.Queue`.
2. **Phát Hiện Rớt Mạng Tự Động & Cô Lập Lỗi (`auth_tracker.py` & `error_handler.py`):**
   - Mỗi Client phát gói `HEARTBEAT (0x12)` định kỳ mỗi `HEARTBEAT_INTERVAL = 5.0` giây qua UDP.
   - Luồng Reaper trên Server kiểm tra liên tục: bất kỳ Client nào không phản hồi quá `CLIENT_TIMEOUT = 15.0` giây sẽ bị thu hồi phiên tự động, đóng socket liên quan và phát bản tin `PEER_LIST (0x11)` cập nhật tới toàn bộ các peers còn lại.
   - Mô-đun `error_handler.py` bọc toàn bộ các thao tác socket trong cơ chế bắt lỗi tường minh (`socket.timeout`, `BrokenPipeError`, `ConnectionResetError`, `OSError`, `ValueError` checksum), đảm bảo một Client gặp sự cố không bao giờ làm gián đoạn tiến trình Server.

---

## 5. Bảng Tổng Hợp Đối Chiếu Thách Thức & Giải Pháp

| Thách thức kỹ thuật | Nguyên nhân gốc rễ | Giải pháp & Tham số chuẩn (`config.py` / `protocol/`) | Kết quả đạt được |
| :--- | :--- | :--- | :--- |
| **1. Phân mảnh IP & Mất gói UDP** | Datagram > 1500B MTU; UDP không có ACK/Retransmit | `MAX_UDP_PAYLOAD = 1400` (`<= 1420B`/gói); Sliding Window (`8..64`), Selective ACK (`0x40`), `RETRANSMIT_TIMEOUT = 0.5s`, `RET = 0x08`, Checksum 16-bit + SHA-256 | Không bị IP Fragmentation; truyền file nhị phân đa định dạng chính xác 100% |
| **2. Head-of-Line (HoL) Blocking** | Dùng chung một hàng đợi tuần tự cho cả File và Chat | Ghép kênh `StreamMultiplexer` theo trường `stream_id` (`4B uint32`) độc lập trên cổng UDP `5001` | Rớt gói ở luồng tải file không làm trễ luồng tin nhắn thời gian thực |
| **3. Dính gói / Cắt gói trên TCP** | TCP là dòng byte không bảo toàn ranh giới gói tin | `TCPStreamBuffer` đọc trước `payload_len` tại offset `16:18` (`!H`) để tách đúng gói `20 + payload_len` bytes | Xử lý chính xác 100% các gói điều khiển gửi dồn tốc độ cao trên cổng `5000` |
| **4. Race Condition, Deadlock & Rớt mạng** | Đa luồng 10–20+ clients & Client thoát đột ngột | `threading.RLock` (không giữ khóa khi I/O), `queue.Queue`, `HEARTBEAT_INTERVAL = 5.0s`, `CLIENT_TIMEOUT = 15.0s`, `error_handler.py` | Server vận hành ổn định, tự động dọn dẹp Client rớt mạng sau `15.0s` |
