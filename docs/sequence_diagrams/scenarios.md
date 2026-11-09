# Phân Tích Chi Tiết Các Kịch Bản Tương Tác Giao Thức (Protocol Interaction Scenarios — Step-by-Step Breakdown)

> **Điều hướng tài liệu:**
> - Xem Tổng quan 4 Sơ đồ Tuần tự tại: [**`docs/sequence_diagrams/diagrams.md`**](diagrams.md)
> - Truy cập trực tiếp mã nguồn PlantUML: [**`scenario_1.puml`**](scenario_1.puml) | [**`scenario_2.puml`**](scenario_2.puml) | [**`scenario_3.puml`**](scenario_3.puml) | [**`scenario_4.puml`**](scenario_4.puml)
> - Xem Đặc tả Giao thức Nhị phân 20-byte tại: [**`docs/protocol_specification/specification.md`**](../protocol_specification/specification.md)
> - Xem Sơ đồ Máy Trạng Thái tại: [**`docs/protocol_specification/state_diagrams.md`**](../protocol_specification/state_diagrams.md)
> - Xem Kiến trúc Hệ thống tại: [**`docs/system_architecture.md`**](../system_architecture.md)

Tài liệu này cung cấp diễn giải kỹ thuật chuyên sâu từng bước (Step-by-step Technical Breakdown) cho 4 kịch bản tương tác cốt lõi trong hệ thống **Distributed and Streaming-based Client-Server Collaboration Application**, phân tích rõ các trường Header 20 bytes (`HEADER_FORMAT = "!2sBBIIIHH"`), cờ `PacketFlag`, luồng xử lý Socket/Thread và các cơ chế tự phục hồi khi xảy ra sự cố mạng.

---

## 1. Kịch Bản 1: Bắt Tay TCP, Xác Thực AES-256, Quảng Bá UDP & Đồng Bộ `PEER_LIST`

-  **File PlantUML tương ứng:** [**`docs/sequence_diagrams/scenario_1.puml`**](scenario_1.puml)

### 1.1. Mục Tiêu & Các Thành Phần Tham Gia (Actors & Components)
- **Mục tiêu:** Thiết lập kênh điều khiển tin cậy trên TCP, xác thực danh tính người dùng có mã hóa chống nghe lén (anti-sniffing), đăng ký địa chỉ nhận luồng UDP và cập nhật danh sách trực tuyến cho toàn bộ mạng LAN.
- **Các bên tham gia:**
  - **Client A (`core_client.py`):** Khởi tạo socket TCP kết nối tới `SERVER_HOST:5000`, mở socket UDP Streaming (ví dụ cổng động `54321`) và socket UDP Broadcast (`SO_BROADCAST = 1`) hướng tới cổng `UDP_DISCOVERY_PORT = 5002`.
  - **Server TCP Control Plane (`server/connection_manager.py`):** Lắng nghe tại `TCP_CONTROL_PORT = 5000`, sử dụng `TCPStreamBuffer` (`protocol/packet.py`) trên từng luồng Worker để xử lý dòng byte TCP.
  - **Server AuthTracker (`server/auth_tracker.py`):** Quản lý bảng `Active Peer Registry` được bảo vệ bởi `threading.RLock()` và lắng nghe cổng `UDP_DISCOVERY_PORT = 5002`.
  - **Client B (`core_client.py`):** Một peer đang trực tuyến trong mạng LAN (lắng nghe UDP tại cổng `54322`).

### 1.2. Phân Tích Kỹ Thuật Từng Bước (Step-by-Step Breakdown)
1. **Bước `[1.01]` – `[1.03]` (Bắt tay tầng ứng dụng trên kênh TCP `5000`):**
   - Sau khi hoàn tất bắt tay TCP 3 bước ở tầng hệ điều hành, Client A tạo gói `HANDSHAKE_SYN (0x01)` bằng `Packet.from_json()`:
     - **Header 20B:** `magic = b"NS"` (`0x4E53`), `msg_type = 0x01`, `flags = PacketFlag.EOM (0x01)`, `stream_id = 0`, `seq_num = 1`, `ack_num = 0`, `payload_len = len(raw_json)`, `checksum = calculate_checksum(...)`.
   - Tại Server (`connection_manager.py`), dữ liệu từ `socket.recv(TCP_BUFFER_SIZE = 4096)` được đẩy vào `TCPStreamBuffer.feed(data)`. Phương thức `extract_packets()` đọc trước 2 bytes tại offset `buffer[16:18]` (`struct.unpack("!H", buffer[16:18])[0]`) để xác định chính xác `payload_len`, cắt đúng `20 + payload_len` bytes và gọi `Packet.from_bytes()`.
   - Sau khi xác minh `magic == b"NS"` và đối chiếu 16-bit Internet Checksum khớp tuyệt đối, Server tạo `session_id` tạm thời và gửi trả `HANDSHAKE_ACK (0x02)` với `flags = PacketFlag.EOM | PacketFlag.ACK (0x05)`, `seq_num = 1`, `ack_num = 1`.
2. **Bước `[1.04]` – `[1.07]` (Đăng nhập bảo mật AES-256 với `AUTH_REQ` / `AUTH_RES`):**
   - Client A đóng gói JSON chứa `{"session_id": "sess_9f8a7b6c", "username": "alice", "client_udp_port": 54321}`, mã hóa toàn bộ chuỗi byte UTF-8 bằng thuật toán **AES-256** (`protocol/crypto.py` sử dụng khóa 32 bytes `DEFAULT_AES_KEY`).
   - Gói `AUTH_REQ (0x03)` được gửi qua TCP với `flags = PacketFlag.EOM | PacketFlag.ENC (0x03)`, `stream_id = 0`, `seq_num = 2`.
   - Server kiểm tra bit `PacketFlag.ENC (0x02)`, giải mã payload trước khi parse JSON, kiểm tra tính duy nhất của `username` trong `AuthTracker` và lưu bản ghi `(username="alice", tcp_sock, ip, udp_port=54321, last_seen=time.time())`.
   - Server phản hồi `AUTH_RES (0x04)` (`flags = EOM | ACK = 0x05`, `ack_num = 2`) cung cấp các tham số chuẩn: `HEARTBEAT_INTERVAL = 5.0`, `CLIENT_TIMEOUT = 15.0`, `INITIAL_WINDOW_SIZE = 8`, `MAX_WINDOW_SIZE = 64`.
3. **Bước `[1.08]` – `[1.11]` (Khám phá LAN qua cổng UDP `5002` & Đồng bộ `PEER_LIST`):**
   - Client A phát gói `PEER_DISCOVER (0x10)` (`flags = EOM = 0x01`, `stream_id = 0`) tới địa chỉ quảng bá LAN trên cổng `UDP_DISCOVERY_PORT = 5002`.
   - Server (và các peers trong LAN) nhận tín hiệu khám phá; `AuthTracker` lập tức phát gói `PEER_LIST (0x11)` chứa danh sách toàn bộ các peers đang active (`alice`, `bob`) để mọi Client đồng bộ hóa giao diện thời gian thực.

### 1.3. Xử Lý Trường Hợp Lỗi (Edge Cases & Recovery)
- **Dính gói TCP (`HANDSHAKE_SYN` và `AUTH_REQ` đến trong cùng 1 lần `recv()`):** Nhờ vòng lặp `while len(self.buffer) >= HEADER_SIZE:` trong `TCPStreamBuffer.extract_packets()`, cả hai gói được tách rời chính xác theo offset `16:18` mà không bị mất mát.
- **Trùng tên người dùng (`Username Conflict`):** `AuthTracker` từ chối đăng ký và trả về `AUTH_RES (0x04)` với `"status": "FAIL"` kèm gói `ERROR (0xFF)`, đưa trạng thái Client về `DISCONNECTED` an toàn.

---

## 2. Kịch Bản 2: Nhắn Tin `MSG_BROADCAST` / `MSG_UNICAST` Mã Hóa AES-256 & Duy Trì Kết Nối `HEARTBEAT`

-  **File PlantUML tương ứng:** [**`docs/sequence_diagrams/scenario_2.puml`**](scenario_2.puml)


### 2.1. Mục Tiêu & Các Thành Phần Tham Gia
- **Mục tiêu:** Đảm bảo truyền thông điệp thời gian thực (Broadcast toàn nhóm và Unicast riêng tư) được mã hóa đầu-cuối/tầng vận chuyển bằng AES-256 trên cổng UDP `5001`, vận hành song song với cơ chế giám sát sự sống (`HEARTBEAT`) và tự động dọn dẹp các Client bị rớt mạng đột ngột.
- **Các bên tham gia:**
  - **Alice, Bob, Charlie (`client/messaging_service.py` & `core_client.py`):** Chạy song song luồng gửi `HEARTBEAT` định kỳ mỗi `5.0s` và luồng gửi/nhận tin nhắn trên các `stream_id` độc lập.
  - **Server `StreamRouter` & `AuthTracker` (`server/stream_router.py`, `server/auth_tracker.py`):** Lắng nghe trên `UDP_STREAM_PORT = 5001`, định tuyến gói tin và chạy luồng ngầm `Reaper Thread` kiểm tra ngưỡng `CLIENT_TIMEOUT = 15.0s`.

### 2.2. Phân Tích Kỹ Thuật Từng Bước (Step-by-Step Breakdown)
1. **Bước `[2.01]` – `[2.03]` (Luồng nền `HEARTBEAT = 0x12` định kỳ mỗi `5.0` giây):**
   - Cứ mỗi `HEARTBEAT_INTERVAL = 5.0` giây, luồng daemon trên từng Client đóng gói bản tin `HEARTBEAT (0x12)` với `flags = PacketFlag.EOM (0x01)`, `stream_id = 0` và gửi qua UDP tới cổng `5001` của Server.
   - Khi nhận được gói, `AuthTracker` cập nhật `peer.last_seen = time.monotonic()` trong vùng khóa `RLock`.
2. **Bước `[2.04]` – `[2.09]` (Nhắn tin toàn cục `MSG_BROADCAST = 0x20`):**
   - Alice gõ lệnh `/broadcast Xin chào cả nhóm!`. `messaging_service.py` cấp phát `stream_id = 10`, `seq_num = 1`, mã hóa payload JSON bằng AES-256 và bật cờ `flags = PacketFlag.EOM | PacketFlag.ENC (0x03)`.
   - `StreamRouter` tại Server kiểm tra 16-bit Checksum, gửi trả ngay `PACKET_ACK (0x40)` (`flags = PacketFlag.ACK = 0x04`, `stream_id = 10`, `ack_num = 1`, `payload_len = 0`) cho Alice, sau đó tra cứu danh sách active peers và chuyển tiếp gói tin tới cả Bob (`:54322`) và Charlie (`:54323`).
3. **Bước `[2.10]` – `[2.13]` (Nhắn tin riêng tư `MSG_UNICAST = 0x21`):**
   - Alice gửi tin nhắn riêng cho Bob trên `stream_id = 11`, `seq_num = 1` với `msg_type = MessageType.MSG_UNICAST (0x21)` và `flags = EOM | ENC (0x03)`.
   - `StreamRouter` chỉ định tuyến gói tin tới đúng địa chỉ UDP của Bob (`:54322`). Bob kiểm tra cờ `ENC (0x02)`, giải mã AES-256, đẩy nội dung lên UI và phản hồi `PACKET_ACK (0x40)` (`stream_id = 11`, `ack_num = 1`).
4. **Bước `[2.14]` – `[2.16]` (Phát hiện rớt mạng đột ngột & Thu hồi phiên sau `15.0` giây):**
   - Charlie bị mất kết nối mạng đột ngột (hoặc bị `kill -9`) nên không thể gửi gói `DISCONNECT (0x05)` và ngừng phát `HEARTBEAT (0x12)`.
   - Sau 3 chu kỳ Heartbeat liên tiếp (`> CLIENT_TIMEOUT = 15.0` giây), luồng Reaper trong `auth_tracker.py` phát hiện `(now - charlie.last_seen) > 15.0`.
   - Server cô lập lỗi qua `error_handler.py`, đóng socket của Charlie, xóa Charlie khỏi bảng `Active Peer Registry` và phát bản tin `PEER_LIST (0x11)` mới cho Alice và Bob.

### 2.3. Xử Lý Trường Hợp Lỗi (Edge Cases & Recovery)
- **Mất gói tin nhắn hoặc mất gói `PACKET_ACK` trên UDP:** Nếu sau `RETRANSMIT_TIMEOUT = 0.5s` mà người gửi chưa nhận được `PACKET_ACK (0x40)` cho `(stream_id, seq_num)`, `ReliableUDP` tự động phát lại gói tin nhắn với cờ `PacketFlag.RET (0x08)` được bật thêm (`flags = EOM | ENC | RET = 0x0B`). Phía nhận sử dụng bộ nhớ đệm `(stream_id, seq_num)` đã xử lý để chống hiển thị trùng lặp (Idempotent Deduplication) nếu gói gốc thực chất đã đến nhưng chỉ bị rớt gói ACK.

---

## 3. Kịch Bản 3: Truyền File Tin Cậy Qua UDP, Khôi Phục Rớt Gói `seq_num = 2` & Đối Chiếu `SHA-256`

-  **File PlantUML tương ứng:** [**`docs/sequence_diagrams/scenario_3.puml`**](scenario_3.puml)

### 3.1. Mục Tiêu & Các Thành Phần Tham Gia
- **Mục tiêu:** Truyền tải tập tin nhị phân qua giao thức UDP không kết nối mà vẫn đảm bảo: (1) Không bị phân mảnh IP (MTU-safe), (2) Khôi phục chính xác gói bị rớt bằng Selective Retransmission, và (3) Không bị hỏng dù chỉ 1 bit dữ liệu (nhờ kiểm tra kép 16-bit Checksum + SHA-256).
- **Các bên tham gia:**
  - **Sender (`client/file_streamer.py` + `protocol/reliable_udp.py` + `protocol/congestion_control.py`):** Cắt file theo ngưỡng `MAX_UDP_PAYLOAD = 1400` bytes, quản lý cửa sổ trượt `cwnd` (`8 -> 64`) trên `stream_id = 101`.
  - **Receiver (`client/file_streamer.py` + `protocol/reliable_udp.py`):** Kiểm tra Checksum từng gói, lưu đệm các mảnh đến sai thứ tự (Out-of-Order Buffer), gửi `PACKET_ACK (0x40)` chọn lọc và đối chiếu mã băm SHA-256 khi kết thúc.

### 3.2. Phân Tích Kỹ Thuật Từng Bước (Step-by-Step Breakdown)
1. **Bước `[3.01]` – `[3.02]` (Pha Khởi tạo `FILE_INIT = 0x30` & `FILE_ACCEPT = 0x31`):**
   - Với file `report.pdf` dài `4000` bytes, `file_streamer.py` chia thành `3` mảnh (`1400B`, `1400B`, `1200B`) để mỗi gói UDP có tổng kích thước `<= 1420` bytes (`20B Header + 1400B Payload < 1500B Ethernet MTU`), đồng thời tính mã băm SHA-256 toàn cục `"a94f..."`.
   - Sender gửi `FILE_INIT (0x30)` trên `stream_id = 101`, `seq_num = 0`, `flags = EOM | ENC (0x03)`.
   - Receiver kiểm tra điều kiện nhận và phản hồi `FILE_ACCEPT (0x31)` với `flags = EOM | ACK (0x05)`, `stream_id = 101`, `ack_num = 0`.
2. **Bước `[3.03]` – `[3.05]` (Pha Bơm dữ liệu trong Cửa sổ trượt & Sự cố mất gói `seq_num = 2`):**
   - Với `cwnd = INITIAL_WINDOW_SIZE = 8`, Sender được phép gửi liên tiếp cả 3 mảnh nhị phân mà chưa cần đợi ACK:
     - Gói `#1`: `msg_type = FILE_CHUNK (0x32)`, `flags = BIN | ENC (0x12)`, `stream_id = 101`, `seq_num = 1`, `payload_len = 1400`.
     - Gói `#2`: `msg_type = FILE_CHUNK (0x32)`, `flags = BIN | ENC (0x12)`, `stream_id = 101`, `seq_num = 2`, `payload_len = 1400` $\rightarrow$ **Bị rớt trên đường truyền UDP**.
     - Gói `#3` (mảnh cuối): `msg_type = FILE_CHUNK (0x32)`, bật thêm cờ `PacketFlag.EOM (0x01)` $\rightarrow$ `flags = BIN | ENC | EOM (0x13)`, `stream_id = 101`, `seq_num = 3`, `payload_len = 1200`.
3. **Bước `[3.06]` – `[3.07]` (Pha Xác nhận chọn lọc `Selective ACK` & Lưu đệm Out-of-Order):**
   - Receiver nhận gói `seq_num = 1` đúng thứ tự $\rightarrow$ gửi `PACKET_ACK (0x40)` với `ack_num = 1`.
   - Receiver nhận tiếp gói `seq_num = 3` (trong khi chưa có `seq_num = 2`). Thay vì hủy gói `#3` như Go-Back-N truyền thống, `ReliableUDP` lưu gói `#3` vào `out_of_order_buffer[101][3]` và gửi ngay `PACKET_ACK (0x40)` với `ack_num = 3`.
4. **Bước `[3.08]` – `[3.09]` (Pha Truyền lại chọn lọc sau `RETRANSMIT_TIMEOUT = 0.5s` với cờ `RET = 0x08`):**
   - Tại Sender, gói `seq_num = 1` và `seq_num = 3` đã được xóa khỏi `unacked_packets`. Đúng `0.5` giây sau khi gửi, bộ định thời phát hiện `seq_num = 2` bị quá hạn.
   - Mô-đun `CongestionControl` điều chỉnh giảm cửa sổ `cwnd`, và `ReliableUDP` **chỉ đóng gói và phát lại duy nhất gói `seq_num = 2`** với cờ `PacketFlag.RET (0x08)` được bật thêm (`flags = BIN | ENC | RET = 0x1A`).
   - Receiver nhận gói `seq_num = 2`, gửi trả `PACKET_ACK (ack_num = 2)`, giải mã AES-256 và ghép liền mạch 3 mảnh (`seq_num = 1, 2, 3`) thành `4000` bytes hoàn chỉnh.
5. **Bước `[3.10]` – `[3.11]` (Pha Kết thúc `FILE_END = 0x33` & Kiểm tra toàn vẹn kép `SHA-256`):**
   - Sender gửi `FILE_END (0x33)` (`stream_id = 101`, `seq_num = 4`, `flags = EOM | ENC = 0x03`).
   - Receiver tính lại mã băm SHA-256 trên toàn bộ `4000` bytes vừa ráp. Khi xác nhận trùng khớp 100% với `"a94f..."`, Receiver lưu file chính thức xuống đĩa và gửi `PACKET_ACK (ack_num = 4)` hoàn tất phiên truyền file.

### 3.3. Xử Lý Trường Hợp Lỗi (Edge Cases & Recovery)
- **Lỗi bit làm hỏng nội dung `FILE_CHUNK` trên đường truyền:** `Packet.from_bytes()` phát hiện `received_checksum != expected_checksum`, lập tức ném `ValueError` và hủy gói hỏng đó. Do Receiver không gửi `PACKET_ACK` cho gói bị hỏng, Sender sẽ tự động truyền lại gói sạch sau `0.5s`.
- **Đứt cáp mạng trong lúc đang truyền file:** Khi một gói `FILE_CHUNK` phải truyền lại vượt quá `MAX_RETRIES = 5` lần liên tiếp (`5 * 0.5s = 2.5s` không có ACK), `ReliableUDP` hủy luồng `stream_id = 101`, giải phóng bộ nhớ đệm và thông báo lỗi lên UI mà không làm treo ứng dụng.

---

## 4. Kịch Bản 4: Chống Head-of-Line (HoL) Blocking Bằng Ghép Kênh `stream_id` Độc Lập

-  **File PlantUML tương ứng:** [**`docs/sequence_diagrams/scenario_4.puml`**](scenario_4.puml)


### 4.1. Mục Tiêu & Các Thành Phần Tham Gia
- **Mục tiêu:** Chứng minh ưu thế vượt trội của kiến trúc **UDP Stream Multiplexing** so với TCP đơn luồng: khi một luồng truyền file dung lượng lớn bị rớt gói và phải chờ truyền lại, các luồng tin nhắn thời gian thực chạy song song trên cùng cổng UDP vẫn được xử lý và hiển thị lên giao diện người dùng ngay tức khắc (**Zero HoL Blocking**).
- **Các bên tham gia:**
  - **Sender (`Alice`):** Đang truyền file trên `stream_id = 101` thì đồng thời gửi một tin nhắn khẩn cấp `MSG_UNICAST (0x21)` trên `stream_id = 102`.
  - **Receiver Demultiplexer (`protocol/stream_multiplexer.py`):** Đọc từng datagram UDP trên cổng `5001` / `:54322`, kiểm tra trường `stream_id` (4 bytes `uint32` tại offset `4..7` của Header 20 bytes) và phân phối vào các hàng đợi độc lập `Stream Buffer #101` và `Stream Buffer #102`.

### 4.2. Phân Tích Kỹ Thuật Từng Bước (Step-by-Step Breakdown)
1. **Bước `[4.01]` – `[4.06]` (Luồng truyền file `stream_id = 101` bị chặn cục bộ do mất gói `seq_num = 2`):**
   - Alice gửi 3 mảnh `FILE_CHUNK (0x32)` thuộc `stream_id = 101` (`seq_num = 1, 2, 3`).
   - Mảnh `seq_num = 1` đến đích thành công và được xác nhận. Mảnh `seq_num = 2` bị mất trên mạng. Mảnh `seq_num = 3` đến đích sớm và được giữ lại trong `Stream Buffer #101`.
   - Tại thời điểm này, riêng hàng đợi `Stream Buffer #101` bị tạm dừng tiến trình ghép file để chờ gói `seq_num = 2` được phát lại sau `RETRANSMIT_TIMEOUT = 0.5s`.
2. **Bước `[4.07]` – `[4.10]` (Luồng tin nhắn `stream_id = 102` vượt qua điểm nghẽn và hiển thị tức thì):**
   - Ngay trong khoảng thời gian `0.5s` mà luồng `101` đang bị kẹt, Alice gửi gói `MSG_UNICAST (0x21)` trên **`stream_id = 102`**, `seq_num = 1`, `flags = PacketFlag.EOM | PacketFlag.ENC (0x03)`.
   - Khi gói tin đến socket UDP của Bob, `StreamMultiplexer` giải nén Header 20 bytes, đọc trường `stream_id = 102` và chuyển gói tin sang `Stream Buffer #102`.
   - Tại `Stream Buffer #102`, gói tin có `seq_num = 1` (đầu luồng mới) và có cờ `EOM (0x01)` (kết thúc thông điệp) nên hoàn toàn đầy đủ. Hệ thống lập tức giải mã AES-256 và **đẩy thẳng tin nhắn lên tầng UI (`cli.py` / `local_http_server.py`) với thời gian chờ bằng 0 ms**, hoàn toàn không bị ảnh hưởng bởi sự cố mất gói ở `stream_id = 101`.
3. **Bước `[4.11]` – `[4.14]` (Khôi phục độc lập trên luồng `stream_id = 101`):**
   - Khi hết `0.5s` timeout, Alice phát lại gói `FILE_CHUNK` (`stream_id = 101`, `seq_num = 2`, `flags = BIN | ENC | RET = 0x1A`).
   - `Stream Buffer #101` nhận được mảnh còn thiếu, ghép nối với mảnh `seq_num = 3` đang chờ sẵn và cập nhật thanh tiến độ tải file lên UI một cách mượt mà.
