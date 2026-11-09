# Distributed and Streaming-based Client-Server Collaboration Application (BTL1)

Ứng dụng cộng tác phân tán mô hình **Client-Server** hoạt động trên mạng **LAN / VPN**, được xây dựng hoàn toàn bằng thư viện **`socket` chuẩn của Python (Raw Sockets Only)** — tuyệt đối không sử dụng bất kỳ HTTP framework (Flask, Django, FastAPI) hay thư viện WebSocket nào.

Hệ thống thiết kế một **Giao thức Tầng Ứng dụng Nhị phân Tùy biến (Custom Binary Application Layer Protocol)** với Header cố định **20 bytes** (`!2sBBIIIHH`), kết hợp hài hòa giữa **TCP Control Plane (`Port 5000`)** và **UDP Streaming/Discovery Plane (`Port 5001`, `Port 5002`)** để đáp ứng 5 tính năng cốt lõi:
1. **User Authentication & LAN Discovery:** Bắt tay TCP, đăng nhập xác thực mã hóa, quảng bá hiện diện qua UDP Broadcast (`5002`) và đồng bộ danh sách người dùng trực tuyến (`PEER_LIST`) theo thời gian thực.
2. **Multiplexed Streaming-based Messaging (Anti-HoL Blocking):** Nhắn tin toàn cục (`MSG_BROADCAST`) và nhắn tin riêng tư (`MSG_UNICAST`) theo kiến trúc hướng thông điệp (tương tự QUIC / Steam GameNetworkingSockets), ghép kênh qua các `stream_id` độc lập để triệt tiêu hoàn toàn hiện tượng **Head-of-Line (HoL) Blocking**.
3. **Reliable File Transfer over UDP:** Truyền tải tập tin đa định dạng/kích thước qua UDP với cơ chế cắt mảnh an toàn MTU (`MAX_UDP_PAYLOAD = 1400` bytes), cửa sổ trượt thích nghi (`Sliding Window 8 -> 64`), xác nhận chọn lọc (`Selective ACK`), truyền lại chọn lọc (`Selective Retransmission` sau `0.5s` với cờ `RET = 0x08`) và kiểm tra toàn vẹn kép (**16-bit Internet Checksum** mỗi gói + **SHA-256** toàn file).
4. **Connection Resilience & Congestion Control:** Điều khiển tắc nghẽn mô phỏng **CUBIC / BBR**, duy trì kết nối bằng `HEARTBEAT` định kỳ mỗi `5.0s`, tự động phát hiện và thu hồi phiên đứt kết nối sau `15.0s` (`CLIENT_TIMEOUT`) mà không làm gián đoạn Server.
5. **Secure Data Transmission & Clean UI Separation:** Mã hóa payload bằng **AES-256** (`PacketFlag.ENC = 0x02`) chống nghe lén gói tin (packet-sniffing). Tách biệt hoàn toàn tầng Mạng và tầng Giao diện, hỗ trợ cả **CLI** và **Web UI (HTML/CSS/Vanilla JS)** phục vụ qua một **Raw-Socket Local HTTP Server** tại `127.0.0.1:8080`.

---

## 1. Kiến Trúc Tóm Tắt & Cấu Trúc Thư Mục Dự Án

### 1.1. Sơ Đồ Luồng Kết Nối Tóm Tắt

```text
+-----------------------------------------------------------------------------------+
|                              CLIENT NODE (client/)                                |
|  [UI Layer]     cli.py (Terminal UI)  |  local_http_server.py (:8080) <-> web/    |
|                        \                             /                            |
|  [Services]     core_client.py + messaging_service.py + file_streamer.py          |
|                                       |                                           |
|  [Protocol]     packet.py (20B) | stream_multiplexer.py | reliable_udp.py         |
|                 congestion_control.py (cwnd 8..64)      | crypto.py (AES-256)     |
+-------------------+-----------------------------------+-----------------------+---+
                    |                                   |                       |
       TCP Control Plane (:5000)          UDP Streaming Plane (:5001)     UDP Discovery (:5002)
       - HANDSHAKE_SYN/ACK (0x01/0x02)    - MSG_BROADCAST/UNICAST         - PEER_DISCOVER (0x10)
       - AUTH_REQ/RES      (0x03/0x04)    - FILE_INIT/ACCEPT/CHUNK/END    - PEER_LIST     (0x11)
       - DISCONNECT        (0x05)         - HEARTBEAT (5.0s), PACKET_ACK
                    |                                   |                       |
+-------------------v-----------------------------------v-----------------------v---+
|                          SERVER / TRACKER NODE (server/)                          |
|  connection_manager.py (Multi-threaded TCP :5000, TCPStreamBuffer framing)        |
|  auth_tracker.py       (Active Peer Registry, 5.0s Heartbeat, 15.0s Timeout)      |
|  stream_router.py      (High-speed UDP :5001 Broadcast/Unicast & File Routing)    |
|  error_handler.py      (Fault Isolation: BrokenPipe, ConnectionReset, Checksum)   |
+-----------------------------------------------------------------------------------+
```

### 1.2. Cây Thư Mục Dự Án (`Project Tree`)

```text
btl1_streaming_collaboration/
├── config.py                          # Cấu hình IP, cổng TCP/UDP, kích thước chunk, ngưỡng cửa sổ trượt, khóa AES
├── protocol/                          # Tầng Giao thức Ứng dụng & Điều khiển Luồng (Step 1, 6, 8)
│   ├── __init__.py
│   ├── packet.py                      # Định nghĩa Packet Structure (Header 20B, Payload, Flags) & Serialization
│   ├── stream_multiplexer.py          # Quản lý các luồng (streams) độc lập trên UDP để triệt tiêu HoL blocking
│   ├── reliable_udp.py                # Sequencing, Sliding Window, Selective ACK và Retransmission
│   ├── congestion_control.py          # Thuật toán điều khiển tắc nghẽn (mô phỏng BBR / CUBIC)
│   └── crypto.py                      # Mã hóa / Giải mã Payload bằng AES-256 chống nghe lén (Step 8)
├── server/                            # Phía Server / Tracker (Step 2, 3, 4, 5, 7)
│   ├── __init__.py
│   ├── main.py                        # Điểm khởi chạy Server
│   ├── connection_manager.py          # Bắt tay TCP (Step 2), quản lý đa luồng / Async I/O cho 10-20+ clients (Step 4)
│   ├── auth_tracker.py                # Xác thực đăng nhập, quản lý trạng thái online, IP, Port và UDP Heartbeat (Step 3)
│   ├── stream_router.py               # Định tuyến tin nhắn thời gian thực (Broadcast & Unicast) và luồng file (Step 5)
│   └── error_handler.py               # Xử lý ngoại lệ mạng: socket timeout, broken pipe, client rớt mạng đột ngột (Step 7)
├── client/                            # Phía Client (Step 2, 5, 6, 7, 9)
│   ├── __init__.py
│   ├── main.py                        # Điểm khởi chạy Client (kết nối mạng + bật giao diện)
│   ├── core_client.py                 # Quản lý TCP socket (handshake/control) & UDP socket (streaming/discovery/heartbeat)
│   ├── messaging_service.py           # Xử lý gửi/nhận tin nhắn Broadcast và Private bất đồng bộ (async stream)
│   ├── file_streamer.py               # Cắt file (chunking), đóng gói, truyền qua UDP tin cậy và ráp lại (Step 6)
│   └── ui/                            # Tầng Giao diện tách biệt hoàn toàn khỏi logic mạng (Step 9)
│       ├── cli.py                     # Giao diện dòng lệnh (CLI) hiển thị trạng thái mạng trực quan
│       ├── local_http_server.py       # Raw-socket HTTP Server nhỏ tại local để nối dữ liệu từ Python lên trình duyệt
│       └── web/                       # Giao diện HTTP + Client-side JavaScript thuần (không dùng Flask/Django/WebSocket)
│           ├── index.html
│           ├── style.css
│           └── app.js
├── docs/                              # Tài liệu báo cáo kỹ thuật nộp kèm (Submission Guidelines)
│   ├── system_architecture.md         # Kiến trúc hệ thống & Sơ đồ thành phần
│   ├── challenges_and_solutions.md    # Báo cáo phân tích thách thức mạng (HoL blocking, Fragmentation, Deadlock) & Giải pháp
│   ├── protocol_specification/        # Đặc tả giao thức nhị phân 20-byte & Máy trạng thái (PlantUML)
│   │   ├── specification.md           # Chi tiết Header 20B, Flags, Message Types, Payload Schemas, Framing & Flow Control
│   │   ├── state_diagram_1.puml       # Mã PlantUML: State Machine Vòng đời phiên Client-Server
│   │   ├── state_diagram_2.puml       # Mã PlantUML: State Machine Vòng đời truyền file UDP
│   │   └── state_diagrams.md          # Phân tích chi tiết trạng thái + Nhúng/Liên kết tới 2 file .puml
│   └── sequence_diagrams/             # Sơ đồ tuần tự & Kịch bản tương tác (PlantUML)
│       ├── scenario_1.puml            # Mã PlantUML: Handshake, Auth AES-256 & LAN Discovery
│       ├── scenario_2.puml            # Mã PlantUML: Messaging AES-256, Heartbeat (5.0s) & Timeout Eviction (15.0s)
│       ├── scenario_3.puml            # Mã PlantUML: Truyền file tin cậy UDP, Selective ACK & Retransmit (RET=0x08)
│       ├── scenario_4.puml            # Mã PlantUML: Chống Head-of-Line (HoL) Blocking (stream_id 101 vs 102)
│       ├── diagrams.md                # Nhúng trực quan & Tóm tắt 4 file .puml (Clean Markdown)
│       └── scenarios.md               # Diễn giải kỹ thuật step-by-step cho 4 kịch bản tương tác
├── tests/                             # Kiểm thử & Mô phỏng mạng nội bộ (Step 10)
│   ├── test_packet_serialization.py
│   ├── test_udp_reliability.py
│   └── simulate_lan_clients.py
├── requirements.txt
└── README.md
```

---

## 2. Bảng Tham Số Cấu Hình Chuẩn (`config.py` & `protocol/packet.py`)

| Hằng số Cấu hình | Giá trị Mặc định | Ý nghĩa Kỹ thuật |
| :--- | :---: | :--- |
| `SERVER_HOST` | `"127.0.0.1"` | Địa chỉ IP của Server / Tracker (có thể đổi thành IP LAN như `192.168.1.x`). |
| `TCP_CONTROL_PORT` | `5000` | Cổng TCP phục vụ Handshake (`0x01`/`0x02`), Auth (`0x03`/`0x04`) và quản lý phiên. |
| `UDP_STREAM_PORT` | `5001` | Cổng UDP phục vụ Streaming tin nhắn (`0x20`/`0x21`), File (`0x30`..`0x33`), `HEARTBEAT` (`0x12`) và `PACKET_ACK` (`0x40`). |
| `UDP_DISCOVERY_PORT` | `5002` | Cổng UDP Broadcast để quảng bá và dò tìm peers trong mạng LAN (`PEER_DISCOVER = 0x10`). |
| `HEADER_FORMAT` | `"!2sBBIIIHH"` | Định dạng Header nhị phân Big-Endian cố định `HEADER_SIZE = 20` bytes (`MAGIC_BYTES = b"NS"`). |
| `MAX_UDP_PAYLOAD` | `1400` bytes | Kích thước tối đa của 1 chunk dữ liệu qua UDP (tổng gói `<= 1420` bytes `< 1500` bytes MTU, tránh IP Fragmentation). |
| `TCP_BUFFER_SIZE` | `4096` bytes | Kích thước bộ đệm đọc socket TCP mỗi lần gọi `recv()`. |
| `INITIAL_WINDOW_SIZE` | `8` gói | Kích thước cửa sổ trượt khởi điểm (`cwnd = 8`). |
| `MAX_WINDOW_SIZE` | `64` gói | Ngưỡng trần cửa sổ trượt khi mở rộng bằng thuật toán CUBIC / BBR. |
| `RETRANSMIT_TIMEOUT` | `0.5` giây | Thời gian chờ `PACKET_ACK` trước khi truyền lại có chọn lọc gói bị mất với cờ `PacketFlag.RET (0x08)`. |
| `MAX_RETRIES` | `5` lần | Số lần gửi lại tối đa cho một gói tin trước khi báo lỗi đứt kết nối. |
| `HEARTBEAT_INTERVAL` | `5.0` giây | Chu kỳ Client gửi gói `HEARTBEAT (0x12)` để duy trì trạng thái trực tuyến. |
| `CLIENT_TIMEOUT` | `15.0` giây | Thời gian tối đa không nhận được tín hiệu trước khi `AuthTracker` xóa Client khỏi danh sách active. |
| `UI_HTTP_HOST` / `PORT` | `"127.0.0.1"` : `8080` | Địa chỉ và cổng của Raw-Socket Local HTTP Server phục vụ giao diện Web UI cho Client. |
| `DEFAULT_AES_KEY` | `32 bytes` (`AES-256`) | Khóa mã hóa đối xứng AES-256 mặc định bảo vệ payload (`PacketFlag.ENC = 0x02`). |

---

## 3. Yêu Cầu Môi Trường & Hướng Dẫn Cài Đặt

### 3.1. Yêu Cầu Hệ Thống
- **Ngôn ngữ:** Python **3.10+** (khuyến nghị Python 3.11 hoặc 3.12 để hỗ trợ đầy đủ type hints `list[Packet]` và `IntEnum`/`IntFlag`).
- **Hệ điều hành:** macOS, Linux hoặc Windows (hỗ trợ đầy đủ mạng loopback `127.0.0.1` và mạng LAN/VPN).
- **Thư viện mạng:** Chỉ sử dụng thư viện chuẩn của Python (`socket`, `struct`, `threading`, `queue`, `hashlib`, `json`, `time`, `select`).

### 3.2. Cài Đặt Môi Trường (`requirements.txt`)

```bash
# 1. Di chuyển vào thư mục gốc của dự án
cd /path/to/BTL1-MMT

# 2. (Tùy chọn) Tạo và kích hoạt môi trường ảo Python
python3 -m venv .venv
source .venv/bin/activate   # Trên Windows: .venv\Scripts\activate

# 3. Cài đặt các gói phụ trợ trong requirements.txt (ví dụ: pycryptodome/cryptography cho AES-256 và pytest cho kiểm thử)
pip install -r requirements.txt
```

---

## 4. Hướng Dẫn Khởi Chạy Hệ Thống (Step-by-Step Execution Guide)

### Bước 1: Khởi chạy Server / Tracker (`server/main.py`)
Mở một cửa sổ Terminal đầu tiên để khởi chạy Server lắng nghe đồng thời trên cổng TCP `5000`, UDP Streaming `5001` và UDP Discovery `5002`:

```bash
python3 -m server.main --host 0.0.0.0 --tcp-port 5000 --udp-port 5001 --discovery-port 5002
```
*(Nếu chạy cục bộ với cấu hình mặc định trong `config.py`, chỉ cần chạy: `python3 -m server.main`)*

---

### Bước 2: Khởi chạy Client ở Chế độ Giao diện Dòng lệnh — CLI Mode (`client/main.py`)
Mở các cửa sổ Terminal mới cho từng người dùng (ví dụ `alice`, `bob`) để kết nối vào Server bằng giao diện CLI:

```bash
# Khởi chạy Client 1 (Alice) ở chế độ CLI
python3 -m client.main --username alice --ui cli

# Khởi chạy Client 2 (Bob) ở chế độ CLI trên một Terminal khác
python3 -m client.main --username bob --ui cli
```

**Các lệnh tương tác trực tiếp trong giao diện CLI (`client/ui/cli.py`):**
- `/peers` : Hiển thị danh sách các Active Peers đang online trong mạng LAN cùng IP/UDP Port.
- `/broadcast <nội_dung>` : Gửi tin nhắn toàn cục (`MSG_BROADCAST = 0x20`, mã hóa AES-256) tới tất cả người dùng.
- `/msg <username> <nội_dung>` : Gửi tin nhắn riêng tư (`MSG_UNICAST = 0x21`, mã hóa AES-256) trên một `stream_id` độc lập.
- `/sendfile <username> <đường_dẫn_file>` : Cắt nhỏ và truyền file tin cậy qua UDP (`FILE_INIT` $\rightarrow$ `FILE_ACCEPT` $\rightarrow$ `FILE_CHUNK` $\rightarrow$ `FILE_END`).
- `/status` : Xem thống kê mạng thời gian thực (cửa sổ trượt `cwnd`, số gói đang bay, RTT, số lần truyền lại `RET`).
- `/quit` : Gửi gói `DISCONNECT (0x05)` và đóng kết nối an toàn.

---

### Bước 3: Khởi chạy Client ở Chế độ Giao diện Web Thuần — Web UI Mode (`client/main.py`)
Hệ thống cung cấp một **Raw-Socket HTTP Server cục bộ (`client/ui/local_http_server.py`)** phục vụ trực tiếp HTML/CSS/Vanilla JS mà không dùng bất kỳ web framework nào:

```bash
# Khởi chạy Client Alice với Web UI tại cổng mặc định 8080 (UI_HTTP_PORT = 8080)
python3 -m client.main --username alice --ui web --http-port 8080

# Nếu mở thêm Client Bob với Web UI trên cùng một máy, chỉ định cổng HTTP khác (ví dụ 8081):
python3 -m client.main --username bob --ui web --http-port 8081
```
Sau khi chạy lệnh, mở trình duyệt Web và truy cập:
- Giao diện của Alice: `http://127.0.0.1:8080`
- Giao diện của Bob: `http://127.0.0.1:8081`

---

## 5. Hướng Dẫn Chạy Bộ Kiểm Thử & Mô Phỏng Mạng LAN (`tests/`)

Dự án đi kèm bộ kiểm thử tự động trong thư mục `tests/` để xác minh tính đúng đắn của giao thức nhị phân 20-byte, độ tin cậy UDP khi có rớt gói và khả năng chịu tải 10–20+ clients đồng thời:

### 5.1. Kiểm thử Đóng gói Nhị phân, Checksum 16-bit & `TCPStreamBuffer`
Kiểm tra quá trình serialize/deserialize Header 20 bytes (`!2sBBIIIHH`), phát hiện lỗi sửa đổi bit bằng Internet Checksum và khả năng chống dính gói/phân mảnh gói của `TCPStreamBuffer`:
```bash
python3 -m unittest tests/test_packet_serialization.py -v
```

### 5.2. Kiểm thử Độ tin cậy UDP, Sliding Window, Selective Retransmission & Chống HoL Blocking
Mô phỏng môi trường mạng UDP bị rớt gói ngẫu nhiên (10%–20% packet loss) và đảo thứ tự gói tin để kiểm tra cơ chế truyền lại sau `RETRANSMIT_TIMEOUT = 0.5s` (cờ `RET = 0x08`), điều khiển tắc nghẽn (`cwnd` từ `8` đến `64`) và khả năng ghép kênh `stream_id` không gây nghẽn đầu hàng đợi:
```bash
python3 -m unittest tests/test_udp_reliability.py -v
```

### 5.3. Mô phỏng Đa Client Hoạt động Đồng thời trên Mạng LAN (10–20+ Concurrent Clients)
Kịch bản tự động khởi tạo Server cùng 10–20 Clients ảo chạy song song: thực hiện bắt tay TCP, đăng nhập, phát `HEARTBEAT`, gửi hàng loạt tin nhắn `MSG_BROADCAST`/`MSG_UNICAST` đồng thời với truyền file nhị phân và kiểm thử tình huống một số Client ngắt kết nối đột ngột:
```bash
python3 -m tests.simulate_lan_clients --clients 15 --loss-rate 0.05
```

---

## 6. Danh Mục Tài Liệu Kỹ Thuật Chi Tiết (`docs/`)

Toàn bộ thiết kế kiến trúc, đặc tả giao thức mức bit, sơ đồ máy trạng thái (**PlantUML `.puml`**), sơ đồ tuần tự (**PlantUML `.puml`**) và báo cáo phân tích kỹ thuật được tổ chức theo chuẩn *Clean Documentation* trong thư mục `docs/`:

1. [**Kiến trúc Hệ thống (`docs/system_architecture.md`)**](docs/system_architecture.md): Sơ đồ kiến trúc tổng thể 3 tầng, phân tách TCP Control Plane (`5000`) và UDP Streaming/Discovery Plane (`5001`, `5002`), chi tiết trách nhiệm từng module và mô hình xử lý đồng thời.
2. **Đặc tả Giao thức Nhị phân & Máy Trạng Thái (`docs/protocol_specification/`):**
   - [**Đặc tả Chi tiết Giao thức (`docs/protocol_specification/specification.md`)**](docs/protocol_specification/specification.md): Bit-level Header Diagram 20 bytes (`!2sBBIIIHH`), ý nghĩa từng cờ `PacketFlag`, cơ chế kiểm tra toàn vẹn kép (16-bit Checksum + SHA-256), bảng đặc tả 15 mã `MessageType` kèm JSON/Binary schema, `TCPStreamBuffer`, `StreamMultiplexer` và `ReliableUDP` + `CongestionControl`.
   - [**Tài liệu Phân tích Máy Trạng Thái (`docs/protocol_specification/state_diagrams.md`)**](docs/protocol_specification/state_diagrams.md): Nhúng trực quan và giải thích chi tiết các trạng thái, sự kiện kích hoạt và cơ chế thu hồi tài nguyên, kèm liên kết tới 2 file mã nguồn PlantUML:
     - 📄 [**`state_diagram_1.puml`**](docs/protocol_specification/state_diagram_1.puml): State Machine vòng đời phiên kết nối Client – Server.
     - 📄 [**`state_diagram_2.puml`**](docs/protocol_specification/state_diagram_2.puml): State Machine vòng đời truyền file tin cậy qua UDP.
3. **Sơ đồ Tuần tự & Kịch bản Tương tác (`docs/sequence_diagrams/`):**
   - [**Danh mục Sơ đồ Tuần tự (`docs/sequence_diagrams/diagrams.md`)**](docs/sequence_diagrams/diagrams.md): Tóm tắt trực quan và nhúng hình ảnh 4 sơ đồ tuần tự từ các file PlantUML độc lập:
     - 📄 [**`scenario_1.puml`**](docs/sequence_diagrams/scenario_1.puml): Bắt tay TCP (`HANDSHAKE_SYN`/`ACK`), Xác thực AES-256 (`AUTH_REQ`/`RES`) & Quảng bá LAN (`PEER_DISCOVER`).
     - 📄 [**`scenario_2.puml`**](docs/sequence_diagrams/scenario_2.puml): Nhắn tin `MSG_BROADCAST`/`MSG_UNICAST` mã hóa AES-256, `HEARTBEAT` (`5.0s`) & Timeout Eviction (`15.0s`).
     - 📄 [**`scenario_3.puml`**](docs/sequence_diagrams/scenario_3.puml): Truyền file tin cậy qua UDP, rớt gói `seq_num = 2`, Selective ACK & Truyền lại với cờ `RET = 0x08`.
     - 📄 [**`scenario_4.puml`**](docs/sequence_diagrams/scenario_4.puml): Minh họa trực quan chống Head-of-Line (HoL) Blocking giữa `stream_id = 101` và `stream_id = 102`.
   - [**Phân tích Kịch bản Step-by-Step (`docs/sequence_diagrams/scenarios.md`)**](docs/sequence_diagrams/scenarios.md): Diễn giải kỹ thuật chuyên sâu từng bước, phân tích các trường Header, cờ điều khiển, luồng xử lý và cơ chế phục hồi lỗi cho cả 4 kịch bản.
4. [**Báo cáo Thách thức & Giải pháp (`docs/challenges_and_solutions.md`)**](docs/challenges_and_solutions.md): Báo cáo phân tích chuyên sâu 4 bài toán mạng cốt lõi (UDP Loss/Fragmentation, HoL Blocking, TCP Stickiness, Race Conditions/Deadlocks/Sudden Disconnections) và các giải pháp kỹ thuật đã áp dụng.
