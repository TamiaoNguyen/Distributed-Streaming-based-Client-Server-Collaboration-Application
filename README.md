# Distributed and Streaming-based Client-Server Collaboration Application (BTL1)

Ứng dụng cộng tác **Client – Server** trên mạng **LAN / VPN**, viết bằng Python, chỉ dùng thư viện **`socket` chuẩn** cho phần mạng. Không dùng HTTP framework (Flask, Django, FastAPI) hay WebSocket.

Giao thức tầng ứng dụng tự thiết kế với header nhị phân cố định **20 bytes** (`!2sBBIIIHH`), chạy trên hai kênh:
- **TCP `:5000`**: bắt tay, đăng nhập, danh sách người online, ngắt kết nối, báo lỗi.
- **UDP `:5001`**: tin nhắn, file, heartbeat, ACK, có độ tin cậy riêng (sliding window, ACK từng gói, chỉ gửi lại gói mất, CUBIC đơn giản hóa).
- **UDP `:5002`** *(tùy chọn)*: Client broadcast để dò tìm Server trong LAN.

**Tính năng** (theo đặc tả):
1. **Đăng nhập & danh sách online:** username + mật khẩu phòng; Server theo dõi IP/cổng và đẩy danh sách người online theo thời gian thực.
2. **Nhắn tin streaming:** chat toàn cục (`MSG_BROADCAST`) và tin nhắn riêng (`MSG_UNICAST`), Server chuyển tiếp. Mỗi hội thoại/file là một `stream_id` riêng, nên mất gói ở luồng file không làm kẹt luồng chat (không bị HoL blocking).
3. **Truyền file tin cậy qua UDP:** cắt chunk 1024 B, gửi theo cửa sổ trượt, chỉ gửi lại gói mất (cờ `RET`), kiểm tra SHA-256 toàn file.
4. **Chịu lỗi kết nối:** heartbeat 5 s, Server loại Client sau 15 s im lặng hoặc khi TCP bị đóng; lỗi một Client không làm sập Server.
5. **Mã hóa:** payload mã hóa **AES-256-GCM** (thư viện `cryptography`, cờ `ENC`).
6. **Giao diện:** Web UI (HTML + JavaScript thuần) phục vụ bởi một HTTP server tự viết bằng raw socket tại `127.0.0.1:8080`; kèm CLI để test nhanh bằng nhiều terminal.

---

## 1. Kiến Trúc & Cấu Trúc Thư Mục

```text
+-----------------------------------------------------------------------------+
|                           CLIENT (client/)  x N                             |
|  [UI]       web/ (HTML+JS)  <-HTTP->  local_http_server.py (:8080) | cli.py |
|  [Data]     core_client.py | messaging_service.py | file_streamer.py        |
|  [Network]  protocol/: packet.py | stream_multiplexer.py | reliable_udp.py  |
|                        congestion_control.py | crypto.py                    |
+-------------+------------------------------+-------------------------+------+
              | TCP :5000                    | UDP :5001               | UDP :5002 (broadcast)
              | HANDSHAKE, AUTH, PEER_LIST,  | MSG_*, FILE_*,          | PEER_DISCOVER
              | DISCONNECT, ERROR            | PACKET_ACK, HEARTBEAT   | (tùy chọn)
+-------------v------------------------------v-------------------------v------+
|                        SERVER / TRACKER (server/)                           |
|  connection_manager.py  TCP :5000 (1 thread / client), discovery :5002      |
|  auth_tracker.py        danh sách online, Reaper loại client sau 15s        |
|  stream_router.py       UDP :5001, chuyển tiếp broadcast / unicast / file   |
|  error_handler.py       bắt lỗi socket, cô lập từng client                  |
+-----------------------------------------------------------------------------+
```

```text
BTL1-MMT/
├── config.py                     # Hằng số dùng chung: cổng, kích thước gói, cửa sổ, timeout, khóa AES
├── requirements.txt              # cryptography (AES-256-GCM)
├── protocol/                     # Tầng giao thức dùng chung Client & Server
│   ├── packet.py                 # Header 20B, MessageType, PacketFlag, checksum, TCPStreamBuffer
│   ├── crypto.py                 # Mã hóa / giải mã AES-256-GCM
│   ├── tcp_channel.py            # Bọc socket TCP: gửi an toàn đa luồng, nhận từng Packet
│   ├── stream_multiplexer.py     # Tách luồng theo stream_id (chống HoL blocking)
│   ├── reliable_udp.py           # Sliding window, ACK từng gói, gửi lại có chọn lọc
│   └── congestion_control.py     # CUBIC đơn giản hóa
├── server/
│   ├── main.py                   # Điểm khởi chạy Server
│   ├── connection_manager.py     # TCP handshake + auth, đa luồng, UDP discovery
│   ├── auth_tracker.py           # Danh sách online (IP, cổng), heartbeat, Reaper
│   ├── stream_router.py          # Định tuyến broadcast / unicast / file trên UDP
│   └── error_handler.py          # Xử lý timeout, broken pipe, client thoát đột ngột
├── client/
│   ├── main.py                   # Điểm khởi chạy Client
│   ├── core_client.py            # Phiên kết nối TCP/UDP, heartbeat, sự kiện cho UI
│   ├── messaging_service.py      # Gửi/nhận tin nhắn
│   ├── file_streamer.py          # Cắt file, gửi, ghép, kiểm tra SHA-256
│   └── ui/
│       ├── cli.py                # Giao diện dòng lệnh
│       ├── local_http_server.py  # HTTP server viết bằng raw socket
│       └── web/                  # index.html, style.css, app.js (JS thuần, fetch polling)
├── docs/                         # Tài liệu kỹ thuật (nguồn cho báo cáo PDF)
│   ├── system_architecture.md / .puml
│   ├── challenges_and_solutions.md
│   ├── protocol_specification/   # specification.md, state_diagrams.md, state_diagram_1/2.puml
│   └── sequence_diagrams/        # diagrams.md (sơ đồ + diễn giải), scenario_1..4.puml
└── tests/
    ├── test_packet_serialization.py
    ├── test_crypto.py
    ├── test_control_plane.py
    ├── test_messaging_files.py
    ├── test_udp_reliability.py
    └── simulate_lan_clients.py
```

---

## 2. Tham Số Cấu Hình Chính

| Hằng số | Giá trị | Ý nghĩa |
| :--- | :---: | :--- |
| `SERVER_HOST` | `"127.0.0.1"` | IP Server mà Client kết nối (đổi thành IP LAN khi chạy nhiều máy). |
| `TCP_CONTROL_PORT` / `UDP_STREAM_PORT` / `UDP_DISCOVERY_PORT` | `5000` / `5001` / `5002` | Ba cổng của Server. |
| `HEADER_FORMAT` *(protocol/packet.py)* | `"!2sBBIIIHH"` | Header 20 bytes, magic `b"NS"`. |
| `MAX_UDP_PAYLOAD` | `1200` B | Payload tối đa của 1 datagram (gói IP ≤ 1248 B, không bị phân mảnh). |
| `FILE_CHUNK_SIZE` | `1024` B | Dữ liệu file mỗi chunk (+28 B khi mã hóa AES-GCM). |
| `INITIAL / MIN / MAX_WINDOW_SIZE` | `8` / `4` / `64` | Cửa sổ tắc nghẽn ban đầu / tối thiểu / tối đa (gói). |
| `CUBIC_BETA` / `CUBIC_C` | `0.7` / `0.4` | Hệ số giảm khi mất gói / hằng số tăng trưởng CUBIC. |
| `RETRANSMIT_TIMEOUT` / `MAX_RETRIES` | `0.5` s / `5` | Thời gian chờ ACK / số lần gửi lại tối đa. |
| `HEARTBEAT_INTERVAL` / `CLIENT_TIMEOUT` | `5` s / `15` s | Chu kỳ heartbeat / ngưỡng loại Client. |
| `AUTH_PASSWORD` | `"mmt2026"` | Mật khẩu phòng; Client phải nhập bằng `--password`. |
| `AES_KEY` | 32 bytes | Khóa AES-256 dùng chung. |
| `UI_HTTP_PORT` | `8080` | Cổng Web UI của Client. |
| `SIMULATED_LOSS_RATE` | `0.0` | Tỷ lệ cố ý bỏ gói UDP để demo cơ chế gửi lại. |

---

## 3. Cài Đặt

- Python **3.10+**; chạy trên macOS, Linux hoặc Windows.
- Phần mạng chỉ dùng thư viện chuẩn (`socket`, `struct`, `threading`, `queue`, `json`, `hashlib`). Phần mã hóa cần gói `cryptography`.

```bash
cd /path/to/BTL1-MMT
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

---

## 4. Chạy Hệ Thống

### Bước 1: Server
```bash
python3 -m server.main
```
Server lắng nghe TCP `5000`, UDP `5001` và UDP `5002` trên mọi card mạng (`0.0.0.0`).

> **Lỗi `Address already in use` ở cổng TCP 5000 trên macOS:** từ macOS Monterey, **AirPlay Receiver** (tiến trình `ControlCenter`) chiếm cổng 5000 (kiểm tra: `lsof -nP -iTCP:5000 -sTCP:LISTEN`). Cách xử lý: tắt *System Settings → General → AirDrop & Handoff → AirPlay Receiver*, **hoặc** chạy Server với `--tcp-port 6000` và thêm `--tcp-port 6000` cho mọi Client (Client dùng `--discover` thì tự nhận cổng, không cần thêm).

### Bước 2: Client bằng CLI
```bash
python3 -m client.main --username carol --password mmt2026 --ui cli
```
- Kết nối tới máy khác: thêm `--server 192.168.1.5`; hoặc dùng `--discover` để tự tìm Server bằng UDP broadcast.
- Lệnh CLI: gõ thẳng nội dung (hoặc `/broadcast <nội dung>`) để chat chung, `/msg <user> <nội dung>`, `/sendfile <user> <đường dẫn>` (đường dẫn có dấu cách thì đặt trong `"..."`), `/transfers` (tiến độ file), `/peers`, `/status` (thống kê UDP: số gói gửi, gửi lại, fast retransmit, gói trùng), `/help`, `/quit`.
- File nhận được lưu tại `downloads/<username>/` (đổi bằng `--download-dir`). File trùng tên được lưu thành `ten (1).ext`.

### Bước 2 (cách khác): Client bằng Web UI (Step 9)
Mỗi Client chạy trong một terminal riêng và dùng một cổng HTTP riêng:
```bash
python3 -m client.main --username alice --password mmt2026 --ui web --http-port 8080
```
```bash
python3 -m client.main --username bob --password mmt2026 --ui web --http-port 8081
```
Mở trình duyệt tại `http://127.0.0.1:8080` (Alice) và `http://127.0.0.1:8081` (Bob). Giao diện gồm:
- **Danh sách online** (tên, IP:cổng UDP); bấm vào tên để nhắn riêng.
- **Khung chat:** tin chung, tin riêng (viền cam), thông báo vào/rời phòng, lỗi từ Server.
- **Truyền file:** chọn người nhận và file, thanh tiến độ, tốc độ, kết quả kiểm tra SHA-256.
- **Trạng thái mạng** ở thanh trên: trạng thái phiên, cổng UDP, số gói gửi/nhận/gửi lại/trùng.

Trình duyệt chỉ nói chuyện với client cục bộ qua `fetch()` (polling mỗi 0.7 s, không dùng WebSocket). File chọn trên trình duyệt được tải lên client cục bộ rồi mới gửi qua UDP; nút **Thoát** gửi `DISCONNECT` và tắt client.

### Demo truyền tin cậy khi mạng mất gói
Thêm `--loss-rate` cho cả Server và Client để cố ý bỏ một tỷ lệ gói UDP khi gửi (gồm cả ACK):
```bash
python3 -m server.main --loss-rate 0.05
python3 -m client.main --username alice --password mmt2026 --loss-rate 0.05
```
Tin nhắn và file vẫn đến đủ, đúng thứ tự; SHA-256 của file nhận được khớp với file gốc. Xem số lần gửi lại bằng `/status`. Nên dùng tỷ lệ ≤ 0.1 (xem `specification.md` mục 5.4).

---

## 5. Kiểm Thử

```bash
python3 -m unittest tests.test_packet_serialization -v
```
Kiểm tra header 20 B, checksum phát hiện lỗi bit, gói thiếu/thừa byte, `TCPStreamBuffer` với gói dính nhau và gói bị cắt nhỏ.

```bash
python3 -m unittest tests.test_crypto -v
```
Kiểm tra AES-256-GCM: mã hóa/giải mã, nonce ngẫu nhiên, phát hiện payload hoặc nonce bị sửa, từ chối gói nhạy cảm không mã hóa, nội dung không lộ trên dây.

```bash
python3 -m unittest tests.test_control_plane -v
```
Chạy Server thật trên cổng ngẫu nhiên: handshake, đăng nhập (trùng tên, sai mật khẩu), `PEER_LIST`, ngắt kết nối chủ động/đột ngột, loại Client mất HEARTBEAT, 15 Client đồng thời.

```bash
python3 -m unittest tests.test_udp_reliability -v
```
Kiểm tra `ReliableUDP`, `StreamMultiplexer`, CUBIC: 300 gói qua kênh mất 10% vẫn đến đủ, đúng thứ tự, không trùng; chỉ gói mất mới bị gửi lại; Fast Retransmit không phải chờ timeout; mất gói ở luồng file không chặn luồng chat (HoL); cửa sổ giới hạn số gói đang bay; luồng hỏng sau `MAX_RETRIES`.

```bash
python3 -m unittest tests.test_messaging_files -v
```
Server + Client thật, mất 5% gói ở mọi chặng: broadcast/unicast đúng người nhận và đúng thứ tự, Server chặn người nhận không tồn tại và `sender` giả mạo; file 300 KB đến nguyên vẹn (SHA-256), file rỗng, trùng tên, tin nhắn không bị chặn khi đang gửi file 1 MB, người nhận rời phòng giữa chừng thì phiên bị hủy và file tạm bị xóa.

```bash
python3 -m unittest tests.test_web_ui -v
```
Gọi HTTP thật tới Web UI: phục vụ file tĩnh (chặn `../`), `/api/state`, gửi tin nhắn và file qua API, báo lỗi người nhận offline, thông báo rời phòng, request rác không làm sập HTTP server.

Chạy toàn bộ: `python3 -m unittest discover -s tests -v`

```bash
python3 -m tests.simulate_lan_clients --clients 15 --loss-rate 0.05
```
Chạy 15 Client ảo song song qua một Server riêng trên `127.0.0.1` (cổng ngẫu nhiên): đăng nhập đồng thời, mỗi Client gửi tin chung + tin riêng, 15 file truyền cùng lúc (kiểm tra SHA-256), 3 Client ngắt đột ngột (một Client đang gửi file dở), sau đó Client mới vẫn đăng nhập và chat được. Mỗi bước in `[PASS]` / `[FAIL]`; mã thoát `0` nếu tất cả PASS. Tùy chọn: `--file-size <KB>`, `--drop <số Client bị ngắt>`, `--server <IP> --tcp-port <cổng>` để dùng Server đang chạy sẵn trong LAN.

Ngoài ra, có thể kiểm thử thủ công bằng cách mở nhiều cửa sổ terminal như ở Mục 4.

---

## 6. Đối Chiếu Rubric (10 bước)

| Step | Yêu cầu | Cài đặt trong dự án |
| :---: | :--- | :--- |
| 1 | Thiết kế gói tin, loại bản tin, state diagram | `protocol/packet.py`, `docs/protocol_specification/` |
| 2 | Bắt tay TCP, nhận ACK | `HANDSHAKE_SYN` → `HANDSHAKE_ACK` (`connection_manager.py`) |
| 3 | Đăng nhập, theo dõi user/IP/port | `AUTH_REQ/RES`, `auth_tracker.py` |
| 4 | Đa luồng nhiều client | Thread-per-client + các luồng nền (`docs/system_architecture.md` §4) |
| 5 | Định tuyến broadcast / unicast | `stream_router.py`, `MSG_BROADCAST/UNICAST`, `stream_id` |
| 6 | Truyền file chunk qua UDP không lỗi | `file_streamer.py`, `reliable_udp.py`, SHA-256 |
| 7 | Xử lý timeout, broken pipe, client thoát | `error_handler.py`, heartbeat + Reaper |
| 8 | Mã hóa payload bằng thư viện chuẩn | `crypto.py` (AES-256-GCM, `cryptography`) |
| 9 | HTTP UI + JavaScript phía client | `local_http_server.py` + `ui/web/` |
| 10 | Code sạch, test mô phỏng LAN | `tests/` |

---

## 7. Tài Liệu Kỹ Thuật (`docs/`)

Các file Markdown/PlantUML này là nguồn để xuất **báo cáo PDF** theo yêu cầu nộp bài:

1. [Kiến trúc hệ thống](docs/system_architecture.md) · sơ đồ [`system_architecture.puml`](docs/system_architecture.puml)
2. [Đặc tả giao thức](docs/protocol_specification/specification.md): header 20 B, cờ, 16 loại bản tin, payload schema, cơ chế tin cậy, mã hóa
3. [Máy trạng thái](docs/protocol_specification/state_diagrams.md): [`state_diagram_1.puml`](docs/protocol_specification/state_diagram_1.puml) (phiên Client), [`state_diagram_2.puml`](docs/protocol_specification/state_diagram_2.puml) (gửi file)
4. [Sơ đồ tuần tự + diễn giải](docs/sequence_diagrams/diagrams.md): kết nối, vòng đời tin nhắn, vòng đời file, chống HoL blocking
5. [Thách thức & giải pháp](docs/challenges_and_solutions.md) (khoảng 1 trang)
