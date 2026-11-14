# Kiến Trúc Hệ Thống (System Architecture)

> **Điều hướng tài liệu:**
> - Đặc tả giao thức: [`protocol_specification/specification.md`](protocol_specification/specification.md)
> - Máy trạng thái: [`protocol_specification/state_diagrams.md`](protocol_specification/state_diagrams.md)
> - Sơ đồ tuần tự: [`sequence_diagrams/diagrams.md`](sequence_diagrams/diagrams.md) (kèm diễn giải từng bước)
> - Thách thức & giải pháp: [`challenges_and_solutions.md`](challenges_and_solutions.md)

---

## 1. Tổng Quan

Hệ thống theo mô hình **Client – Server**. Server đóng vai trò **tracker** (quản lý ai đang online) và **relay** (chuyển tiếp tin nhắn, file). Các Client không kết nối trực tiếp với nhau.

| Kênh | Cổng | Giao thức | Nội dung |
| :--- | :---: | :---: | :--- |
| Điều khiển | `5000` | TCP | `HANDSHAKE_SYN/ACK`, `AUTH_REQ/RES`, `PEER_LIST`, `DISCONNECT`, `ERROR` |
| Dữ liệu | `5001` | UDP | `MSG_BROADCAST/UNICAST`, `FILE_*`, `PACKET_ACK`, `HEARTBEAT` |
| Dò tìm *(tùy chọn)* | `5002` | UDP broadcast | `PEER_DISCOVER` (Client tìm địa chỉ Server trong LAN) |

Chỉ dùng thư viện `socket` chuẩn của Python cho phần mạng (kể cả HTTP server của Web UI). Thư viện ngoài duy nhất là `cryptography`, dùng cho AES-256-GCM.

---

## 2. Sơ Đồ Kiến Trúc

- **Mã nguồn PlantUML:** [`system_architecture.puml`](system_architecture.puml)

![Kiến trúc hệ thống](system_architecture.png)

```text
 CLIENT (x N)                                              SERVER / TRACKER
+----------------------------------------+               +--------------------------------------+
| UI     : web/ (HTML+JS) <-HTTP-> local_|               | connection_manager.py                |
|          http_server.py :8080  | cli.py|               |   TCP :5000 (1 thread / client)      |
|----------------------------------------|  TCP :5000    |   UDP :5002 discovery                |
| Data   : core_client.py                |<------------->| auth_tracker.py                      |
|          messaging_service.py          |               |   danh sách online + Reaper (15s)    |
|          file_streamer.py              |  UDP :5001    | stream_router.py                     |
|----------------------------------------|<------------->|   UDP :5001, broadcast / unicast,    |
| Network: protocol/ (dùng chung)        |               |   chuyển tiếp file                   |
|   packet.py  stream_multiplexer.py     |  UDP :5002    | error_handler.py                     |
|   reliable_udp.py  congestion_control  |- - - - - - - >|   bắt lỗi, cô lập từng client        |
|   crypto.py                            |  (broadcast)  |      + protocol/ (dùng chung)        |
+----------------------------------------+               +--------------------------------------+
```

Đặc tả yêu cầu tách **network logic / data processing / user interface**. Ba phần này tương ứng với:
1. **UI** (`client/ui/`): chỉ hiển thị và nhận lệnh, không đụng tới socket của Server.
2. **Data processing** (`client/*.py`): nghiệp vụ chat, file, trạng thái phiên.
3. **Network** (`protocol/` + socket trong `core_client.py`): đóng gói, mã hóa, truyền tin cậy.

---

## 3. Trách Nhiệm Từng Module

### 3.1. `config.py`
Hằng số dùng chung: địa chỉ và cổng, kích thước gói (`MAX_UDP_PAYLOAD = 1200`, `FILE_CHUNK_SIZE = 1024`), tham số cửa sổ (`8 / 4 / 64`, CUBIC `β = 0.7`, `C = 0.4`), timeout (`0.5 s`, `5 lần`), heartbeat (`5 s` / `15 s`), mật khẩu, khóa AES, cổng Web UI, thư mục tải về và tỷ lệ mất gói giả lập để demo. Định dạng header chỉ được định nghĩa trong `protocol/packet.py`.

### 3.2. `protocol/` (dùng chung cho Client và Server)

| Module | Trách nhiệm |
| :--- | :--- |
| `packet.py` | Header 20 B (`!2sBBIIIHH`), `MessageType` (16 loại), `PacketFlag`, Internet Checksum, `Packet.to_bytes/from_bytes/from_json`, `TCPStreamBuffer`, `make_stream_id()`. |
| `crypto.py` | `encrypt(plain) -> nonce‖ct‖tag`, `decrypt(...)` bằng AES-256-GCM; `seal_json()` / `open_json()` tạo và đọc gói JSON đã mã hóa (bắt buộc cờ `ENC` trừ handshake và discovery). |
| `tcp_channel.py` | `TCPChannel`: bọc socket TCP, `send()` có khóa (nhiều luồng cùng gửi), `recv()` trả đúng một `Packet` qua `TCPStreamBuffer`; `describe_socket_error()`. |
| `stream_multiplexer.py` | `ReceiveBuffer` (Selective Repeat) cho từng `(địa chỉ, stream_id)`: giữ gói đến sớm, loại gói trùng, giao các gói liên tiếp; `StreamIdAllocator` cấp `stream_id = (client_id << 16) \| n`. |
| `reliable_udp.py` | `ReliableEndpoint`: bọc một UDP socket bằng luồng nhận + luồng timer. Bên gửi theo từng luồng: cửa sổ trượt, `unacked`, gửi lại khi timeout hoặc Fast Retransmit, `MAX_RETRIES`, `send()` không chặn. Bên nhận: ACK từng gói, nhờ `StreamMultiplexer` sắp xếp rồi gọi callback. Có giả lập mất gói (`loss_rate`). |
| `congestion_control.py` | CUBIC đơn giản hóa: slow start, tăng theo `max(hàm bậc ba, W_tcp)` (vùng thân thiện TCP), giảm ×0.7 khi mất gói. |

### 3.3. `server/`

| Module | Trách nhiệm |
| :--- | :--- |
| `main.py` | Đọc tham số dòng lệnh, khởi tạo các thành phần và luồng nền, tắt an toàn khi Ctrl+C (gửi `DISCONNECT` cho các Client). |
| `connection_manager.py` | `ConnectionManager`: luồng `accept()` trên TCP `5000`; mỗi Client một luồng xử lý handshake, auth, `DISCONNECT`; gửi `PEER_LIST` / `ERROR`; luồng Reaper (mỗi 1 s) loại Client quá 15 s không có `HEARTBEAT`. `DiscoveryResponder`: trả lời `PEER_DISCOVER` trên UDP `5002`. |
| `auth_tracker.py` | `PeerRegistry`: bảng online `username → (client_id, ip, tcp_port, udp_port, kênh TCP, last_seen)`, tra được cả theo địa chỉ UDP, có `threading.RLock`; kiểm tra tên hợp lệ / trùng tên, cấp `client_id`. |
| `stream_router.py` | Dùng `ReliableEndpoint` trên UDP `5001`: cập nhật heartbeat, kiểm tra `sender` khớp địa chỉ nguồn, chuyển tiếp `MSG_BROADCAST` cho mọi người, `MSG_UNICAST` / `FILE_*` cho đúng người nhận (bảng định tuyến file 2 chiều `(địa chỉ, stream_id) → người nhận`); báo `PEER_NOT_FOUND`, `DELIVERY_FAILED`, `TRANSFER_ABORTED`. |
| `error_handler.py` | `setup_logging()`, `safe_send()` (gửi không ném ngoại lệ, dùng khi broadcast). Các ngoại lệ `socket.timeout`, `BrokenPipeError`, `ConnectionResetError`, `OSError`, `PacketError` được bắt ở vòng ngoài của mỗi luồng Client, nên chỉ phiên của Client lỗi bị đóng. |

### 3.4. `client/`

| Module | Trách nhiệm |
| :--- | :--- |
| `main.py` | Tham số `--username`, `--password`, `--server`, `--discover`, `--ui cli\|web`, `--http-port`, `--download-dir`, `--loss-rate`. |
| `core_client.py` | `discover_server()` (UDP broadcast); `CoreClient`: kết nối TCP, handshake, auth; mở UDP socket bọc bằng `ReliableEndpoint`; luồng Heartbeat; luồng đọc TCP (`PEER_LIST`, `ERROR`); API cho UI (`send_broadcast`, `send_private`, `send_file`, `transfers`, `status`) và sự kiện qua `queue.Queue`. |
| `messaging_service.py` | `send_broadcast(text)`, `send_private(user, text)`; quản lý luồng chat (1 luồng broadcast, 1 luồng mỗi người nhận DM); kiểm tra tin rỗng / quá một gói / người nhận offline. |
| `file_streamer.py` | Gửi (1 luồng / file): SHA-256, cắt 1024 B, `FILE_INIT → FILE_CHUNK → FILE_END`, chờ kết quả. Nhận: file tạm, ghi theo thứ tự, băm SHA-256 dần, đổi tên khi khớp; báo tiến độ (%) và tốc độ. |
| `ui/cli.py` | Lệnh `/broadcast` (hoặc gõ thẳng), `/msg`, `/sendfile`, `/transfers`, `/peers`, `/status`, `/help`, `/quit`; thanh tiến độ file. |
| `ui/local_http_server.py` | HTTP server tự viết bằng socket tại `127.0.0.1:8080` (thread mỗi kết nối): `GET /` (chỉ 3 file tĩnh cố định), `GET /api/state?since=<id>` (nhật ký mới, người online, tiến độ file, trạng thái mạng), `POST /api/message`, `POST /api/file?to=&name=` (body là nội dung file, ghi ra đĩa theo khối rồi gọi `send_file`), `POST /api/quit`. |
| `ui/web/` | `index.html`, `style.css`, `app.js`: JavaScript thuần, gọi `fetch()` định kỳ (polling) vì đề bài cấm WebSocket. |

---

## 4. Mô Hình Đồng Thời (Multi-threading)

### 4.1. Server
| Luồng | Số lượng | Việc |
| :--- | :---: | :--- |
| TCP acceptor | 1 | `accept()` trên `5000`, tạo luồng cho Client mới. |
| TCP client handler | 1 / Client | `recv()` → `TCPStreamBuffer` → xử lý `AUTH_REQ`, `DISCONNECT`. |
| UDP receiver (`ReliableEndpoint`) | 1 | `recvfrom()` trên `5001` → ACK → `StreamMultiplexer` → `StreamRouter` định tuyến. |
| Retransmit timer | 1 | Mỗi 50 ms quét `unacked` của mọi luồng gửi (Server → Client), gửi lại gói quá 0.5 s. |
| Discovery responder | 1 | Trả lời `PEER_DISCOVER` trên `5002`. |
| Reaper | 1 | Mỗi 1 s loại Client quá `CLIENT_TIMEOUT`. |

Với 20 Client, Server có khoảng 25 luồng, nằm trong yêu cầu 10–20 Client đồng thời của đặc tả.

### 4.2. Client
| Luồng | Việc |
| :--- | :--- |
| TCP reader | Nhận `PEER_LIST`, `ERROR`, `DISCONNECT` từ Server. |
| UDP reader | `recvfrom()` → `StreamMultiplexer` → giao dữ liệu theo từng luồng. |
| Retransmit timer | Mỗi 50 ms quét và gửi lại gói quá 0.5 s chưa có ACK (Fast Retransmit chạy ngay trên luồng nhận khi đủ 3 ACK phía sau). |
| Heartbeat | Gửi `HEARTBEAT` mỗi 5 s. |
| File sender | 1 luồng / file đang gửi: đọc file và chờ khi cửa sổ đầy, không chặn chat. |
| UI | Vòng lặp `input()` (CLI) hoặc HTTP server (Web), đọc sự kiện từ `queue.Queue`. |

**Đồng bộ:** dữ liệu dùng chung (bảng online, bảng luồng, `unacked`) được bảo vệ bằng `Lock`/`RLock`/`Condition`. Không bao giờ chờ (`recv()`, chờ cửa sổ) hay gọi callback của tầng trên khi đang giữ khóa; `ReliableEndpoint.send()` không chặn mà xếp hàng gói, nên Server chuyển tiếp ngay trên luồng nhận UDP mà không deadlock. Chỉ luồng gửi file mới chờ cửa sổ (`wait_for_capacity()`).

---

## 5. Giới Hạn Đã Biết
- Khóa AES dùng chung (PSK), không trao đổi khóa và không mã hóa đầu-cuối: Server đọc được nội dung.
- Timeout gửi lại cố định 0.5 s (không ước lượng RTT) cộng Fast Retransmit theo ngưỡng 3 ACK; congestion control tính riêng cho từng luồng.
- Server đệm dữ liệu file trong RAM khi người nhận chậm hơn người gửi.
- Tin nhắn giới hạn trong 1 gói (khoảng ≤ 1000 byte UTF-8).
