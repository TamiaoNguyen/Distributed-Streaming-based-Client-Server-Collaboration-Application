# Kiến Trúc Hệ Thống (System Architecture)

> **Điều hướng tài liệu:**
> - Đặc tả giao thức: [`protocol_specification/specification.md`](protocol_specification/specification.md)
> - Máy trạng thái: [`protocol_specification/state_diagrams.md`](protocol_specification/state_diagrams.md)
> - Sơ đồ tuần tự: [`sequence_diagrams/diagrams.md`](sequence_diagrams/diagrams.md) · [`sequence_diagrams/scenarios.md`](sequence_diagrams/scenarios.md)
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
Hằng số dùng chung: địa chỉ và cổng, kích thước gói (`MAX_UDP_PAYLOAD = 1200`, `FILE_CHUNK_SIZE = 1024`), tham số cửa sổ (`8 / 2 / 64`, CUBIC `β = 0.7`, `C = 0.4`), timeout (`0.5 s`, `5 lần`), heartbeat (`5 s` / `15 s`), mật khẩu, khóa AES, cổng Web UI, thư mục tải về và tỷ lệ mất gói giả lập để demo. Định dạng header chỉ được định nghĩa trong `protocol/packet.py`.

### 3.2. `protocol/` (dùng chung cho Client và Server)

| Module | Trách nhiệm |
| :--- | :--- |
| `packet.py` | Header 20 B (`!2sBBIIIHH`), `MessageType` (16 loại), `PacketFlag`, Internet Checksum, `Packet.to_bytes/from_bytes/from_json`, `TCPStreamBuffer`, `make_stream_id()`. |
| `crypto.py` | `encrypt(plain) -> nonce‖ct‖tag`, `decrypt(...)` bằng AES-256-GCM. |
| `stream_multiplexer.py` | Nhận datagram từ một UDP socket, chuyển tới đúng luồng theo `(địa chỉ, stream_id)`, tạo luồng mới khi cần, gọi callback khi luồng có dữ liệu đúng thứ tự. |
| `reliable_udp.py` | Cho mỗi luồng: bên gửi (cửa sổ, `unacked`, timer gửi lại, `MAX_RETRIES`) và bên nhận (bộ đệm sắp xếp, ACK, loại gói trùng). |
| `congestion_control.py` | CUBIC đơn giản hóa: slow start, tăng theo hàm bậc ba, giảm ×0.7 khi timeout. |

### 3.3. `server/`

| Module | Trách nhiệm |
| :--- | :--- |
| `main.py` | Đọc tham số dòng lệnh, khởi tạo các thành phần và luồng nền, tắt an toàn khi Ctrl+C (gửi `DISCONNECT` cho các Client). |
| `connection_manager.py` | Luồng `accept()` trên TCP `5000`; mỗi Client một luồng xử lý handshake, auth, `DISCONNECT`; gửi `PEER_LIST` / `ERROR`; luồng trả lời `PEER_DISCOVER` trên UDP `5002`. |
| `auth_tracker.py` | Bảng online `username → (ip, tcp_sock, udp_port, client_id, last_seen)` có khóa `threading.Lock`; luồng Reaper quét mỗi 1 s và loại Client quá 15 s. |
| `stream_router.py` | Luồng đọc UDP `5001`: cập nhật heartbeat, ACK các gói tới, chuyển tiếp `MSG_BROADCAST` cho mọi người, `MSG_UNICAST` / `FILE_*` cho đúng người nhận (bảng `stream_id → (người gửi, người nhận)`). |
| `error_handler.py` | Các hàm/decorator bọc thao tác socket, bắt `socket.timeout`, `BrokenPipeError`, `ConnectionResetError`, `OSError`, `PacketError`; ghi log và dọn phiên của đúng Client bị lỗi. |

### 3.4. `client/`

| Module | Trách nhiệm |
| :--- | :--- |
| `main.py` | Tham số `--username`, `--server`, `--discover`, `--ui cli\|web`, `--http-port`. |
| `core_client.py` | Kết nối TCP, handshake, auth; mở UDP socket; luồng Heartbeat; luồng đọc TCP (`PEER_LIST`, `ERROR`); đẩy sự kiện cho UI qua `queue.Queue`. |
| `messaging_service.py` | `send_broadcast(text)`, `send_unicast(user, text)`; quản lý luồng chat (1 luồng broadcast, 1 luồng mỗi người nhận DM). |
| `file_streamer.py` | Gửi: SHA-256, cắt 1024 B, `FILE_INIT → FILE_CHUNK → FILE_END`. Nhận: file tạm, ghi theo thứ tự, kiểm tra SHA-256, báo tiến độ (%). |
| `ui/cli.py` | Lệnh `/peers`, `/broadcast`, `/msg`, `/sendfile`, `/status`, `/quit`. |
| `ui/local_http_server.py` | HTTP server tự viết bằng socket tại `127.0.0.1:8080`: `GET /` (file tĩnh), `GET /api/state` (tin nhắn mới, người online, tiến độ file, trạng thái mạng), `POST /api/message`, `POST /api/file`. |
| `ui/web/` | `index.html`, `style.css`, `app.js`: JavaScript thuần, gọi `fetch()` định kỳ (polling) vì đề bài cấm WebSocket. |

---

## 4. Mô Hình Đồng Thời (Multi-threading)

### 4.1. Server
| Luồng | Số lượng | Việc |
| :--- | :---: | :--- |
| TCP acceptor | 1 | `accept()` trên `5000`, tạo luồng cho Client mới. |
| TCP client handler | 1 / Client | `recv()` → `TCPStreamBuffer` → xử lý `AUTH_REQ`, `DISCONNECT`. |
| UDP router | 1 | `recvfrom()` trên `5001` → `StreamMultiplexer` → định tuyến. |
| Retransmit timer | 1 | Quét `unacked` của mọi luồng gửi (Server → Client) mỗi ~100 ms. |
| Discovery responder | 1 | Trả lời `PEER_DISCOVER` trên `5002`. |
| Reaper | 1 | Loại Client quá `CLIENT_TIMEOUT`. |

Với 20 Client, Server có khoảng 25 luồng, nằm trong yêu cầu 10–20 Client đồng thời của đặc tả.

### 4.2. Client
| Luồng | Việc |
| :--- | :--- |
| TCP reader | Nhận `PEER_LIST`, `ERROR`, `DISCONNECT` từ Server. |
| UDP reader | `recvfrom()` → `StreamMultiplexer` → giao dữ liệu theo từng luồng. |
| Retransmit timer | Gửi lại gói quá 0.5 s. |
| Heartbeat | Gửi `HEARTBEAT` mỗi 5 s. |
| File sender | 1 luồng / file đang gửi: đọc file và chờ khi cửa sổ đầy, không chặn chat. |
| UI | Vòng lặp `input()` (CLI) hoặc HTTP server (Web), đọc sự kiện từ `queue.Queue`. |

**Đồng bộ:** dữ liệu dùng chung (bảng online, bảng luồng, `unacked`) được bảo vệ bằng `threading.Lock`. Không gọi `send()`/`recv()` trong khi giữ khóa: chỉ sao chép dữ liệu cần thiết ra ngoài rồi mới gửi, để tránh deadlock.

---

## 5. Giới Hạn Đã Biết
- Khóa AES dùng chung (PSK), không trao đổi khóa và không mã hóa đầu-cuối: Server đọc được nội dung.
- Timeout gửi lại cố định 0.5 s (không ước lượng RTT); congestion control tính riêng cho từng luồng.
- Server đệm dữ liệu file trong RAM khi người nhận chậm hơn người gửi.
- Tin nhắn giới hạn trong 1 gói (khoảng ≤ 1000 byte UTF-8).
