# Sơ Đồ Máy Trạng Thái Giao Thức (Protocol State Machine Diagrams)

> **Điều hướng tài liệu:**
> - Đặc tả giao thức: [`specification.md`](specification.md)
> - Sơ đồ tuần tự: [`../sequence_diagrams/diagrams.md`](../sequence_diagrams/diagrams.md)
> - Kiến trúc hệ thống: [`../system_architecture.md`](../system_architecture.md)

Hai máy trạng thái dưới đây mô tả (1) vòng đời phiên kết nối của Client và (2) vòng đời gửi một file qua UDP. Mã nguồn PlantUML được tách riêng thành file `.puml`.

---

## 1. State Machine 1: Vòng Đời Phiên Kết Nối Của Client

- **Mã nguồn:** [`state_diagram_1.puml`](state_diagram_1.puml)

![State Machine 1](state_diagram_1.png)

### 1.1. Tóm tắt
1. **Kết nối (TCP `:5000`):** `DISCONNECTED` → (`DISCOVERING` nếu chạy với `--discover`) → `CONNECTING` → `HANDSHAKING` (`HANDSHAKE_SYN`/`HANDSHAKE_ACK`) → `AUTHENTICATING` (`AUTH_REQ`/`AUTH_RES`, đã mã hóa).
2. **Hoạt động (`ONLINE`):** gồm 3 vùng chạy **song song**, mỗi vùng là một luồng nền: gửi Heartbeat, đọc kênh điều khiển TCP, và xử lý các luồng dữ liệu UDP.
3. **Kết thúc:** người dùng thoát thì qua `CLOSING` (gửi `DISCONNECT`). Nếu Server đóng TCP (Server tắt hoặc Client bị loại do timeout) thì Client về thẳng `DISCONNECTED`.

### 1.2. Bảng trạng thái

| Trạng thái | Sự kiện vào | Hành động | Lỗi / thoát |
| :--- | :--- | :--- | :--- |
| `DISCONNECTED` | Khởi động, hoặc sau khi đóng phiên | Chưa có socket nào. | — |
| `DISCOVERING` *(tùy chọn)* | Chạy với `--discover` | Broadcast `PEER_DISCOVER` tới cổng `5002`, chờ `PEER_DISCOVER\|ACK` chứa địa chỉ Server. | Quá 2 s không ai trả lời → `DISCONNECTED`. |
| `CONNECTING` | Đã biết địa chỉ Server | `connect()` tới `SERVER_HOST:5000`. | `ConnectionRefusedError` / `socket.timeout` → `DISCONNECTED`. |
| `HANDSHAKING` | TCP kết nối thành công | Gửi `HANDSHAKE_SYN`; Server trả `HANDSHAKE_ACK` kèm cổng UDP Streaming (Step 2). | Gói sai magic/checksum hoặc TCP bị đóng → `DISCONNECTED`. |
| `AUTHENTICATING` | Nhận `HANDSHAKE_ACK` | Mở UDP socket, gửi `AUTH_REQ` (`username`, `password`, `client_udp_port`, đã mã hóa). | `AUTH_RES` `FAIL` (trùng tên, sai mật khẩu) → Server đóng TCP → `DISCONNECTED`. |
| `ONLINE` | `AUTH_RES` `OK` | Lưu `client_id`, chạy 3 luồng nền: Heartbeat (5 s), TCP reader (`PEER_LIST`, `ERROR`), UDP reader + timer gửi lại. | TCP bị đóng / nhận `DISCONNECT` → `DISCONNECTED`. |
| `CLOSING` | Người dùng gõ `/quit` hoặc tắt UI | Gửi `DISCONNECT`, dừng luồng nền, đóng socket. | → `DISCONNECTED`. |

### 1.3. Phía Server
Server xóa một Client khỏi `AuthTracker` khi xảy ra một trong ba sự kiện: (1) nhận `DISCONNECT`, (2) TCP bị đóng hoặc reset (tiến trình Client bị kill), (3) không nhận `HEARTBEAT` quá `CLIENT_TIMEOUT = 15 s` (luồng Reaper quét mỗi `REAPER_INTERVAL = 1 s`, dùng cho trường hợp mất mạng mà TCP chưa kịp báo lỗi). Sau khi xóa, Server đẩy `PEER_LIST` mới cho các Client còn lại. Lỗi của một Client không ảnh hưởng tới các Client khác (Step 7).

---

## 2. State Machine 2: Vòng Đời Gửi File Qua UDP

- **Mã nguồn:** [`state_diagram_2.puml`](state_diagram_2.puml)

![State Machine 2](state_diagram_2.png)

### 2.1. Tóm tắt
1. `PREPARING`: cấp `stream_id` mới, tính SHA-256 và số mảnh `ceil(filesize / 1024)`.
2. `WAIT_ACCEPT`: gửi `FILE_INIT` (seq 0), chờ `FILE_ACCEPT` từ người nhận (do Server chuyển về).
3. `TRANSFERRING`: gửi `FILE_CHUNK` theo cửa sổ trượt; mất gói thì chỉ gửi lại đúng gói đó.
4. `WAIT_RESULT`: gửi `FILE_END` (seq N+1), chờ người nhận báo kết quả kiểm tra SHA-256.
5. `COMPLETED` hoặc `FAILED`.

### 2.2. Bảng các pha

| Pha | Tham số | Bên gửi | Bên nhận | Lỗi |
| :--- | :--- | :--- | :--- | :--- |
| `WAIT_ACCEPT` | `FILE_ACCEPT_TIMEOUT = 10 s` | Gửi `FILE_INIT` (tin cậy, tự gửi lại nếu mất). | Tạo file tạm trong `downloads/<username>/`, trả `FILE_ACCEPT {"accepted": true}`. | Từ chối, quá 10 s, hoặc `ERROR PEER_NOT_FOUND` → `FAILED`. |
| `TRANSFERRING` | `FILE_CHUNK_SIZE = 1024`, `cwnd` 8 → 64, `RETRANSMIT_TIMEOUT = 0.5 s` | Gửi chunk khi số gói chưa ACK `< cwnd`. Nhận ACK thì trượt cửa sổ, tăng `cwnd`. Timeout thì gửi lại gói đó với cờ `RET` và giảm `cwnd` (×0.7). | Ghi chunk theo đúng thứ tự `seq`, giữ chunk đến sớm trong bộ đệm, cập nhật thanh tiến độ. | Một gói gửi lại quá `MAX_RETRIES = 5` lần → `FAILED`. |
| `WAIT_RESULT` | — | Gửi `FILE_END {"total_chunks", "sha256"}`. | Tính SHA-256 file tạm, so khớp, trả `FILE_END\|ACK {"status": "OK"}` rồi đổi tên file tạm thành file chính thức. | `SHA256_MISMATCH` → xóa file tạm, cả hai bên `FAILED`. |

> Vì độ tin cậy được đảm bảo **theo từng chặng**, `PACKET_ACK` mà Alice nhận được là của Server. Server tự chuyển tiếp chunk tới Bob trên một phiên `ReliableUDP` khác. Alice chỉ biết file đã tới Bob nguyên vẹn khi nhận `FILE_END|ACK`.
