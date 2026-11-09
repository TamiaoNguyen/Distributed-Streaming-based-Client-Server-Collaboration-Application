# Sơ Đồ Máy Trạng Thái Giao Thức (Protocol State Machine Diagrams)

> **Điều hướng tài liệu:**
> - Quay lại Đặc tả Kỹ thuật Giao thức 20-byte tại: [**`docs/protocol_specification/specification.md`**](specification.md)
> - Xem Sơ đồ Tuần tự (Sequence Diagrams) tại: [**`docs/sequence_diagrams/diagrams.md`**](../sequence_diagrams/diagrams.md)
> - Xem Phân tích Kịch bản Tương tác tại: [**`docs/sequence_diagrams/scenarios.md`**](../sequence_diagrams/scenarios.md)
> - Xem Kiến trúc Hệ thống tại: [**`docs/system_architecture.md`**](../system_architecture.md)

Tài liệu này mô tả chi tiết **2 Máy Trạng Thái Hữu Hạn (Finite State Machines - FSM)** cốt lõi của hệ thống, bám sát hoàn toàn các mã bản tin `MessageType`, cờ `PacketFlag` trong [`protocol/packet.py`](../../protocol/packet.py) và các hằng số thời gian/cửa sổ trượt trong [`config.py`](../../config.py). Toàn bộ mã nguồn đồ họa được tách riêng thành các file **PlantUML (`.puml`)** độc lập để đảm bảo tính mô-đun hóa và dễ dàng bảo trì.

---

## 1. State Machine 1: Vòng Đời Phiên Kết Nối Client – Server (Client-Server Session Lifecycle)

### 1.1. Sơ Đồ Trực Quan & Liên Kết Mã Nguồn PlantUML
-  **Mã nguồn PlantUML:** [**`state_diagram_1.puml`**](state_diagram_1.puml)
- ️ **Sơ đồ hiển thị:**

— [Xem trực tiếp mã nguồn PlantUML (`state_diagram_1.puml`)](state_diagram_1.puml))*

### 1.2. Tóm Tắt Luồng Vận Hành
Máy trạng thái 1 điều phối toàn bộ vòng đời của một phiên kết nối trên cả hai mặt phẳng mạng (**Dual-Plane Transport**):
1. **Khởi tạo & Bắt tay trên TCP Control Plane (`Port 5000`):** Chuyển từ `DISCONNECTED` $\rightarrow$ `TCP_CONNECTING` $\rightarrow$ `HANDSHAKING` (`HANDSHAKE_SYN = 0x01` / `HANDSHAKE_ACK = 0x02`) $\rightarrow$ `AUTHENTICATING` (`AUTH_REQ = 0x03` mã hóa AES-256 với cờ `ENC = 0x02` / `AUTH_RES = 0x04`).
2. **Hoạt động trực tuyến đa luồng (`ACTIVE_ONLINE`):** Vận hành đồng thời 4 trạng thái con (`IDLE_READY`, `STREAMING_DATA` trên cổng UDP `5001`, `HEARTBEAT_PING` chu kỳ `5.0s`, và `LAN_DISCOVERY` trên cổng UDP `5002`).
3. **Đóng kết nối & Tự phục hồi (`GRACEFUL_CLOSING` vs `TIMEOUT_EVICTED`):** Phân tách rõ luồng thoát chủ động bằng gói `DISCONNECT (0x05)` và luồng thu hồi tự động khi Client rớt mạng quá `CLIENT_TIMEOUT = 15.0s`.

### 1.3. Bảng Chú Giải Chi Tiết Các Trạng Thái & Chuyển Đổi (State Machine 1)

| Trạng thái (State) | Mặt phẳng mạng | Sự kiện kích hoạt (Trigger / Event) | Bản tin & Cờ (`MessageType` / `PacketFlag`) | Hành động xử lý tài nguyên & Chuyển trạng thái |
| :--- | :---: | :--- | :--- | :--- |
| **`DISCONNECTED`** | — | Khởi động ứng dụng hoặc sau khi đóng phiên | — | Đảm bảo toàn bộ socket (`tcp_sock`, `udp_sock`), bộ đệm `TCPStreamBuffer` và bảng `streams` được giải phóng sạch. |
| **`TCP_CONNECTING`** | TCP (`5000`) | Người dùng khởi chạy `client/main.py` | TCP SYN / SYN-ACK / ACK (OS Kernel) | Khởi tạo socket `SOCK_STREAM`, kết nối tới `SERVER_HOST:5000`. Nếu thất bại (`ConnectionRefusedError`), quay về `DISCONNECTED`. |
| **`HANDSHAKING`** | TCP (`5000`) | Socket TCP kết nối thành công | Gửi `HANDSHAKE_SYN (0x01)`, `flags = EOM (0x01)` | Server dùng `TCPStreamBuffer` đọc offset `16:18` để tách gói, kiểm tra `MAGIC_BYTES = b"NS"` và Checksum, sau đó trả về `HANDSHAKE_ACK (0x02)` có `flags = EOM \| ACK (0x05)`. |
| **`AUTHENTICATING`** | TCP (`5000`) | Nhận `HANDSHAKE_ACK (0x02)` hợp lệ | Gửi `AUTH_REQ (0x03)`, `flags = EOM \| ENC (0x03)` | Client mã hóa `username` và `client_udp_port` bằng AES-256 (`DEFAULT_AES_KEY`). Server giải mã, kiểm tra trùng lặp và phản hồi `AUTH_RES (0x04)`. |
| **`ACTIVE_ONLINE`** *(Tổ hợp)* | TCP (`5000`) + UDP (`5001`, `5002`) | Nhận `AUTH_RES (0x04)` với `status == "OK"` | `MSG_*`, `FILE_*`, `HEARTBEAT`, `PEER_DISCOVER`, `PEER_LIST` | Trạng thái hoạt động chính, bao gồm 4 trạng thái con vận hành song song: `IDLE_READY`, `STREAMING_DATA`, `HEARTBEAT_PING` (`5.0s`) và `LAN_DISCOVERY` (cổng `5002`). |
| **`GRACEFUL_CLOSING`** | TCP (`5000`) | Người dùng chủ động thoát (`/quit` hoặc đóng UI) | Gửi `DISCONNECT (0x05)`, `flags = EOM (0x01)` | Server xóa ngay Client khỏi `AuthTracker`, đóng socket êm đẹp và phát bản tin `PEER_LIST (0x11)` mới cho các peers còn lại. |
| **`TIMEOUT_EVICTED`** | UDP (`5001`) / TCP (`5000`) | Mất kết nối đột ngột, không nhận được `HEARTBEAT` quá `CLIENT_TIMEOUT = 15.0s` | `ERROR (0xFF)` (nếu còn gửi được) + quảng bá `PEER_LIST (0x11)` | Luồng Reaper trong `auth_tracker.py` kết hợp `error_handler.py` thu hồi vùng nhớ của Client bị rớt mạng, đóng socket mồ côi và đồng bộ lại `PEER_LIST` toàn mạng. |

---

## 2. State Machine 2: Vòng Đời Truyền File Tin Cậy Qua UDP (Reliable UDP File Transfer Lifecycle)

### 2.1. Sơ Đồ Trực Quan & Liên Kết Mã Nguồn PlantUML
-  **Mã nguồn PlantUML:** [**`state_diagram_2.puml`**](state_diagram_2.puml)
- ️ **Sơ đồ hiển thị:**

— [Xem trực tiếp mã nguồn PlantUML (`state_diagram_2.puml`)](state_diagram_2.puml))*

### 2.2. Tóm Tắt Luồng Vận Hành
Máy trạng thái 2 mô tả cơ chế truyền tải tập tin tin cậy trên một `stream_id` độc lập qua cổng UDP `5001`:
1. **Khởi tạo & Thỏa thuận bộ đệm (`IDLE` $\rightarrow$ `INIT_SENT`):** Tính mã băm SHA-256 toàn file, gửi `FILE_INIT (0x30)` và đợi bên nhận cấp phát bộ đệm bằng `FILE_ACCEPT (0x31)`.
2. **Truyền tải phân mảnh theo Cửa sổ trượt (`TRANSFERRING_WINDOW`):** Bao gồm 3 trạng thái con: `SEND_CHUNKS` (cắt mảnh `<= 1400` bytes với cờ `BIN | ENC`), `WAIT_SELECTIVE_ACK` (nhận `PACKET_ACK = 0x40` và mở rộng `cwnd` từ `8` lên tối đa `64` theo CUBIC/BBR), và `SELECTIVE_RETRANSMIT` (chỉ phát lại đúng mảnh quá hạn `0.5s` với cờ `RET = 0x08`).
3. **Đối chiếu Toàn vẹn Kép (`END_VERIFICATION` $\rightarrow$ `COMPLETED` / `FAILED_ABORTED`):** Gửi gói `FILE_END (0x33)` và xác nhận mã băm SHA-256 khớp 100% trước khi kết thúc.

### 2.3. Bảng Chú Giải Chi Tiết Các Pha Truyền File Tin Cậy (State Machine 2)

| Pha / Trạng thái | Tham số (`config.py`) | Hoạt động tại Bên Gửi (Sender) | Hoạt động tại Bên Nhận (Receiver) | Xử lý Sự cố & Phục hồi |
| :--- | :---: | :--- | :--- | :--- |
| **1. `IDLE` $\rightarrow$ `INIT_SENT`** | `HEADER_SIZE = 20`<br/>`RETRANSMIT_TIMEOUT = 0.5s` | Cấp phát `stream_id` độc lập (ví dụ `101`), đọc kích thước file, tính tổng số mảnh (`ceil(filesize / 1400)`), băm toàn bộ file bằng **SHA-256**, gửi `FILE_INIT (0x30)` với `seq_num = 0`, `flags = EOM \| ENC (0x03)`. | Giải mã `FILE_INIT`, kiểm tra dung lượng đĩa trống, cấp phát bộ đệm tái tổ hợp cho `stream_id = 101` và gửi trả `FILE_ACCEPT (0x31)` có `flags = EOM \| ACK (0x05)`. | Nếu gói `FILE_INIT` hoặc `FILE_ACCEPT` bị rớt trên UDP, bên gửi tự động phát lại sau mỗi `0.5s` (bật cờ `RET = 0x08`) tối đa `MAX_RETRIES = 5` lần. |
| **2. `SEND_CHUNKS` & `WAIT_SELECTIVE_ACK`** | `MAX_UDP_PAYLOAD = 1400`<br/>`INITIAL_WINDOW_SIZE = 8`<br/>`MAX_WINDOW_SIZE = 64` | Cắt file thành các mảnh `<= 1400` bytes, mã hóa AES-256, đóng gói `FILE_CHUNK (0x32)` với `flags = BIN \| ENC (0x12)` (mảnh cuối bật thêm `EOM = 0x01` thành `0x13`). Bơm các gói vào mạng chừng nào `in_flight < cwnd`. | Kiểm tra **16-bit Internet Checksum** từng gói. Nếu gói đến đúng thứ tự thì ghi vào buffer chính; nếu đến sớm (Out-of-Order, ví dụ nhận gói `3` khi chưa có gói `2`) thì lưu vào `out_of_order_buffer` và gửi ngay `PACKET_ACK (0x40)` cho gói `3`. | Mỗi khi nhận `PACKET_ACK`, bên gửi xóa gói tương ứng khỏi `unacked_packets`, trượt cửa sổ và tăng `cwnd` theo thuật toán CUBIC/BBR (tối đa `64`). |
| **3. `SELECTIVE_RETRANSMIT`** | `RETRANSMIT_TIMEOUT = 0.5s`<br/>`MAX_RETRIES = 5`<br/>`PacketFlag.RET = 0x08` | Khi gói `seq_num = m` quá hạn `0.5s` chưa có ACK (trong khi các gói sau như `m+1` đã có Selective ACK), bên gửi **chỉ truyền lại duy nhất gói `m`** với cờ `flags = BIN \| ENC \| RET (0x1A)`, đồng thời giảm `cwnd` để chống tắc nghẽn. | Nhận gói truyền lại `seq_num = m`, gửi `PACKET_ACK (ack_num = m)`, kết hợp với các gói đã lưu sẵn trong `out_of_order_buffer` để tạo thành chuỗi byte liền mạch. | Nếu cùng một `seq_num = m` bị mất quá `MAX_RETRIES = 5` lần liên tiếp, luồng truyền chuyển sang `FAILED_ABORTED` và phát gói `ERROR (0xFF)`. |
| **4. `END_VERIFICATION` $\rightarrow$ `COMPLETED` / `FAILED_ABORTED`** | Kiểm tra kép:<br/>16-bit Checksum + SHA-256 | Sau khi toàn bộ các chunk từ `1..N` đã nhận đủ ACK, gửi gói `FILE_END (0x33)` với `seq_num = N + 1`, đính kèm lại mã `sha256` gốc. | Ghép hoàn chỉnh toàn bộ các chunk, tính mã băm **SHA-256** thực tế trên file vừa ráp và so sánh với `sha256` trong `FILE_INIT`/`FILE_END`. Nếu khớp 100%, gửi `PACKET_ACK` cuối và lưu file chính thức. | Nếu mã SHA-256 không khớp (dữ liệu bị lỗi ngoài tầm phát hiện của Checksum 16-bit), bên nhận xóa file tạm và gửi trả gói `ERROR (0xFF)` để hủy phiên. |
