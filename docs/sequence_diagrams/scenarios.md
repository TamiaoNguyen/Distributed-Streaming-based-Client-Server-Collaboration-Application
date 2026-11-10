# Diễn Giải Các Kịch Bản Tương Tác (Step-by-Step)

> **Điều hướng tài liệu:**
> - Sơ đồ: [`diagrams.md`](diagrams.md) · [`scenario_1.puml`](scenario_1.puml) · [`scenario_2.puml`](scenario_2.puml) · [`scenario_3.puml`](scenario_3.puml) · [`scenario_4.puml`](scenario_4.puml)
> - Đặc tả giao thức: [`../protocol_specification/specification.md`](../protocol_specification/specification.md)

Quy ước trong các ví dụ: Alice có `client_id = 1`, nên luồng chat broadcast của Alice là `0x00010001`, luồng DM với Bob là `0x00010002`, luồng file gửi Bob là `0x00010003`. Số trong ngoặc vuông `[nn]` là số bước trên sơ đồ.

---

## 1. Kịch Bản 1: Kết Nối, Đăng Nhập & Danh Sách Online

**Thành phần:** `core_client.py` (Alice), `connection_manager.py` + `auth_tracker.py` (Server), `core_client.py` (Bob đang online).

1. **Dò tìm Server (tùy chọn, chạy với `--discover`):** Alice bật `SO_BROADCAST` và gửi `PEER_DISCOVER` tới cổng `5002`. Server trả lời bằng `PEER_DISCOVER|ACK` (unicast) chứa IP và các cổng. Nếu không dùng `--discover`, Client lấy `SERVER_HOST` trong `config.py` hoặc tham số `--server`.
2. **Bắt tay (Step 2):** sau khi `connect()` TCP thành công, Server tạo một luồng riêng cho Alice. Alice gửi `HANDSHAKE_SYN` (stream 0, seq 0). Server dùng `TCPStreamBuffer` tách gói, kiểm tra magic và checksum, rồi trả `HANDSHAKE_ACK` (`flags = EOM|ACK`, `ack_num = 0`) kèm `session_id`.
3. **Đăng nhập (Step 3, 8):** Alice mở UDP socket ở cổng động, gửi `AUTH_REQ` với payload mã hóa AES-256-GCM gồm `username`, `password`, `client_udp_port`. Server giải mã, kiểm tra mật khẩu và tên chưa dùng, rồi lưu `(username, ip, tcp_sock, udp_port, last_seen)` vào `AuthTracker`.
   - Thành công: `AUTH_RES {"status": "OK", "client_id": 1, ...}`. Alice bật các luồng nền (Heartbeat, TCP reader, UDP reader + timer).
   - Thất bại: `AUTH_RES {"status": "FAIL", "reason": "USERNAME_TAKEN"}`, sau đó Server đóng TCP.
4. **Danh sách online:** Server đẩy `PEER_LIST` (mã hóa) qua TCP cho **mọi** Client. Bob thấy "alice vừa online".

**Trường hợp đặc biệt:** `HANDSHAKE_SYN` và `AUTH_REQ` đến dính nhau trong một lần `recv()` → `TCPStreamBuffer.extract_packets()` vẫn tách đúng hai gói.

---

## 2. Kịch Bản 2: Vòng Đời Tin Nhắn & Heartbeat

**Thành phần:** `messaging_service.py` + `reliable_udp.py` (Client), `stream_router.py` + `auth_tracker.py` + `connection_manager.py` (Server).

1. **Heartbeat:** mỗi 5 s, mỗi Client gửi `HEARTBEAT` (stream 0, payload rỗng) tới UDP `5001`. Server tra người gửi theo địa chỉ nguồn và cập nhật `last_seen`. Gói này không cần ACK, vì nếu mất một gói thì gói sau sẽ bù.
2. **Broadcast:**
   - Alice gửi `MSG_BROADCAST` trên luồng `0x00010001`, seq 0, `flags = EOM|ENC`.
   - **Chặng 1:** Server trả `PACKET_ACK(ack = 0)` cho Alice. Nếu ACK không về sau 0.5 s, Alice gửi lại với `flags = EOM|ENC|RET (0x0B)`.
   - **Chặng 2:** Server lấy danh sách online trừ Alice và gửi gói cho Bob và Charlie, mỗi người qua một phiên `ReliableUDP` riêng (Server→Bob, Server→Charlie), mỗi phiên có ACK và gửi lại riêng.
   - Bob kiểm tra checksum, giải mã AES-GCM và hiển thị `[Global][alice]: ...`.
3. **Unicast:** tương tự, nhưng Server giải mã payload để đọc `recipient` và chỉ gửi cho Bob. Nếu Bob không online, Server gửi `ERROR {"code": "PEER_NOT_FOUND"}` cho Alice qua TCP.
4. **Client rớt mạng (Step 7):**
   - Charlie mất Wi-Fi nên không còn `HEARTBEAT`. Luồng Reaper (quét mỗi 1 s) phát hiện `now − last_seen > 15 s`.
   - `ConnectionManager` đóng TCP của Charlie trong `try/except` (bỏ qua `BrokenPipeError`, `ConnectionResetError`), hủy các phiên `ReliableUDP` tới Charlie, rồi gửi `PEER_LIST` mới cho Alice và Bob.
   - Nếu tiến trình Charlie bị kill, hệ điều hành reset kết nối TCP ngay, nên Server phát hiện tức thì mà không cần chờ 15 s.

**Trùng lặp:** nếu tin nhắn đã tới nhưng ACK bị mất, bên gửi sẽ gửi lại. Bên nhận thấy `seq` đã nhận rồi thì ACK lại nhưng không hiển thị lần hai.

---

## 3. Kịch Bản 3: Vòng Đời Truyền File

**Thành phần:** `file_streamer.py`, `reliable_udp.py`, `congestion_control.py` ở cả hai Client; `stream_router.py` ở Server.

1. **Chuẩn bị:** file `report.pdf` 3000 B → `ceil(3000 / 1024) = 3` chunk (1024, 1024, 952 B). Alice tính SHA-256 và cấp luồng `S = 0x00010003`.
2. **`FILE_INIT` / `FILE_ACCEPT` `[03]–[17]`:** Alice gửi `FILE_INIT` (seq 0). Server ACK, ghi bảng định tuyến `S: alice → bob`, rồi chuyển tiếp cho Bob. Bob tạo file tạm `downloads/bob/report.pdf.part` và trả `FILE_ACCEPT {"accepted": true}` trên cùng luồng `S`, theo chiều ngược lại (seq 0 của chiều Bob→Alice). Server chuyển `FILE_ACCEPT` về cho Alice.
3. **Gửi chunk `[18]–[20]`:** `cwnd = 8` nên Alice gửi luôn cả 3 chunk:
   - seq 1: `flags = BIN|ENC (0x12)`, payload 1024 + 28 = 1052 B.
   - seq 2: **bị mất**.
   - seq 3: mảnh cuối, `flags = BIN|ENC|EOM (0x13)`, payload 952 + 28 = 980 B.
4. **ACK từng gói `[21]–[25]`:** Server ACK seq 1 và chuyển tiếp ngay. Seq 3 đến sớm nên Server ACK nhưng giữ lại trong bộ đệm. Alice xóa 1 và 3 khỏi `unacked`, chỉ còn seq 2.
5. **Gửi lại chọn lọc `[26]–[29]`:** sau 0.5 s, seq 2 hết hạn (lần gửi lại 1/5). CUBIC giảm `cwnd = max(2, 8 × 0.7) = 5`. Alice **chỉ gửi lại seq 2** với `flags = BIN|ENC|RET (0x1A)`. Server ACK, giao lần lượt 2 rồi 3, và chuyển tiếp cho Bob.
6. **Chặng Server → Bob `[30]–[34]`:** dùng cùng cơ chế. Bob ghi chunk theo thứ tự vào file tạm, thanh tiến độ tăng 33% → 66% → 100%.
7. **`FILE_END` `[35]–[45]`:** Alice gửi `FILE_END` (seq 4, kèm sha256). Bob tính SHA-256 file tạm:
   - Khớp: đổi tên `.part` thành `report.pdf`, trả `FILE_END|ACK {"status": "OK"}`. Server chuyển về cho Alice và UI Alice báo thành công.
   - Không khớp: xóa file tạm, trả `{"status": "SHA256_MISMATCH"}`.

**Lỗi khác:**
- Lỗi bit trong chunk → checksum hoặc tag GCM sai → gói bị bỏ, không ACK → bên gửi tự gửi lại.
- Một gói phải gửi lại quá `MAX_RETRIES = 5` lần (khoảng 3 s không có ACK) → hủy luồng `S`, báo lỗi lên UI, ứng dụng không bị treo.

---

## 4. Kịch Bản 4: Không Bị Head-of-Line Blocking

**Thành phần:** Server (bên gửi của chặng Server → Bob), `stream_multiplexer.py` của Bob.

1. **Luồng file F bị kẹt `[01]–[07]`:** chunk seq 5 của luồng F bị mất; seq 6 đến sớm nên được ACK và giữ trong bộ đệm của F. Chỉ luồng F phải chờ seq 5.
2. **Luồng tin nhắn M vẫn chạy `[08]–[12]`:** `MSG_UNICAST` trên luồng M đến sau. `StreamMultiplexer` đọc `stream_id` ở `header[4:8]` và đưa vào bộ đệm của M. Gói có seq 0 đúng là gói mà M đang chờ, nên được giao lên UI ngay.
3. **Luồng F phục hồi `[13]–[17]`:** hết 0.5 s, Server gửi lại seq 5 (cờ `RET`), Bob giao 5 rồi 6 cho `FileStreamer`.

**So sánh:** nếu mọi dữ liệu đi chung một hàng đợi có thứ tự (như một kết nối TCP duy nhất), tin nhắn ở bước 2 phải chờ seq 5. Tách luồng theo `stream_id` giới hạn ảnh hưởng của mất gói trong một luồng.
