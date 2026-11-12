# Sơ Đồ Tuần Tự (Sequence Diagrams)

> **Điều hướng tài liệu:**
> - Đặc tả giao thức: [`../protocol_specification/specification.md`](../protocol_specification/specification.md)
> - Máy trạng thái: [`../protocol_specification/state_diagrams.md`](../protocol_specification/state_diagrams.md)
> - Kiến trúc hệ thống: [`../system_architecture.md`](../system_architecture.md)

Đặc tả nộp bài yêu cầu sơ đồ thể hiện **vòng đời một tin nhắn** và **vòng đời một lần truyền file**: đó là sơ đồ 2 và 3. Sơ đồ 1 mô tả bước kết nối trước đó, sơ đồ 4 minh họa việc không bị HoL blocking.

Quy ước: Alice có `client_id = 1`, nên luồng chat broadcast của Alice là `0x00010001`, luồng DM với Bob là `0x00010002`, luồng file gửi Bob là `0x00010003`. Số trong ngoặc vuông `[nn]` là số bước trên sơ đồ.

| # | File PlantUML | Kênh | Nội dung |
| :---: | :--- | :---: | :--- |
| 1 | [`scenario_1.puml`](scenario_1.puml) | UDP `5002` + TCP `5000` | `PEER_DISCOVER` (tùy chọn), `HANDSHAKE_SYN/ACK`, `AUTH_REQ/RES`, `PEER_LIST` |
| 2 | [`scenario_2.puml`](scenario_2.puml) | UDP `5001` (+ TCP) | `HEARTBEAT`, `MSG_BROADCAST`, `MSG_UNICAST`, `PACKET_ACK`, Client rớt mạng → `PEER_LIST` |
| 3 | [`scenario_3.puml`](scenario_3.puml) | UDP `5001` | `FILE_INIT`, `FILE_ACCEPT`, `FILE_CHUNK` (mất seq 2, gửi lại cờ `RET`), `FILE_END` + SHA-256 |
| 4 | [`scenario_4.puml`](scenario_4.puml) | UDP `5001` | Luồng file bị mất gói, luồng tin nhắn vẫn được giao ngay |

---

## 1. Kết nối, đăng nhập & danh sách online

![Sơ đồ 1](scenario_1.jpg)

1. **Dò tìm Server (tùy chọn, `--discover`):** Alice gửi `PEER_DISCOVER` tới `<broadcast>:5002` (và `127.0.0.1:5002`). Server trả lời unicast `PEER_DISCOVER|ACK` chứa cổng TCP/UDP; Alice dùng địa chỉ nguồn của gói trả lời. Không dùng `--discover` thì lấy `--server` hoặc `SERVER_HOST` trong `config.py`.
2. **Bắt tay (Step 2):** sau `connect()` TCP, Server tạo một luồng riêng cho Alice. Alice gửi `HANDSHAKE_SYN` (stream 0, seq 0). Server tách gói bằng `TCPStreamBuffer`, kiểm tra magic và checksum, trả `HANDSHAKE_ACK` (`EOM|ACK`, `ack_num = 0`) kèm `session_id` và cổng UDP.
3. **Đăng nhập (Step 3, 8):** Alice mở UDP socket ở cổng động, gửi `AUTH_REQ` mã hóa AES-256-GCM (`username`, `password`, `client_udp_port`). Server kiểm tra `session_id`, mật khẩu, tên chưa dùng, rồi lưu `(username, client_id, ip, tcp_port, udp_port, last_seen)` vào `PeerRegistry`.
   - Thành công: `AUTH_RES {"status": "OK", "client_id": 1, ...}`; Alice bật luồng TCP reader, Heartbeat và `ReliableEndpoint` (luồng nhận UDP + timer).
   - Thất bại: `AUTH_RES {"status": "FAIL", "reason": "USERNAME_TAKEN"}` rồi Server đóng TCP.
4. **Danh sách online:** Server đẩy `PEER_LIST` (mã hóa) qua TCP cho **mọi** Client.

*Đặc biệt:* `HANDSHAKE_SYN` và `AUTH_REQ` dính nhau trong một lần `recv()` vẫn được `TCPStreamBuffer` tách đúng hai gói.

## 2. Vòng đời tin nhắn (broadcast / unicast) và heartbeat

![Sơ đồ 2](scenario_2.jpg)

1. **Heartbeat:** mỗi 5 s mỗi Client gửi `HEARTBEAT` (stream 0, payload rỗng, **không ACK**) tới UDP `5001`; Server tra người gửi theo địa chỉ nguồn và cập nhật `last_seen`.
2. **Broadcast:** Alice gửi `MSG_BROADCAST` trên luồng `0x00010001`, seq 0, `EOM|ENC`.
   - **Chặng 1:** Server trả `PACKET_ACK(ack = 0)`. Không có ACK sau 0.5 s thì Alice gửi lại với `EOM|ENC|RET (0x0B)`.
   - **Chặng 2:** Server kiểm tra `sender` khớp địa chỉ nguồn, rồi gửi gói (payload mã hóa giữ nguyên) cho từng người online trừ Alice, mỗi người một phiên tin cậy riêng với `seq_num` riêng.
   - Bob giải mã và hiển thị `[alice -> mọi người] ...`.
3. **Unicast:** như trên nhưng Server đọc `recipient` và chỉ gửi cho Bob. Bob không online thì Server gửi `ERROR {"code": "PEER_NOT_FOUND"}` cho Alice qua TCP.
4. **Client rớt mạng (Step 7):** Charlie mất Wi-Fi nên không còn `HEARTBEAT`; Reaper (quét mỗi 1 s) thấy `now − last_seen > 15 s`, đóng TCP của Charlie, hủy trạng thái UDP tới Charlie, gửi `PEER_LIST` mới. Nếu tiến trình Charlie bị kill thì TCP bị reset nên Server phát hiện ngay, không cần chờ 15 s.

*Trùng lặp:* tin nhắn đã tới nhưng ACK bị mất thì bên gửi gửi lại; bên nhận thấy `seq` đã nhận nên ACK lại nhưng không hiển thị lần hai.

## 3. Vòng đời truyền file

![Sơ đồ 3](scenario_3.jpg)

1. **Chuẩn bị:** `report.pdf` 3000 B → `ceil(3000 / 1024) = 3` chunk (1024, 1024, 952 B). Alice tính SHA-256 và cấp luồng `S = 0x00010003`.
2. **`FILE_INIT` / `FILE_ACCEPT` `[03]–[17]`:** Alice gửi `FILE_INIT` (seq 0). Server ACK, ghi bảng định tuyến 2 chiều `(Alice, S) → bob`, `(Bob, S) → alice`, chuyển tiếp cho Bob. Bob tạo file tạm `downloads/bob/.00010003.part`, trả `FILE_ACCEPT {"accepted": true}` trên cùng luồng `S` theo chiều ngược lại (seq 0 của chiều Bob → Alice).
3. **Gửi chunk `[18]–[20]`:** `cwnd = 8` nên Alice gửi luôn 3 chunk: seq 1 (`BIN|ENC = 0x12`, payload 1052 B), seq 2 **bị mất**, seq 3 (mảnh cuối, `BIN|ENC|EOM = 0x13`, 980 B).
4. **ACK từng gói `[21]–[25]`:** Server ACK seq 1 và chuyển tiếp ngay; seq 3 đến sớm nên được ACK nhưng giữ trong bộ đệm. Alice chỉ còn seq 2 trong `unacked`.
5. **Gửi lại chọn lọc `[26]–[29]`:** chỉ 1 gói phía sau được ACK, chưa đủ 3 để Fast Retransmit, nên chờ timeout 0.5 s. CUBIC giảm `cwnd = max(4, 8 × 0.7) = 5`; Alice **chỉ gửi lại seq 2** (`BIN|ENC|RET = 0x1A`). Server giao 2 rồi 3 và chuyển tiếp cho Bob.
6. **Chặng Server → Bob `[30]–[34]`:** cùng cơ chế; Bob ghi chunk theo thứ tự và băm SHA-256 dần, thanh tiến độ 33% → 66% → 100%.
7. **`FILE_END` `[35]–[45]`:** Alice gửi `FILE_END` (seq 4, kèm sha256). Bob so khớp số mảnh, số byte, SHA-256:
   - Khớp: đổi tên file tạm thành `report.pdf` (trùng tên thì `report (1).pdf`), trả `FILE_END|ACK {"status": "OK"}`; Server chuyển về Alice.
   - Không khớp: xóa file tạm, trả `{"status": "SHA256_MISMATCH"}`.

*Lỗi khác:* lỗi bit → checksum/tag GCM sai → bỏ gói, không ACK → bên gửi tự gửi lại. Quá `MAX_RETRIES = 5` lần → hủy luồng `S`, báo lỗi lên UI. Một bên rời phòng giữa chừng → Server gửi `ERROR TRANSFER_ABORTED` cho bên còn lại, file tạm bị xóa.

## 4. Không bị Head-of-Line blocking

![Sơ đồ 4](scenario_4.jpg)

1. **Luồng file F kẹt `[01]–[07]`:** trên chặng Server → Bob, chunk seq 5 của F bị mất; seq 6 đến sớm nên được ACK và giữ trong bộ đệm của F.
2. **Luồng tin nhắn M vẫn chạy `[08]–[12]`:** `MSG_UNICAST` trên M đến sau. `StreamMultiplexer` đọc `stream_id` (header byte 4–7) và đưa vào bộ đệm của M; đó đúng là seq M đang chờ nên được giao lên UI ngay.
3. **Luồng F phục hồi `[13]–[17]`:** hết 0.5 s, Server gửi lại seq 5 (cờ `RET`), Bob giao 5 rồi 6 cho `FileTransferManager`.

*So sánh:* nếu mọi dữ liệu đi chung một hàng đợi có thứ tự (như một kết nối TCP), tin nhắn ở bước 2 phải chờ seq 5.
