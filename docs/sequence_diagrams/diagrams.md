# Danh Mục Sơ Đồ Tuần Tự (Sequence Diagrams)

> **Điều hướng tài liệu:**
> - Diễn giải từng bước: [`scenarios.md`](scenarios.md)
> - Đặc tả giao thức: [`../protocol_specification/specification.md`](../protocol_specification/specification.md)
> - Máy trạng thái: [`../protocol_specification/state_diagrams.md`](../protocol_specification/state_diagrams.md)
> - Kiến trúc hệ thống: [`../system_architecture.md`](../system_architecture.md)

Đặc tả nộp bài yêu cầu sơ đồ thể hiện **vòng đời một tin nhắn** và **vòng đời một lần truyền file**. Sơ đồ 2 và 3 đáp ứng trực tiếp yêu cầu này; sơ đồ 1 mô tả bước kết nối trước đó, sơ đồ 4 minh họa việc không bị HoL blocking.

| # | File PlantUML | Kênh | Nội dung |
| :---: | :--- | :---: | :--- |
| 1 | [`scenario_1.puml`](scenario_1.puml) | UDP `5002` + TCP `5000` | `PEER_DISCOVER` (tùy chọn), `HANDSHAKE_SYN/ACK`, `AUTH_REQ/RES`, `PEER_LIST` |
| 2 | [`scenario_2.puml`](scenario_2.puml) | UDP `5001` (+ TCP) | `HEARTBEAT`, `MSG_BROADCAST`, `MSG_UNICAST`, `PACKET_ACK`, Client rớt mạng → `PEER_LIST` |
| 3 | [`scenario_3.puml`](scenario_3.puml) | UDP `5001` | `FILE_INIT`, `FILE_ACCEPT`, `FILE_CHUNK` (mất gói seq 2, gửi lại cờ `RET`), `FILE_END` + SHA-256 |
| 4 | [`scenario_4.puml`](scenario_4.puml) | UDP `5001` | Luồng file bị mất gói, luồng tin nhắn vẫn được giao ngay |

---

## 1. Kết nối, đăng nhập & danh sách online

[`scenario_1.puml`](scenario_1.puml) · [Diễn giải](scenarios.md#1-kịch-bản-1-kết-nối-đăng-nhập--danh-sách-online)

![Sơ đồ 1](scenario_1.jpg)

1. *(Tùy chọn)* Client broadcast `PEER_DISCOVER` tới cổng `5002`; Server trả lời địa chỉ của mình.
2. Bắt tay `HANDSHAKE_SYN` → `HANDSHAKE_ACK` trên TCP `5000` (Step 2).
3. `AUTH_REQ` mã hóa AES → Server kiểm tra mật khẩu và trùng tên → `AUTH_RES` cấp `client_id` (Step 3).
4. Server đẩy `PEER_LIST` mới cho mọi Client qua TCP.

## 2. Vòng đời tin nhắn (broadcast / unicast) và heartbeat

[`scenario_2.puml`](scenario_2.puml) · [Diễn giải](scenarios.md#2-kịch-bản-2-vòng-đời-tin-nhắn--heartbeat)

![Sơ đồ 2](scenario_2.jpg)

1. Mỗi Client gửi `HEARTBEAT` mỗi 5 s (không cần ACK).
2. `MSG_BROADCAST`: Alice → Server (ACK chặng 1) → Server gửi tiếp cho từng người (mỗi chặng tự ACK).
3. `MSG_UNICAST`: Server giải mã để đọc `recipient` rồi chuyển tiếp; nếu người nhận offline thì báo `ERROR PEER_NOT_FOUND` qua TCP.
4. Charlie mất mạng: Reaper phát hiện quá 15 s → xóa Charlie → `PEER_LIST` mới.

## 3. Vòng đời truyền file

[`scenario_3.puml`](scenario_3.puml) · [Diễn giải](scenarios.md#3-kịch-bản-3-vòng-đời-truyền-file)

![Sơ đồ 3](scenario_3.jpg)

1. `FILE_INIT` → Server ghi bảng định tuyến `stream → người nhận` → Bob trả `FILE_ACCEPT`.
2. File 3000 B được cắt thành 3 chunk (1024 + 1024 + 952 B). Chunk seq 2 bị mất trên chặng Alice → Server.
3. Server ACK riêng seq 1 và seq 3, giữ seq 3 trong bộ đệm. Hết 0.5 s, Alice chỉ gửi lại seq 2 (`BIN|ENC|RET = 0x1A`) và giảm `cwnd` từ 8 xuống 5.
4. `FILE_END` → Bob kiểm tra SHA-256 → trả `FILE_END|ACK {"status": "OK"}`.

## 4. Không bị Head-of-Line blocking

[`scenario_4.puml`](scenario_4.puml) · [Diễn giải](scenarios.md#4-kịch-bản-4-không-bị-head-of-line-blocking)

![Sơ đồ 4](scenario_4.jpg)

1. Trên chặng Server → Bob, chunk seq 5 của luồng file bị mất; seq 6 được giữ trong bộ đệm của luồng file.
2. Tin nhắn trên luồng DM (một `stream_id` khác) đến sau vẫn được giao lên UI ngay.
3. Hết 0.5 s, seq 5 được gửi lại và luồng file tiếp tục.

> Ảnh `.jpg` được sinh từ các file `.puml` tương ứng. Hãy sinh lại ảnh sau khi sửa `.puml`.
