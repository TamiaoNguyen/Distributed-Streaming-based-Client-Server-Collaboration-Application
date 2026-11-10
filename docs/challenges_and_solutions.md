# Thách Thức & Giải Pháp (Challenges & Solutions)

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application (BTL1)
**Giao thức:** TCP điều khiển (`:5000`) + UDP dữ liệu có độ tin cậy, ghép kênh theo luồng (`:5001`)

---

## 1. Mất gói, sai thứ tự và phân mảnh IP trên UDP
**Vấn đề.** UDP không đảm bảo gói tới nơi hay đúng thứ tự. Nếu một datagram lớn hơn MTU, tầng IP sẽ cắt nó thành nhiều mảnh; chỉ cần mất một mảnh là mất cả datagram.

**Giải pháp.**
- Giới hạn payload UDP ở `1200 B`, nên gói IP lớn nhất là `1248 B`, nhỏ hơn MTU của Ethernet và VPN. File được cắt theo `1024 B` (cộng 28 B overhead AES-GCM).
- Mỗi luồng có `seq_num` riêng. Bên nhận ACK **từng gói** và giữ gói đến sớm trong bộ đệm. Bên gửi chỉ gửi lại gói quá `0.5 s` chưa có ACK (cờ `RET`), tối đa `5` lần (Selective Repeat).
- Phát hiện lỗi bằng checksum 16-bit cho mỗi gói, tag AES-GCM cho payload mã hóa và SHA-256 cho toàn file.
- Kiểm thử bằng `SIMULATED_LOSS_RATE` (cố ý bỏ một tỷ lệ gói khi gửi) để chứng minh cơ chế gửi lại hoạt động.

## 2. Head-of-Line blocking giữa file và chat
**Vấn đề.** Nếu mọi dữ liệu đi chung một hàng đợi có thứ tự, một chunk file bị mất sẽ chặn cả các tin nhắn đến sau cho tới khi chunk đó được gửi lại.

**Giải pháp.** Ghép kênh theo `stream_id` (tham khảo cách làm của QUIC): mỗi file và mỗi cuộc hội thoại là một luồng riêng, có bộ đệm và cửa sổ riêng. Mất gói chỉ làm chậm luồng chứa gói đó. `stream_id = (client_id << 16) | n` giúp các luồng của những Client khác nhau không trùng số khi Server chuyển tiếp.

## 3. Dính gói / cắt gói trên TCP
**Vấn đề.** TCP là dòng byte: một lần `recv(4096)` có thể chứa nửa gói hoặc nhiều gói dính nhau (ví dụ `HANDSHAKE_SYN` và `AUTH_REQ`, hoặc `PEER_LIST` dài).

**Giải pháp.** `TCPStreamBuffer` tích lũy byte, đọc trước `payload_len` ở offset 16 và chỉ cắt khi đủ `20 + payload_len` byte. Nếu gặp dữ liệu hỏng, các gói hợp lệ đứng trước vẫn được giữ lại và kết nối được đóng an toàn (không đoán mò ranh giới gói). Có unit test cho cả trường hợp dính gói và trường hợp nhận từng byte một.

## 4. Đa luồng, deadlock và Client thoát đột ngột
**Vấn đề.** Server phục vụ 10–20 Client với nhiều luồng cùng sửa bảng online và bộ đệm gửi. Một Client bị kill hoặc mất mạng có thể khiến Server gặp `BrokenPipeError` / `ConnectionResetError` hoặc giữ lại phiên "ma".

**Giải pháp.**
- Mỗi Client một luồng TCP. Dữ liệu chung được bảo vệ bằng `threading.Lock`, và không gửi/nhận socket khi đang giữ khóa (chỉ sao chép danh sách rồi gửi bên ngoài khóa). UI giao tiếp với tầng mạng qua `queue.Queue`.
- Hai cách phát hiện Client chết: (1) TCP bị đóng/reset → phát hiện ngay; (2) không có `HEARTBEAT` quá `15 s` → luồng Reaper loại bỏ. Sau đó Server đẩy `PEER_LIST` mới.
- Mọi thao tác socket nằm trong `try/except` (`error_handler.py`), nên lỗi của một Client chỉ đóng phiên của Client đó.

---

| Thách thức | Giải pháp | Tham số |
| :--- | :--- | :--- |
| Mất gói / phân mảnh UDP | Payload ≤ 1200 B, ACK từng gói, chỉ gửi lại gói thiếu, CUBIC | `0.5 s`, `5 lần`, `cwnd 8 → 64` |
| HoL blocking | Ghép kênh theo `stream_id` | 1 luồng / file, 1 luồng / hội thoại |
| Dính gói TCP | `TCPStreamBuffer` | đọc `payload_len` tại offset 16 |
| Đa luồng & rớt kết nối | Lock, queue, heartbeat, try/except | `5 s` / `15 s` |
