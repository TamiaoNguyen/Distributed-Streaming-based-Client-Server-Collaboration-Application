# Thách Thức & Giải Pháp (Challenges & Solutions)

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application (BTL1) · TCP điều khiển `:5000` + UDP dữ liệu tin cậy, ghép kênh theo luồng `:5001`

## 1. Mất gói, sai thứ tự, phân mảnh IP trên UDP
**Vấn đề.** UDP không đảm bảo gói tới nơi hay đúng thứ tự; datagram lớn hơn MTU bị IP cắt mảnh, mất một mảnh là mất cả gói.
**Giải pháp.** Payload ≤ `1200 B` (gói IP ≤ `1248 B` < MTU Ethernet/VPN), file cắt theo `1024 B` (+28 B AES-GCM). Mỗi luồng có `seq_num` riêng; bên nhận ACK **từng gói**, giữ gói đến sớm; bên gửi chỉ gửi lại gói thiếu (cờ `RET`, tối đa 5 lần — Selective Repeat). Lỗi bit bị phát hiện bởi checksum 16-bit, tag GCM và SHA-256 toàn file. Kiểm chứng bằng `--loss-rate` (cố ý bỏ gói khi gửi).

## 2. Thông lượng sụp khi mạng mất gói
**Vấn đề.** Bản đầu chỉ dùng timeout `0.5 s` + CUBIC thuần. Với 5 % mất gói, `cwnd` kẹt ở 2 và chỉ còn 37 gói/s (file 1 MB mất ~27 s): CUBIC hồi cửa sổ theo giây (`K ≈ 3.6 s`) trong khi cứ 0.5 s lại mất gói, và cửa sổ 2 gói thì lần mất nào cũng phải chờ đủ timeout.
**Giải pháp.** (1) **Fast Retransmit**: đã có 3 gói phía sau được ACK thì gửi lại gói thiếu ngay; (2) **vùng thân thiện TCP** của CUBIC (RFC 8312): `cwnd = max(W_cubic, W_tcp)`, `W_tcp` +1 gói mỗi RTT; (3) sàn `cwnd = 4` để luôn đủ ACK cho Fast Retransmit.

| Mất gói mỗi chiều (1000 gói × 1000 B, localhost) | Trước | Sau |
| :---: | :---: | :---: |
| 5 % | 37 gói/s | ~860 gói/s |
| 10 % | 13 gói/s | ~200–300 gói/s |

## 3. Head-of-Line blocking giữa file và chat
**Vấn đề.** Nếu mọi dữ liệu chung một hàng đợi có thứ tự, một chunk file mất sẽ chặn cả tin nhắn đến sau.
**Giải pháp.** Ghép kênh theo `stream_id` (như QUIC): mỗi file, mỗi cuộc hội thoại là một luồng có bộ đệm và cửa sổ riêng, nên mất gói chỉ làm chậm luồng chứa nó. `stream_id = (client_id << 16) | n` để luồng của các Client không trùng khi Server chuyển tiếp. Test: tin nhắn gửi giữa lúc truyền file 1 MB vẫn đến trước khi file xong.

## 4. Dính gói / cắt gói trên TCP
**Vấn đề.** Một lần `recv(4096)` có thể chứa nửa gói hoặc nhiều gói dính nhau (ví dụ `HANDSHAKE_SYN` + `AUTH_REQ`).
**Giải pháp.** `TCPStreamBuffer` tích lũy byte, đọc `payload_len` ở offset 16, chỉ cắt khi đủ `20 + payload_len` byte; gặp dữ liệu hỏng thì giữ các gói hợp lệ đứng trước rồi đóng kết nối. Có test dính gói và nhận từng byte một.

## 5. Đa luồng, deadlock, Client thoát đột ngột
**Vấn đề.** Server phục vụ 10–20 Client với nhiều luồng cùng sửa bảng online và bộ đệm gửi; Client bị kill hoặc mất mạng gây `BrokenPipeError` / `ConnectionResetError` hoặc phiên "ma".
**Giải pháp.** Thread-per-client; dữ liệu chung có `Lock`/`RLock`, không bao giờ chờ hay gọi callback khi giữ khóa. `ReliableEndpoint.send()` không chặn (gói xếp hàng chờ cửa sổ) nên Server chuyển tiếp ngay trên luồng nhận UDP mà không deadlock. Client chết bị phát hiện qua TCP đóng/reset (ngay lập tức) hoặc quá `15 s` không có `HEARTBEAT` (luồng Reaper); phiên truyền file dở dang bị hủy và báo cho bên còn lại. Mọi luồng bắt ngoại lệ ở vòng ngoài cùng nên lỗi của một Client không làm sập Server (test với 15 Client đồng thời).
