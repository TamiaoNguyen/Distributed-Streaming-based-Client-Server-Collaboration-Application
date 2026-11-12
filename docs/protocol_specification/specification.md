# Đặc Tả Giao Thức Tầng Ứng Dụng (Application Layer Protocol Specification)

> **Điều hướng tài liệu:**
> - Sơ đồ máy trạng thái: [`state_diagrams.md`](state_diagrams.md) ([`state_diagram_1.puml`](state_diagram_1.puml), [`state_diagram_2.puml`](state_diagram_2.puml))
> - Sơ đồ tuần tự: [`../sequence_diagrams/diagrams.md`](../sequence_diagrams/diagrams.md) (kèm diễn giải từng bước)
> - Kiến trúc hệ thống: [`../system_architecture.md`](../system_architecture.md)

Tài liệu này định nghĩa cấu trúc gói tin nhị phân, các loại bản tin, cờ điều khiển và các quy tắc truyền tin cậy trên UDP. Cài đặt tương ứng nằm trong [`protocol/packet.py`](../../protocol/packet.py) và các hằng số trong [`config.py`](../../config.py).

---

## 0. Các Quyết Định Thiết Kế Chính

| # | Quyết định | Lý do (đối chiếu đặc tả) |
| :---: | :--- | :--- |
| 1 | **TCP `:5000`** cho kênh điều khiển (handshake, đăng nhập, danh sách người dùng, ngắt kết nối, báo lỗi). | Step 2 yêu cầu bắt tay TCP và nhận phản hồi; dữ liệu điều khiển ít nhưng phải đến đủ và đúng thứ tự. |
| 2 | **UDP `:5001`** cho toàn bộ dữ liệu: tin nhắn, file, heartbeat, ACK. | Đặc tả yêu cầu giao thức "over UDP streaming", có sequencing, sliding window, retransmission, congestion control và không bị HoL blocking. |
| 3 | **UDP `:5002`** (tùy chọn) để Client broadcast dò tìm Server trong LAN. | Đặc tả: "UDP for heartbeat/discovery broadcasts". |
| 4 | **Mô hình Client–Server có relay:** mọi dữ liệu đi qua Server; Server chuyển tiếp (broadcast/unicast). Không kết nối P2P trực tiếp. | Step 5: "server broadcast or forward them to the correct recipient". |
| 5 | **Độ tin cậy theo từng chặng (hop-by-hop):** chặng Client→Server và Server→Client là hai phiên `ReliableUDP` độc lập. Server ACK cho bên gửi, rồi tự gửi tin cậy tới từng người nhận. | Đơn giản, áp dụng được cho cả broadcast (1 người gửi → N người nhận). |
| 6 | **Ghép kênh theo `stream_id`:** mỗi cuộc hội thoại / mỗi file là một luồng riêng có không gian `seq_num`, cửa sổ trượt và bộ đệm riêng. | Loại bỏ HoL blocking giữa luồng file và luồng chat. |
| 7 | **Mã hóa AES-256-GCM** với khóa chia sẻ trước (PSK) trong `config.AES_KEY`, dùng thư viện `cryptography`. | Step 8: "encrypt the data payloads using a standard cryptographic library". |

---

## 1. Cấu Trúc Header 20 Bytes

Mọi gói tin trên cả TCP và UDP có cùng một header **Big-Endian (Network Byte Order)** dài 20 bytes:

```python
HEADER_FORMAT = "!2sBBIIIHH"
HEADER_SIZE   = struct.calcsize(HEADER_FORMAT)  # 20 bytes
MAGIC_BYTES   = b"NS"                           # 0x4E53
```

### 1.1. Sơ đồ bit

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        Magic ('N','S')        |   msg_type    |     flags     |  Bytes 0..3
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      stream_id (uint32)                       |  Bytes 4..7
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       seq_num (uint32)                        |  Bytes 8..11
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       ack_num (uint32)                        |  Bytes 12..15
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      payload_len (uint16)     |       checksum (uint16)       |  Bytes 16..19
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/                    payload (0..payload_len)                   /  Bytes 20..
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 1.2. Ý nghĩa các trường

| Trường | Offset | Kiểu | Mô tả |
| :--- | :---: | :---: | :--- |
| `magic` | 0..1 | `2s` | Luôn là `b"NS"`. Sai magic → gói bị loại (`PacketError`). Trên TCP, sai magic nghĩa là luồng byte đã mất đồng bộ → đóng kết nối. |
| `msg_type` | 2 | `uint8` | Loại bản tin (Mục 3). Giá trị lạ → gói bị loại. |
| `flags` | 3 | `uint8` | Bitmask các cờ (Mục 2). |
| `stream_id` | 4..7 | `uint32` | Định danh luồng logic. `0` = luồng điều khiển (mọi gói TCP và `HEARTBEAT`). Các luồng dữ liệu xem Mục 5.2. |
| `seq_num` | 8..11 | `uint32` | Số thứ tự tăng đơn điệu **trong một luồng, theo một chiều**, bắt đầu từ `0`. |
| `ack_num` | 12..15 | `uint32` | Có nghĩa khi bật cờ `ACK`: số thứ tự của gói được xác nhận (hoặc của request được trả lời trên TCP). |
| `payload_len` | 16..17 | `uint16` | Số byte payload. Trên UDP: `≤ MAX_UDP_PAYLOAD = 1200`. Trên TCP: `≤ 65535`. |
| `checksum` | 18..19 | `uint16` | Internet Checksum 16-bit (RFC 1071) tính trên header (với `checksum = 0`) + payload. |

### 1.3. Giới hạn kích thước (tránh phân mảnh IP)

| Thành phần | Kích thước |
| :--- | :---: |
| Header ứng dụng | 20 B |
| Payload UDP tối đa (`MAX_UDP_PAYLOAD`) | 1200 B |
| UDP header + IPv4 header | 8 B + 20 B |
| **Gói IP lớn nhất** | **1248 B < 1280 B** |

1248 B nhỏ hơn MTU Ethernet (1500 B) và cả MTU thường gặp của VPN (~1400 B), nên datagram không bị phân mảnh IP.
Dữ liệu file được cắt theo `FILE_CHUNK_SIZE = 1024` B; sau khi mã hóa AES-GCM (+28 B) mỗi payload dài 1052 B, nằm trong giới hạn 1200 B.

---

## 2. Cờ Điều Khiển `PacketFlag`

```text
  Bit 7   Bit 6   Bit 5   Bit 4   Bit 3   Bit 2   Bit 1   Bit 0
+-------+-------+-------+-------+-------+-------+-------+-------+
|  RSV  |  RSV  |  RSV  |  BIN  |  RET  |  ACK  |  ENC  |  EOM  |
+-------+-------+-------+-------+-------+-------+-------+-------+
```

| Cờ | Giá trị | Ý nghĩa |
| :--- | :---: | :--- |
| `NONE` | `0x00` | Không có cờ nào. |
| `EOM` | `0x01` | **End-of-Message:** gói kết thúc một thông điệp. Mỗi tin nhắn nằm gọn trong 1 gói nên luôn có `EOM`; với file, chỉ mảnh `FILE_CHUNK` cuối cùng có `EOM`. |
| `ENC` | `0x02` | Payload đã được mã hóa AES-256-GCM (Mục 6). |
| `ACK` | `0x04` | `ack_num` có hiệu lực, hoặc gói là **phản hồi** cho một request cùng loại (ví dụ `PEER_DISCOVER\|ACK`, `FILE_END\|ACK`). |
| `RET` | `0x08` | Gói được gửi lại do hết thời gian chờ. Dùng để thống kê số lần truyền lại (hiển thị trên UI) và ghi log. |
| `BIN` | `0x10` | Payload là dữ liệu nhị phân thô (chỉ dùng cho `FILE_CHUNK`). |
| `RSV` | `0x20..0x80` | Dự trữ, luôn bằng 0. |

Ví dụ tổ hợp: `FILE_CHUNK` thường = `BIN|ENC = 0x12`; mảnh cuối = `BIN|ENC|EOM = 0x13`; mảnh gửi lại = `BIN|ENC|RET = 0x1A`; tin nhắn gửi lại = `EOM|ENC|RET = 0x0B`.

---

## 3. Danh Mục 16 Loại Bản Tin `MessageType`

| Nhóm | Tên | Mã | Kênh | Hướng | Cờ điển hình | Mục đích |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| Bắt tay & xác thực | `HANDSHAKE_SYN` | `0x01` | TCP | C → S | `EOM` | Mở phiên, gửi phiên bản giao thức. |
| | `HANDSHAKE_ACK` | `0x02` | TCP | S → C | `EOM\|ACK` | Server xác nhận, cấp `session_id` (Step 2). |
| | `AUTH_REQ` | `0x03` | TCP | C → S | `EOM\|ENC` | Đăng nhập: `username`, `password`, `client_udp_port`. |
| | `AUTH_RES` | `0x04` | TCP | S → C | `EOM\|ENC\|ACK` | Kết quả `OK`/`FAIL`, cấp `client_id` và tham số phiên. |
| | `DISCONNECT` | `0x05` | TCP | C ↔ S | `EOM` | Ngắt kết nối chủ động (payload rỗng). |
| Khám phá & duy trì | `PEER_DISCOVER` | `0x10` | UDP `:5002` | C → broadcast; S → C | `EOM` / `EOM\|ACK` | Client dò Server trong LAN; Server trả lời cùng loại kèm cờ `ACK`. |
| | `PEER_LIST` | `0x11` | TCP | S → C | `EOM\|ENC` | Danh sách người dùng online; đẩy mỗi khi có người vào/ra. |
| | `HEARTBEAT` | `0x12` | UDP `:5001` | C → S | `NONE` | Giữ phiên, gửi mỗi 5 s, payload rỗng, **không cần ACK**. |
| Nhắn tin | `MSG_BROADCAST` | `0x20` | UDP `:5001` | C → S → mọi người | `EOM\|ENC` | Chat toàn cục. |
| | `MSG_UNICAST` | `0x21` | UDP `:5001` | C → S → 1 người | `EOM\|ENC` | Tin nhắn riêng. |
| Truyền file | `FILE_INIT` | `0x30` | UDP `:5001` | Gửi → S → Nhận | `EOM\|ENC` | Metadata file, mở luồng file. |
| | `FILE_ACCEPT` | `0x31` | UDP `:5001` | Nhận → S → Gửi | `EOM\|ENC` | Đồng ý / từ chối nhận file. |
| | `FILE_CHUNK` | `0x32` | UDP `:5001` | Gửi → S → Nhận | `BIN\|ENC` (+`EOM` ở mảnh cuối) | Một mảnh dữ liệu file. |
| | `FILE_END` | `0x33` | UDP `:5001` | Gửi → Nhận; Nhận → Gửi (`ACK`) | `EOM\|ENC` / `EOM\|ENC\|ACK` | Kết thúc file kèm SHA-256; bên nhận trả lời kết quả kiểm tra. |
| Điều khiển | `PACKET_ACK` | `0x40` | UDP `:5001` | Nhận → Gửi (mỗi chặng) | `ACK` | Xác nhận đúng một gói `(stream_id, ack_num)`; payload rỗng. |
| | `ERROR` | `0xFF` | TCP | S → C | `EOM\|ENC` | Báo lỗi: người nhận không tồn tại, gửi thất bại, request sai. |

**Quy tắc mã hóa:** mọi payload khác rỗng đều được mã hóa (`ENC`), **trừ** `HANDSHAKE_SYN`, `HANDSHAKE_ACK` và `PEER_DISCOVER` (diễn ra trước khi đăng nhập, không chứa dữ liệu nhạy cảm).

---

## 4. Payload Schema (JSON UTF-8, trước khi mã hóa)

### 4.1. Bắt tay, xác thực & khám phá

```jsonc
// HANDSHAKE_SYN (stream 0, seq 0)
{"protocol_version": "1.0"}

// HANDSHAKE_ACK (stream 0, ack_num 0)
{"status": "OK", "session_id": "9f8a7b6c", "udp_stream_port": 5001}

// AUTH_REQ (stream 0, seq 1) - ENC
{"session_id": "9f8a7b6c", "username": "alice", "password": "mmt2026", "client_udp_port": 54321}

// AUTH_RES (stream 0, ack_num 1) - ENC
{"status": "OK", "client_id": 1, "heartbeat_interval": 5.0, "client_timeout": 15.0, "max_window_size": 64}
// hoặc khi thất bại (Server đóng TCP ngay sau đó):
{"status": "FAIL", "reason": "USERNAME_TAKEN"}      // hoặc "WRONG_PASSWORD", "INVALID_USERNAME"

// PEER_LIST (stream 0) - ENC
{"peers": [{"username": "alice", "ip": "192.168.1.10", "udp_port": 54321},
           {"username": "bob",   "ip": "192.168.1.11", "udp_port": 54322}]}

// PEER_DISCOVER (Client broadcast tới <broadcast>:5002)
{"protocol_version": "1.0"}
// PEER_DISCOVER | ACK (Server trả lời unicast)
{"server_host": "192.168.1.5", "tcp_control_port": 5000, "udp_stream_port": 5001}
```

`HEARTBEAT`, `DISCONNECT`, `PACKET_ACK` có payload rỗng. Server nhận diện người gửi `HEARTBEAT` qua địa chỉ nguồn `(ip, udp_port)` đã đăng ký khi `AUTH_REQ`.

### 4.2. Tin nhắn

```jsonc
// MSG_BROADCAST / MSG_UNICAST - ENC
{"sender": "alice", "recipient": "bob", "content": "Chào Bob!", "timestamp": 1731128412.45}
```

- Với `MSG_BROADCAST`, `recipient = "ALL"`.
- Server kiểm tra `sender` khớp với địa chỉ UDP nguồn (chống giả mạo tên).
- Một tin nhắn phải nằm gọn trong một gói (payload sau mã hóa ≤ 1200 B, tức nội dung khoảng ≤ 1000 byte UTF-8). Client từ chối tin nhắn dài hơn.

### 4.3. Truyền file

```jsonc
// FILE_INIT (stream S, seq 0) - ENC
{"sender": "alice", "recipient": "bob", "filename": "report.pdf",
 "filesize": 3000, "chunk_size": 1024, "total_chunks": 3,
 "sha256": "a94f...e1"}

// FILE_ACCEPT (stream S, chiều ngược lại, seq 0) - ENC
{"accepted": true}                         // hoặc {"accepted": false, "reason": "DISK_ERROR"}

// FILE_CHUNK (stream S, seq 1..N) - BIN|ENC, payload = AES-GCM(1024 byte dữ liệu file)

// FILE_END (stream S, seq N+1) - ENC
{"total_chunks": 3, "sha256": "a94f...e1"}

// FILE_END | ACK (stream S, chiều ngược lại, seq 1) - ENC : kết quả kiểm tra của bên nhận
{"status": "OK"}                           // hoặc {"status": "SHA256_MISMATCH"}
```

### 4.4. Báo lỗi

```jsonc
// ERROR (TCP, stream 0) - ENC
{"code": "PEER_NOT_FOUND", "stream_id": 65538, "message": "Người dùng 'carol' không online"}
```

| `code` | Khi nào |
| :--- | :--- |
| `PEER_NOT_FOUND` | Unicast / gửi file tới người không online. |
| `DELIVERY_FAILED` | Server gửi tới người nhận quá `MAX_RETRIES` mà không có ACK. |
| `BAD_REQUEST` | Payload không đọc được, trường `sender` không khớp người gửi (giả mạo), hoặc gói đến khi chưa đăng nhập. |
| `TRANSFER_ABORTED` | Một bên của phiên truyền file rời phòng; Server báo cho bên còn lại (kèm `stream_id` của luồng file). |

---

## 5. Truyền Tin Cậy Trên UDP

### 5.1. Đóng khung trên TCP (`TCPStreamBuffer`)

TCP là dòng byte, nên một lần `recv()` có thể chứa nửa gói hoặc nhiều gói dính nhau. `TCPStreamBuffer` xử lý như sau:
1. `feed(data)`: nối byte mới vào bộ đệm.
2. Khi đủ 20 byte: đọc `payload_len` tại offset 16, tính `total = 20 + payload_len`.
3. Nếu chưa đủ `total` byte thì chờ lần `recv()` sau; nếu đủ thì cắt ra và gọi `Packet.from_bytes()`.
4. Gặp dữ liệu hỏng (sai magic/checksum): các gói hợp lệ đứng trước vẫn được trả về, lần gọi sau ném `PacketError` để caller đóng kết nối.

### 5.2. Luồng (`stream_id`) và ghép kênh

| `stream_id` | Dùng cho |
| :--- | :--- |
| `0` | Mọi gói trên TCP và `HEARTBEAT` trên UDP (không đánh số, không ACK). |
| `(client_id << 16) \| 1` | Luồng chat broadcast của Client đó. |
| `(client_id << 16) \| n`, `n = 2, 3, …` | Mỗi cuộc hội thoại riêng (theo người nhận) và mỗi lần gửi file được cấp một `n` mới. |

- `client_id` do Server cấp trong `AUTH_RES`, nên `stream_id` là duy nhất trên toàn hệ thống. Khi chuyển tiếp, Server giữ nguyên `stream_id`, nên người nhận không bao giờ gặp hai luồng trùng số (hàm `make_stream_id()` trong `packet.py`).
- Ví dụ Alice có `client_id = 1`: chat broadcast = `0x00010001`, DM với Bob = `0x00010002`, file gửi Bob = `0x00010003`.
- Mỗi luồng **theo mỗi chiều** có `seq_num` riêng bắt đầu từ 0, cửa sổ gửi riêng và bộ đệm nhận riêng. Ví dụ trên luồng file, Alice gửi `FILE_INIT` (seq 0), các chunk (seq 1..N), `FILE_END` (seq N+1); Bob trả lời trên cùng `stream_id` theo chiều ngược lại: `FILE_ACCEPT` (seq 0), `FILE_END|ACK` (seq 1).
- **Chống HoL blocking:** bên nhận chỉ giao dữ liệu đúng thứ tự *trong từng luồng*. Một gói mất ở luồng file chỉ làm luồng file phải chờ; các luồng chat vẫn được giao lên UI ngay.

### 5.3. Sliding Window + Selective Repeat

Áp dụng trên **từng chặng** (Client→Server, Server→Client) và **từng luồng**:

**Bên gửi**
- Gói chỉ được gửi khi `next_seq − base < min(cwnd, MAX_WINDOW_SIZE)`, với `base` là seq nhỏ nhất chưa được ACK. Nhờ vậy mọi gói đang bay đều nằm trong cửa sổ nhận của bên kia.
- `send()` không bao giờ chặn: gói chưa vào được cửa sổ thì chờ trong hàng đợi `pending` và được gửi khi có ACK. Luồng gửi file dùng `wait_for_capacity()` để chỉ đọc trước tối đa 128 mảnh từ đĩa.
- Mỗi gói đã gửi được lưu trong `unacked[seq] = (packet, thời điểm gửi, số lần gửi lại)`.
- Nhận `PACKET_ACK(stream_id, ack_num)` thì xóa đúng gói `ack_num` khỏi `unacked` và báo cho `CongestionControl`.
- **Fast Retransmit:** vì mỗi ACK xác nhận đúng một gói, khi đã có `FAST_RETRANSMIT_THRESHOLD = 3` gói có seq lớn hơn **và được phát sau** gói `s` được ACK mà `s` vẫn chưa có ACK, thì coi `s` đã mất và gửi lại ngay (cờ `RET`), không chờ timeout. Chỉ đếm ACK của gói phát sau lần phát gần nhất của `s` để không gửi lại `s` lặp vô ích.
- Một luồng timer (mỗi 50 ms) quét `unacked`: gói nào quá `RETRANSMIT_TIMEOUT = 0.5 s` thì **chỉ gửi lại đúng gói đó**, kèm cờ `RET`. Quá `MAX_RETRIES = 5` lần thì hủy luồng và báo lỗi lên UI (Server báo `ERROR DELIVERY_FAILED` cho người gửi gốc qua TCP).

**Bên nhận**
- Gói hỏng checksum hoặc giải mã thất bại thì bỏ, không ACK (bên gửi sẽ tự gửi lại).
- Gói hợp lệ có `seq` trong cửa sổ `[expected, expected + MAX_WINDOW_SIZE)` thì gửi `PACKET_ACK(ack_num = seq)` và lưu vào bộ đệm.
- Gói trùng (`seq < expected` hoặc đã có trong bộ đệm) thì vẫn ACK lại (vì ACK cũ có thể đã mất) nhưng không giao lên lần nữa.
- Gói ngoài cửa sổ thì bỏ, không ACK. Đây là cơ chế **flow control** với cửa sổ nhận cố định `MAX_WINDOW_SIZE = 64`.
- Giao lên tầng trên lần lượt các gói liên tiếp từ `expected`.

> Mỗi `PACKET_ACK` xác nhận đúng một gói (không phải ACK tích lũy kiểu TCP). Vì vậy bên gửi biết chính xác gói nào còn thiếu và chỉ gửi lại gói đó, đúng yêu cầu "retransmitting only missing segments".

### 5.4. Điều khiển tắc nghẽn (CUBIC đơn giản hóa)

Mỗi luồng gửi có một bộ `CongestionControl`:

| Sự kiện | Hành động |
| :--- | :--- |
| Khởi tạo | `cwnd = INITIAL_WINDOW_SIZE = 8`, `ssthresh = MAX_WINDOW_SIZE = 64`. |
| Nhận ACK khi `cwnd < ssthresh` (slow start) | `cwnd += 1` (cửa sổ tăng gấp đôi sau mỗi vòng). |
| Nhận ACK khi `cwnd ≥ ssthresh` (tránh tắc nghẽn) | `cwnd = max(W_cubic, W_tcp)`, với `W_cubic = W_max + C·(t − K)³`, `K = ∛(W_max·(1−β)/C)`, `t` = số giây từ lần mất gói gần nhất, `C = 0.4`; `W_tcp += 1/cwnd` mỗi ACK (tăng 1 gói mỗi vòng RTT như Reno — "vùng thân thiện TCP" của RFC 8312). |
| Mất gói (timeout hoặc Fast Retransmit) | `W_max = cwnd`; `cwnd = ssthresh = W_tcp = max(MIN_WINDOW_SIZE, cwnd·β)` với `β = 0.7`; đặt lại `t = 0`. Giảm tối đa **một lần mỗi 0.5 s**, tránh cắt cửa sổ liên tục khi nhiều gói mất cùng lúc. |
| ACK của gói đã gửi lại | Không tăng `cwnd` (quy tắc Karn). |
| Luôn luôn | `MIN_WINDOW_SIZE (4) ≤ cwnd ≤ MAX_WINDOW_SIZE (64)`. Mức sàn 4 = `FAST_RETRANSMIT_THRESHOLD + 1`, để Fast Retransmit luôn có đủ ACK để hoạt động. |

Phạm vi: timeout cố định 0.5 s (không ước lượng RTT). Không cài BBR. Lý do thêm Fast Retransmit và `W_tcp` (kèm số liệu đo) nằm ở [`challenges_and_solutions.md`](../challenges_and_solutions.md) mục 2. Khi demo nên dùng `--loss-rate` ≤ 0.1.

---

## 6. Mã Hóa Payload (`protocol/crypto.py`)

- Thuật toán **AES-256-GCM** (thư viện `cryptography`), khóa 32 byte `config.AES_KEY` dùng chung cho mọi Client và Server (Pre-Shared Key, có thể ghi đè bằng biến môi trường `BTL1_AES_KEY`).
- Mỗi gói dùng một nonce ngẫu nhiên 12 byte. Payload trên dây:

```text
+----------------+-------------------------------+------------------+
|  nonce (12 B)  |  ciphertext (= độ dài bản rõ) |   GCM tag (16 B) |
+----------------+-------------------------------+------------------+
```

- Overhead cố định 28 byte. Tag GCM giúp phát hiện payload bị sửa; giải mã lỗi thì xử lý như gói hỏng (bỏ, không ACK).
- Mã hóa diễn ra **trên từng chặng**: Server có khóa nên đọc được JSON để định tuyến (ví dụ trường `recipient`). Đây là mã hóa chống nghe lén trên đường truyền, không phải mã hóa đầu-cuối.
- Giới hạn: khóa cố định, không trao đổi khóa và không chống replay. Mức này đủ cho yêu cầu "basic encryption" của đề bài.

---

## 7. Kiểm Tra Toàn Vẹn Dữ Liệu File

1. **Mỗi gói:** checksum 16-bit (mọi gói) và tag AES-GCM (gói có `ENC`). Gói lỗi bị bỏ rồi được gửi lại.
2. **Toàn file:** bên gửi tính SHA-256 của file gốc, gửi trong `FILE_INIT` và `FILE_END`. Bên nhận ghi các chunk theo thứ tự ra file tạm, tính lại SHA-256 khi nhận `FILE_END`, so khớp rồi trả lời bằng `FILE_END|ACK {"status": "OK" | "SHA256_MISMATCH"}`. Nếu không khớp thì xóa file tạm.
