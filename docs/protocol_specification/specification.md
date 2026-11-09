# Đặc Tả Giao Thức Tầng Ứng Dụng (Application Layer Protocol Specification)

> **Điều hướng tài liệu:**
> - Xem sơ đồ máy trạng thái (State Machine Diagrams) tại: [**`docs/protocol_specification/state_diagrams.md`**](state_diagrams.md) ([`state_diagram_1.puml`](state_diagram_1.puml), [`state_diagram_2.puml`](state_diagram_2.puml))
> - Xem sơ đồ tuần tự (Sequence Diagrams) tại: [**`docs/sequence_diagrams/diagrams.md`**](../sequence_diagrams/diagrams.md) ([`scenario_1.puml`](../sequence_diagrams/scenario_1.puml) .. [`scenario_4.puml`](../sequence_diagrams/scenario_4.puml))
> - Xem phân tích chi tiết các kịch bản tương tác tại: [**`docs/sequence_diagrams/scenarios.md`**](../sequence_diagrams/scenarios.md)
> - Xem kiến trúc tổng thể hệ thống tại: [**`docs/system_architecture.md`**](../system_architecture.md)

Tài liệu này định nghĩa chi tiết cấu trúc gói tin nhị phân tùy biến (**Custom Binary Packet Protocol**), các trường điều khiển trong Header `20 bytes`, bảng mã `MessageType`, cờ bit `PacketFlag`, cơ chế kiểm tra toàn vẹn kép, cùng các cơ chế đóng khung TCP (`TCPStreamBuffer`), ghép kênh (`StreamMultiplexer`) và điều khiển luồng/tắc nghẽn (`ReliableUDP` & `CongestionControl`) được cài đặt trong [`protocol/packet.py`](../../protocol/packet.py) và [`config.py`](../../config.py).

---

## 1. Cấu Trúc Nhị Phân Của Gói Tin (20-Byte Binary Header Layout)

Mọi gói tin truyền qua cả **TCP Control Plane (`TCP_CONTROL_PORT = 5000`)** và **UDP Streaming/Discovery Plane (`UDP_STREAM_PORT = 5001`, `UDP_DISCOVERY_PORT = 5002`)** đều tuân thủ cấu trúc nhị phân **Big-Endian (Network Byte Order)** với Header cố định dài **20 bytes** (`HEADER_SIZE = 20`), theo định dạng `struct` của Python:

```python
HEADER_FORMAT = "!2sBBIIIHH"
HEADER_SIZE   = struct.calcsize(HEADER_FORMAT)  # 20 bytes
MAGIC_BYTES   = b"NS"                           # 0x4E53 ("Network Streaming")
```

### 1.1. Sơ Đồ Bit-Level Header (Khung chuẩn 32-bit / 4-byte Words)

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Magic ('N','S')       |   msg_type    |     flags     |  Bytes 0..3
|            (0x4E53)           |    (uint8)    |    (uint8)    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           stream_id                           |  Bytes 4..7
|                           (uint32)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                            seq_num                            |  Bytes 8..11
|                           (uint32)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                            ack_num                            |  Bytes 12..15
|                           (uint32)                            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          payload_len          |           checksum            |  Bytes 16..19
|           (uint16)            |           (uint16)            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
/                            payload                            /  Bytes 20..20+payload_len
|              (Variable length: 0 .. 1400 bytes)               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 1.2. Bảng Phân Tích Chi Tiết 8 Trường Trong Header (`!2sBBIIIHH`)

| Thứ tự | Tên trường | Offset (Byte) | Offset (Bit) | Định dạng `struct` | Kích thước | Kiểu dữ liệu | Mô tả chi tiết & Ràng buộc |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **1** | `magic` | `0..1` | `0..15` | `2s` | 2 bytes | `bytes` | Hằng số định danh giao thức cố định là `b"NS"` (`0x4E53`). Nếu gói nhận được có `magic != b"NS"`, phương thức `Packet.from_bytes()` lập tức ném lỗi `ValueError` và loại bỏ gói tin. |
| **2** | `msg_type` | `2` | `16..23` | `B` | 1 byte | `uint8` (`MessageType`) | Mã định danh loại bản tin tầng ứng dụng (15 loại từ `0x01` đến `0xFF`). Quy định cách thức định tuyến và giải mã `payload`. |
| **3** | `flags` | `3` | `24..31` | `B` | 1 byte | `uint8` (`PacketFlag`) | Trường bitmask chứa các cờ điều khiển trạng thái gói tin (`NONE`, `EOM`, `ENC`, `ACK`, `RET`, `BIN`). Có thể kết hợp nhiều cờ bằng phép toán bitwise OR (`\|`). |
| **4** | `stream_id` | `4..7` | `32..63` | `I` | 4 bytes | `uint32` | Định danh luồng logic độc lập dùng cho bộ ghép kênh `StreamMultiplexer`. Giá trị `0` dành cho các bản tin điều khiển hệ thống/phiên; giá trị `> 0` đại diện cho từng luồng chat hoặc phiên truyền file độc lập nhằm triệt tiêu Head-of-Line (HoL) Blocking. |
| **5** | `seq_num` | `8..11` | `64..95` | `I` | 4 bytes | `uint32` | Số thứ tự gói tin tăng đơn điệu (`0, 1, 2, ...`) trong phạm vi một `stream_id`. Dùng để sắp xếp lại các gói đến sai thứ tự (Out-of-Order) và phát hiện mất gói. |
| **6** | `ack_num` | `12..15` | `96..127` | `I` | 4 bytes | `uint32` | Số thứ tự gói tin được xác nhận đã nhận thành công. Trường này có hiệu lực khi cờ `PacketFlag.ACK (0x04)` được bật hoặc trong gói `PACKET_ACK (0x40)`. |
| **7** | `payload_len` | `16..17` | `128..143` | `H` | 2 bytes | `uint16` | Độ dài tính bằng byte của phần `payload` đi kèm theo sau Header. Trên kênh UDP, `payload_len <= MAX_UDP_PAYLOAD` (`1400` bytes) để tổng kích thước gói UDP (`<= 1420` bytes) không bao giờ vượt ngưỡng Ethernet MTU (`1500` bytes). Trên kênh TCP, `TCPStreamBuffer` đọc trước 2 bytes tại offset `16:18` này để cắt gói chính xác. |
| **8** | `checksum` | `18..19` | `144..159` | `H` | 2 bytes | `uint16` | Giá trị **16-bit Internet Checksum (One's Complement)** tính trên toàn bộ `temp_header` (với trường `checksum = 0`) ghép nối cùng `payload`. Dùng để phát hiện mọi biến dạng bit trên đường truyền. |

---

## 2. Đặc Tả Bitmask `PacketFlag` & Cơ Chế Kiểm Tra Toàn Vẹn Kép

### 2.1. Phân Tích Chi Tiết Từng Bit Trong `PacketFlag` (1 Byte - Offset `3`)

Trường `flags` (1 byte `uint8`) được cài đặt dưới dạng `IntFlag` trong `protocol/packet.py`, cho phép bật đồng thời nhiều trạng thái trên cùng một gói tin:

```text
  Bit 7   Bit 6   Bit 5   Bit 4   Bit 3   Bit 2   Bit 1   Bit 0
+-------+-------+-------+-------+-------+-------+-------+-------+
|  RSV  |  RSV  |  RSV  |  BIN  |  RET  |  ACK  |  ENC  |  EOM  |
| (0x80)| (0x40)| (0x20)| (0x10)| (0x08)| (0x04)| (0x02)| (0x01)|
+-------+-------+-------+-------+-------+-------+-------+-------+
```

| Tên cờ (`PacketFlag`) | Giá trị Hex | Vị trí Bit | Nhị phân | Ý nghĩa & Quy tắc xử lý trong Giao thức |
| :--- | :---: | :---: | :---: | :--- |
| `PacketFlag.NONE` | `0x00` | — | `0000 0000` | Trạng thái mặc định khi không có cờ đặc biệt nào được bật. |
| `PacketFlag.EOM` | `0x01` | Bit 0 | `0000 0001` | **End-of-Message:** Đánh dấu gói tin hiện tại là mảnh cuối cùng của một thông điệp hoàn chỉnh hoặc mảnh cuối cùng (`FILE_CHUNK` cuối) của luồng dữ liệu trên `stream_id`. Mặc định được bật khi tạo gói bằng `Packet.from_json()`. |
| `PacketFlag.ENC` | `0x02` | Bit 1 | `0000 0010` | **Encrypted Payload:** Báo hiệu phần `payload` đã được mã hóa đối xứng bằng thuật toán **AES-256** (`protocol/crypto.py` với `DEFAULT_AES_KEY`). Bên nhận phải giải mã payload trước khi gọi `get_json()` hoặc ghi xuống file. |
| `PacketFlag.ACK` | `0x04` | Bit 2 | `0000 0100` | **Valid Acknowledgment:** Báo hiệu trường `ack_num` trong Header chứa số thứ tự xác nhận hợp lệ (dùng trong gói `PACKET_ACK = 0x40` hoặc piggyback ACK trên gói dữ liệu/phản hồi). |
| `PacketFlag.RET` | `0x08` | Bit 3 | `0000 1000` | **Retransmitted Packet:** Đánh dấu gói tin này được truyền lại bởi `ReliableUDP` sau khi hết thời gian chờ `RETRANSMIT_TIMEOUT = 0.5s`. Giúp `CongestionControl` phân biệt gói truyền lần đầu và gói truyền lại khi đo lường RTT và điều chỉnh cửa sổ `cwnd`. |
| `PacketFlag.BIN` | `0x10` | Bit 4 | `0001 0000` | **Binary Payload:** Báo hiệu `payload` là dữ liệu nhị phân thô (raw bytes), điển hình là các mảnh dữ liệu của `FILE_CHUNK (0x32)`, thay vì chuỗi văn bản UTF-8/JSON. |
| *Reserved (`RSV`)* | `0x20..0x80` | Bit 5..7 | `xxx0 0000` | Dự trữ cho mở rộng tương lai (luôn đặt bằng `0`). |

### 2.2. Cơ Chế Kiểm Tra Toàn Vẹn Kép (Dual-Layer Integrity Verification)

Để đảm bảo dữ liệu truyền qua môi trường mạng LAN/VPN không bị hỏng (Zero Data Corruption), hệ thống áp dụng **2 lớp kiểm tra toàn vẹn độc lập**:

1. **Lớp 1 — Kiểm tra Toàn vẹn Mức Gói Tin (Per-Packet 16-bit Internet Checksum):**
   - **Thuật toán (`calculate_checksum` trong `protocol/packet.py`):**
     - Khi đóng gói (`to_bytes()`): Tạo `temp_header` 20 bytes với trường `checksum = 0`, ghép với `payload` tạo thành chuỗi byte `data = temp_header + payload`. Nếu độ dài `data` lẻ (`len(data) % 2 == 1`), đệm thêm 1 byte `b"\x00"` ở cuối.
     - Chia `data` thành các từ 16-bit unsigned integer (`!H`), cộng dồn toàn bộ: `total = sum(struct.unpack(f"!{len(data) // 2}H", data))`.
     - Gập phần bit tràn cao 16-bit (`total = (total >> 16) + (total & 0xFFFF)`, `total += total >> 16`) và lấy bù 1 (`~total & 0xFFFF`).
     - Khi giải nén (`from_bytes()`): Đặt lại trường `checksum` của Header nhận được về `0` (`zero_cksum_header`), tính lại `expected_checksum`. Nếu `received_checksum != expected_checksum`, gói tin bị hủy ngay lập tức với ngoại lệ `ValueError("Lỗi Checksum: Gói tin bị hỏng trên đường truyền (Data Corruption).")` và không gửi ACK để kích hoạt cơ chế truyền lại.
2. **Lớp 2 — Kiểm tra Toàn vẹn Mức Tập Tin Toàn Cục (End-to-End File SHA-256 Digest):**
   - Trước khi truyền file, `file_streamer.py` tính mã băm mật mã học **SHA-256 (64 ký tự hex)** của toàn bộ file gốc và gửi kèm trong bản tin khởi tạo `FILE_INIT (0x30)` và bản tin kết thúc `FILE_END (0x33)`.
   - Sau khi bên nhận thu thập đủ toàn bộ các mảnh `FILE_CHUNK (0x32)` theo đúng thứ tự `seq_num` và ghép lại thành file hoàn chỉnh, bên nhận tính lại mã băm SHA-256 trên toàn bộ file vừa ráp. Chỉ khi mã SHA-256 trùng khớp 100% với giá trị trong `FILE_INIT`/`FILE_END`, file mới được xác nhận hoàn tất và lưu chính thức.

---

## 3. Danh Mục 15 Mã `MessageType` (`0x01` – `0xFF`)

| Nhóm | Tên Enum (`MessageType`) | Mã Hex | Kênh Truyền | Hướng Truyền | Cờ `PacketFlag` Điển Hình | Mục Đích & Ý Nghĩa Nghiệp Vụ |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **1. Handshake & Auth** | `HANDSHAKE_SYN` | `0x01` | TCP (`5000`) | Client $\rightarrow$ Server | `EOM` (`0x01`) | Bước 1 bắt tay tầng ứng dụng: Client gửi yêu cầu khởi tạo phiên và phiên bản giao thức. |
| | `HANDSHAKE_ACK` | `0x02` | TCP (`5000`) | Server $\rightarrow$ Client | `EOM \| ACK` (`0x05`) | Bước 2 bắt tay tầng ứng dụng: Server xác nhận `seq_num` của SYN và cấp `session_id` tạm thời. |
| | `AUTH_REQ` | `0x03` | TCP (`5000`) | Client $\rightarrow$ Server | `EOM \| ENC` (`0x03`) | Client gửi thông tin định danh (`username`, cổng lắng nghe `udp_port`) đã mã hóa AES-256 để đăng nhập. |
| | `AUTH_RES` | `0x04` | TCP (`5000`) | Server $\rightarrow$ Client | `EOM \| ACK` (`0x05`) | Server trả kết quả xác thực (`status: "OK"` hoặc `"FAIL"`), thông số cửa sổ trượt và cổng UDP Streaming (`5001`). |
| | `DISCONNECT` | `0x05` | TCP (`5000`) | Client $\leftrightarrow$ Server | `EOM` (`0x01`) | Thông báo ngắt kết nối chủ động (Graceful Shutdown) để Server thu hồi tài nguyên ngay lập tức. |
| **2. Discovery & Heartbeat** | `PEER_DISCOVER` | `0x10` | UDP (`5002`) | Client $\rightarrow$ LAN Broadcast / Server | `EOM` (`0x01`) | Gói quảng bá UDP trong mạng LAN để dò tìm Server và các peers đang hoạt động. |
| | `PEER_LIST` | `0x11` | TCP (`5000`) / UDP (`5001`,`5002`) | Server $\rightarrow$ Client(s) | `EOM` (`0x01`) | Danh sách toàn bộ các peers đang trực tuyến (`username`, `ip`, `udp_port`, `status`). |
| | `HEARTBEAT` | `0x12` | UDP (`5001`) | Client $\leftrightarrow$ Server | `EOM` (`0x01`) | Gói tin giữ kết nối gửi định kỳ mỗi `HEARTBEAT_INTERVAL = 5.0s`. Quá `CLIENT_TIMEOUT = 15.0s` không nhận được sẽ bị xóa khỏi danh sách active. |
| **3. Streaming Messaging** | `MSG_BROADCAST` | `0x20` | UDP (`5001`) | Client $\rightarrow$ Server $\rightarrow$ All Peers | `EOM \| ENC` (`0x03`) | Tin nhắn toàn cục (Global Chat) gửi tới tất cả người dùng đang online trên một `stream_id` độc lập. |
| | `MSG_UNICAST` | `0x21` | UDP (`5001`) | Client A $\rightarrow$ Server/Peer $\rightarrow$ Client B | `EOM \| ENC` (`0x03`) | Tin nhắn riêng tư trực tiếp (Private Direct Message) giữa hai người dùng, mã hóa AES-256. |
| **4. Reliable File Transfer** | `FILE_INIT` | `0x30` | UDP (`5001`) | Sender $\rightarrow$ Receiver | `EOM \| ENC` (`0x03`) | Khởi tạo phiên truyền file trên một `stream_id` mới; chứa `file_id`, `filename`, `filesize`, `total_chunks`, `sha256`. |
| | `FILE_ACCEPT` | `0x31` | UDP (`5001`) | Receiver $\rightarrow$ Sender | `EOM \| ACK` (`0x05`) | Bên nhận đồng ý (hoặc từ chối) nhận file và sẵn sàng cấp phát bộ đệm cho `stream_id` tương ứng. |
| | `FILE_CHUNK` | `0x32` | UDP (`5001`) | Sender $\rightarrow$ Receiver | `BIN \| ENC` (`0x12`), mảnh cuối `+ EOM` (`0x13`), gửi lại `+ RET` | Mảnh dữ liệu nhị phân của file (tối đa `MAX_UDP_PAYLOAD = 1400` bytes). Được điều khiển bởi `ReliableUDP` & `CongestionControl`. |
| | `FILE_END` | `0x33` | UDP (`5001`) | Sender $\rightarrow$ Receiver | `EOM \| ENC` (`0x03`) | Thông báo kết thúc luồng truyền file trên `stream_id`, kèm tổng số chunk và mã `sha256` để đối chiếu lần cuối. |
| **5. Control & Error** | `PACKET_ACK` | `0x40` | UDP (`5001`) | Receiver $\rightarrow$ Sender | `ACK` (`0x04`) | Gói xác nhận Selective ACK cho một gói dữ liệu cụ thể có `(stream_id, ack_num = seq_num)`. |
| | `ERROR` | `0xFF` | TCP (`5000`) / UDP (`5001`) | Server $\leftrightarrow$ Client | `EOM` (`0x01`) | Thông báo lỗi giao thức, lỗi xác thực, peer không tồn tại hoặc lỗi hỏng file (`error_code`, `message`). |

---

## 4. Mẫu Schema Payload (JSON Schemas & Cấu Trúc Binary `FILE_CHUNK`)

### 4.1. Nhóm Handshake, Auth & Discovery (JSON Payload UTF-8)

- **`HANDSHAKE_SYN (0x01)`** (`stream_id = 0`, `seq_num = 1`, `flags = PacketFlag.EOM`):
```json
{
  "protocol_version": "1.0",
  "client_version": "btl1-client-1.0",
  "timestamp": 1731128400.125
}
```

- **`HANDSHAKE_ACK (0x02)`** (`stream_id = 0`, `seq_num = 1`, `ack_num = 1`, `flags = PacketFlag.EOM | PacketFlag.ACK`):
```json
{
  "status": "SYN_ACK",
  "session_id": "sess_9f8a7b6c",
  "server_udp_port": 5001,
  "discovery_udp_port": 5002,
  "max_udp_payload": 1400
}
```

- **`AUTH_REQ (0x03)`** (`stream_id = 0`, `seq_num = 2`, `flags = PacketFlag.EOM | PacketFlag.ENC`):
```json
{
  "session_id": "sess_9f8a7b6c",
  "username": "alice",
  "client_udp_port": 54321,
  "auth_token": "lan_collab_secret_2026"
}
```

- **`AUTH_RES (0x04)`** (`stream_id = 0`, `seq_num = 2`, `ack_num = 2`, `flags = PacketFlag.EOM | PacketFlag.ACK`):
```json
{
  "status": "OK",
  "username": "alice",
  "assigned_client_id": "peer_01",
  "heartbeat_interval": 5.0,
  "client_timeout": 15.0,
  "initial_window_size": 8,
  "max_window_size": 64
}
```

- **`PEER_DISCOVER (0x10)` & `PEER_LIST (0x11)`** (`stream_id = 0`, `flags = PacketFlag.EOM`):
```json
{
  "server_host": "127.0.0.1",
  "tcp_control_port": 5000,
  "udp_stream_port": 5001,
  "active_peers": [
    {
      "username": "alice",
      "ip": "192.168.1.10",
      "udp_port": 54321,
      "status": "ONLINE",
      "last_seen": 1731128405.0
    },
    {
      "username": "bob",
      "ip": "192.168.1.11",
      "udp_port": 54322,
      "status": "ONLINE",
      "last_seen": 1731128404.8
    }
  ]
}
```

- **`HEARTBEAT (0x12)`** (`stream_id = 0`, `flags = PacketFlag.EOM`):
```json
{
  "username": "alice",
  "udp_port": 54321,
  "timestamp": 1731128410.0
}
```

### 4.2. Nhóm Nhắn Tin Streaming (`MSG_BROADCAST = 0x20`, `MSG_UNICAST = 0x21`)
Payload JSON được mã hóa bằng **AES-256** (`PacketFlag.ENC = 0x02`) và đặt trên một `stream_id` riêng (ví dụ `stream_id = 102`):
```json
{
  "msg_id": "msg_7721a",
  "sender": "alice",
  "recipient": "bob",
  "content": "Chào Bob! Mình đang gửi file thiết kế qua luồng UDP stream 101 nhé.",
  "timestamp": 1731128412.45
}
```
*(Đối với `MSG_BROADCAST = 0x20`, trường `"recipient"` mang giá trị `"ALL"`).*

### 4.3. Nhóm Truyền File Tin Cậy (`0x30` – `0x33`) & Cấu Trúc Binary `FILE_CHUNK (0x32)`

- **`FILE_INIT (0x30)`** (`stream_id = 101`, `seq_num = 0`, `flags = PacketFlag.EOM | PacketFlag.ENC`):
```json
{
  "file_id": "file_c490e",
  "sender": "alice",
  "recipient": "bob",
  "filename": "architecture_diagram.pdf",
  "filesize": 4200,
  "chunk_size": 1400,
  "total_chunks": 3,
  "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
}
```

- **`FILE_ACCEPT (0x31)`** (`stream_id = 101`, `seq_num = 0`, `ack_num = 0`, `flags = PacketFlag.EOM | PacketFlag.ACK`):
```json
{
  "file_id": "file_c490e",
  "accepted": true,
  "receiver_window_size": 8,
  "message": "READY_TO_RECEIVE"
}
```

- **Cấu trúc Nhị phân của `FILE_CHUNK (0x32)`:**
  Khác với các gói điều khiển dùng JSON, `FILE_CHUNK` mang **payload nhị phân thô (`PacketFlag.BIN = 0x10`)** để đạt hiệu suất truyền tải tối đa và tận dụng trọn vẹn `MAX_UDP_PAYLOAD = 1400` bytes:

```text
+-----------------------------------------------------------------------------------+
|                        20-BYTE BINARY HEADER (!2sBBIIIHH)                         |
|  magic       = b"NS" (0x4E53)                                                     |
|  msg_type    = 0x32 (MessageType.FILE_CHUNK)                                      |
|  flags       = 0x12 (BIN | ENC)  [hoặc 0x13 (BIN | ENC | EOM) ở chunk cuối]       |
|                                  [hoặc + 0x08 (RET) nếu là gói truyền lại]        |
|  stream_id   = 101  (Định danh phiên truyền file độc lập)                         |
|  seq_num     = 1..N (Số thứ tự của mảnh file: Chunk #1, Chunk #2, ..., Chunk #N)  |
|  ack_num     = 0                                                                  |
|  payload_len = 1..1400 (Số byte thực tế của payload, <= MAX_UDP_PAYLOAD = 1400)   |
|  checksum    = 16-bit Internet Checksum của (Header[checksum=0] + Binary Payload) |
+-----------------------------------------------------------------------------------+
|                        RAW BINARY / ENCRYPTED PAYLOAD                             |
|  Bytes [20 .. 20 + payload_len]:                                                  |
|  Dữ liệu nhị phân nguyên bản của mảnh file (hoặc Ciphertext AES-256 tương ứng)    |
|  Kích thước tối đa: 1400 bytes -> Tổng gói UDP <= 1420 bytes (< 1500B MTU)        |
+-----------------------------------------------------------------------------------+
```

- **`FILE_END (0x33)`** (`stream_id = 101`, `seq_num = N + 1`, `flags = PacketFlag.EOM | PacketFlag.ENC`):
```json
{
  "file_id": "file_c490e",
  "total_chunks_sent": 3,
  "total_bytes_sent": 4200,
  "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
}
```

- **`PACKET_ACK (0x40)`** (`stream_id = 101`, `seq_num = 0`, `ack_num = <seq_num_đã_nhận>`, `flags = PacketFlag.ACK`, `payload = b""` dài `0` byte) & **`ERROR (0xFF)`**:
```json
{
  "error_code": 408,
  "error_type": "MAX_RETRIES_EXCEEDED",
  "stream_id": 101,
  "message": "Vượt quá MAX_RETRIES = 5 lần truyền lại trên gói seq_num = 2."
}
```

---

## 5. Cơ Chế Framing TCP & Ghép Kênh / Điều Khiển Luồng Trên UDP

### 5.1. Giải Quyết Dính Gói TCP Bằng `TCPStreamBuffer` (`protocol/packet.py`)
Do TCP là giao thức hướng dòng byte (Byte-Stream Protocol) không bảo toàn ranh giới bản tin, một lệnh `socket.recv(4096)` có thể trả về nửa gói tin hoặc nhiều gói tin dính liền nhau. Lớp `TCPStreamBuffer` giải quyết triệt để vấn đề này theo thuật toán 3 bước:
1. **Tích lũy (`feed(data)`):** Nối thêm các byte vừa đọc từ `recv()` vào `self.buffer` (`bytearray`).
2. **Đọc trước Độ dài (`Peek Payload Length`):** Chừng nào `len(self.buffer) >= HEADER_SIZE` (`20` bytes), bộ đệm đọc 2 bytes tại vị trí `self.buffer[16:18]` bằng `struct.unpack("!H", self.buffer[16:18])[0]` để lấy chính xác `payload_len`.
3. **Cắt Gói & Giải Nén (`extract_packets()`):** Tính tổng kích thước gói `total_packet_size = 20 + payload_len`.
   - Nếu `len(self.buffer) < total_packet_size`: dừng vòng lặp và đợi lần `recv()` tiếp theo.
   - Nếu đã đủ byte: cắt đúng `self.buffer[:total_packet_size]`, xóa phần đó khỏi `self.buffer` và gọi `Packet.from_bytes(raw_packet)` để kiểm tra Magic bytes `b"NS"` cùng 16-bit Checksum.

### 5.2. Ghép Kênh Luồng Độc Lập (`StreamMultiplexer`) — Triệt Tiêu HoL Blocking
Trên cổng UDP `5001`, mọi gói dữ liệu đều đi kèm định danh `stream_id` (4 bytes `uint32`):
- `StreamMultiplexer` duy trì bảng ánh xạ `streams: dict[int, StreamContext]`.
- Khi một phiên truyền file lớn đang diễn ra trên `stream_id = 101` và bị mất gói `seq_num = 2`, chỉ có bộ đệm tái tổ hợp của `stream_id = 101` phải giữ lại các gói `seq_num = 3, 4, ...` để chờ gói `seq_num = 2` được truyền lại.
- Cùng lúc đó, nếu người dùng gửi/nhận tin nhắn `MSG_UNICAST (0x21)` hoặc `MSG_BROADCAST (0x20)` trên `stream_id = 102`, `StreamMultiplexer` nhận thấy `stream_id = 102` hoàn toàn độc lập và đẩy ngay tin nhắn lên tầng UI mà không bị chặn bởi gói bị rớt ở `stream_id = 101`.

### 5.3. Độ Tin Cậy (`ReliableUDP`) & Điều Khiển Tắc Nghẽn (`CongestionControl`)
Hệ thống kết hợp cơ chế cửa sổ trượt (**Sliding Window**), xác nhận chọn lọc (**Selective ACK**) và điều khiển tắc nghẽn thích nghi theo đúng các thông số trong `config.py`:

| Tham số (`config.py`) | Giá trị | Vai trò trong `ReliableUDP` & `CongestionControl` |
| :--- | :---: | :--- |
| `MAX_UDP_PAYLOAD` | `1400` bytes | Giới hạn kích thước mỗi mảnh dữ liệu; cộng thêm `HEADER_SIZE = 20` bytes thành `1420` bytes (`< 1500` bytes MTU), ngăn chặn hoàn toàn hiện tượng phân mảnh gói IP (IP Fragmentation). |
| `INITIAL_WINDOW_SIZE` | `8` gói | Kích thước cửa sổ trượt khởi điểm (`cwnd = 8`). Bên gửi được phép phát tối đa 8 gói liên tiếp mà chưa cần nhận `PACKET_ACK`. |
| `MAX_WINDOW_SIZE` | `64` gói | Ngưỡng trần của cửa sổ trượt (`cwnd <= 64`, tương đương `64 * 1400 = 89.6 KB` dữ liệu đang bay trên đường truyền cho mỗi luồng). |
| `RETRANSMIT_TIMEOUT` | `0.5` giây | Thời gian chờ tối đa cho mỗi gói trong danh sách `unacked_packets`. Nếu quá `0.5s` chưa nhận được `PACKET_ACK (0x40)` có `ack_num == seq_num`, gói đó được gửi lại riêng lẻ (**Selective Retransmission**) với cờ `PacketFlag.RET (0x08)`. |
| `MAX_RETRIES` | `5` lần | Nếu một `seq_num` cụ thể phải gửi lại quá `5` lần liên tiếp mà vẫn không có ACK, kết nối/luồng truyền được đánh dấu đứt gãy và phát sinh bản tin `ERROR (0xFF)`. |

- **Cơ chế Điều chỉnh Cửa sổ (`CongestionControl` mô phỏng CUBIC / BBR):**
  - **Giai đoạn Tăng trưởng (Slow Start & Bandwidth Probing):** Khởi đầu ở `cwnd = INITIAL_WINDOW_SIZE (8)`. Mỗi khi nhận được `PACKET_ACK` đúng hạn và RTT không tăng, `cwnd` được mở rộng dần theo hàm tăng trưởng (tuyến tính/bậc ba CUBIC hoặc theo băng thông ước lượng BBR) cho tới ngưỡng `MAX_WINDOW_SIZE = 64`.
  - **Giai đoạn Giảm Tắc nghẽn (Loss Recovery):** Ngay khi xảy ra sự kiện Timeout (`0.5s`) phải bật cờ `PacketFlag.RET (0x08)`, thuật toán lập tức thu hẹp cửa sổ (`cwnd = max(INITIAL_WINDOW_SIZE, int(cwnd * 0.7))`) để giải tỏa áp lực lên bộ đệm router/socket trong mạng LAN trước khi dò băng thông trở lại.

---

## 6. Sơ Đồ Máy Trạng Thái Giao Thức (State Machine Diagrams)

Toàn bộ các sơ đồ máy trạng thái (**PlantUML State Diagrams**) mô tả vòng đời phiên kết nối Client-Server và vòng đời truyền file tin cậy qua UDP được trình bày tại:
-  **Tài liệu phân tích & nhúng sơ đồ:** [**`docs/protocol_specification/state_diagrams.md`**](state_diagrams.md)
-  **Mã nguồn PlantUML độc lập:**
  - [**`state_diagram_1.puml`**](state_diagram_1.puml) — *Vòng đời phiên kết nối Client - Server*
  - [**`state_diagram_2.puml`**](state_diagram_2.puml) — *Vòng đời truyền file tin cậy qua UDP*
