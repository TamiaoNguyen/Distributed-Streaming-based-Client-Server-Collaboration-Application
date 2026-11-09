# Danh Mục Sơ Đồ Tuần Tự Giao Thức (Protocol Sequence Diagrams)

> **Điều hướng tài liệu:**
> - Xem Phân tích Kỹ thuật Chi tiết Từng Bước (Step-by-step Scenarios) tại: [**`docs/sequence_diagrams/scenarios.md`**](scenarios.md)
> - Xem Đặc tả Giao thức Nhị phân 20-byte tại: [**`docs/protocol_specification/specification.md`**](../protocol_specification/specification.md)
> - Xem Sơ đồ Máy Trạng Thái (State Machine Diagrams) tại: [**`docs/protocol_specification/state_diagrams.md`**](../protocol_specification/state_diagrams.md)
> - Xem Kiến trúc Hệ thống tại: [**`docs/system_architecture.md`**](../system_architecture.md)

Tài liệu này tổng hợp và nhúng trực quan **4 Sơ đồ Tuần tự (Sequence Diagrams)** cốt lõi của hệ thống **Distributed and Streaming-based Client-Server Collaboration Application**. Toàn bộ mã nguồn đồ họa được tách riêng thành 4 file **PlantUML (`scenario_1.puml` .. `scenario_4.puml`)** độc lập, tuân thủ nguyên tắc *Clean Documentation*.

---

## Bảng Tổng Hợp Nhanh 4 Sơ Đồ Tuần Tự

| Kịch bản | File Mã Nguồn PlantUML | Mặt Phẳng Mạng | Các Bản Tin Chính (`MessageType` & `PacketFlag`) | Liên Kết Phân Tích Chi Tiết |
| :---: | :--- | :---: | :--- | :--- |
| **Kịch bản 1** | [**`scenario_1.puml`**](scenario_1.puml) | TCP (`5000`) + UDP (`5002`) | `HANDSHAKE_SYN` (`0x01`), `HANDSHAKE_ACK` (`0x02`), `AUTH_REQ` (`0x03`, `ENC`), `AUTH_RES` (`0x04`), `PEER_DISCOVER` (`0x10`), `PEER_LIST` (`0x11`) | [Xem Kịch bản 1 (`scenarios.md`)](scenarios.md#1-kịch-bản-1-bắt-tay-tcp-xác-thực-aes-256-quảng-bá-udp--đồng-bộ-peer_list) |
| **Kịch bản 2** | [**`scenario_2.puml`**](scenario_2.puml) | UDP (`5001`) | `HEARTBEAT` (`0x12` mỗi `5.0s`), `MSG_BROADCAST` (`0x20`, `ENC`), `MSG_UNICAST` (`0x21`, `ENC`), `PACKET_ACK` (`0x40`), Timeout Eviction (`15.0s`) | [Xem Kịch bản 2 (`scenarios.md`)](scenarios.md#2-kịch-bản-2-nhắn-tin-msg_broadcast--msg_unicast-mã-hóa-aes-256--duy-trì-kết-nối-heartbeat) |
| **Kịch bản 3** | [**`scenario_3.puml`**](scenario_3.puml) | UDP (`5001`) | `FILE_INIT` (`0x30`), `FILE_ACCEPT` (`0x31`), `FILE_CHUNK` (`0x32`, `BIN\|ENC`, `<=1400B`), Rớt gói `seq_num=2`, Selective ACK, `RET` (`0x08`), `FILE_END` (`0x33`) + SHA-256 | [Xem Kịch bản 3 (`scenarios.md`)](scenarios.md#3-kịch-bản-3-truyền-file-tin-cậy-qua-udp-khôi-phục-rớt-gói-seq_num--2--đối-chiếu-sha-256) |
| **Kịch bản 4** | [**`scenario_4.puml`**](scenario_4.puml) | UDP (`5001`) | Ghép kênh `StreamMultiplexer`: Luồng File (`stream_id = 101`) chờ truyền lại gói `#2` vs Luồng Chat (`stream_id = 102`) hiển thị tức thì (`0 ms waiting`) | [Xem Kịch bản 4 (`scenarios.md`)](scenarios.md#4-kịch-bản-4-chống-head-of-line-hol-blocking-bằng-ghép-kênh-stream_id-độc-lập) |

---

## 1. Sơ Đồ 1: Bắt Tay TCP (`HANDSHAKE_SYN`/`ACK`), Xác Thực AES-256 (`AUTH_REQ`/`RES`), Quảng Bá UDP (`PEER_DISCOVER`) & Đồng Bộ `PEER_LIST`

-  **Mã nguồn PlantUML:** [**`scenario_1.puml`**](scenario_1.puml) | 📖 **Diễn giải kỹ thuật chi tiết:** [**Kịch bản 1 trong `scenarios.md`**](scenarios.md#1-kịch-bản-1-bắt-tay-tcp-xác-thực-aes-256-quảng-bá-udp--đồng-bộ-peer_list)
- **Tóm tắt trực quan:**
  1. **Pha 1 (TCP Handshake tại cổng `5000`):** Client A gửi `HANDSHAKE_SYN (0x01)`; Server sử dụng `TCPStreamBuffer` đọc trước `payload_len` ở offset `16:18` để cắt đúng gói `20 + payload_len` bytes, kiểm tra `MAGIC_BYTES = b"NS"` và Checksum 16-bit trước khi trả về `HANDSHAKE_ACK (0x02)`.
  2. **Pha 2 (Authentication mã hóa AES-256):** Client A mã hóa payload định danh bằng `DEFAULT_AES_KEY` (32 bytes), bật cờ `PacketFlag.ENC (0x02)` trong gói `AUTH_REQ (0x03)`. Server giải mã, lưu vào `AuthTracker` và cấp phát thông số phiên qua `AUTH_RES (0x04)`.
  3. **Pha 3 (LAN Discovery tại cổng UDP `5002`):** Client A phát quảng bá `PEER_DISCOVER (0x10)` và nhận đồng bộ `PEER_LIST (0x11)` cùng toàn bộ các peers đang trực tuyến.



  [Mã nguồn PlantUML (`scenario_1.puml`)](scenario_1.puml)

## 2. Sơ Đồ 2: Nhắn Tin `MSG_BROADCAST` & `MSG_UNICAST` Mã Hóa AES-256 (`ENC = 0x02`) Song Song Với `HEARTBEAT` Định Kỳ (`5.0s` / Timeout `15.0s`)

-  **Mã nguồn PlantUML:** [**`scenario_2.puml`**](scenario_2.puml) | 📖 **Diễn giải kỹ thuật chi tiết:** [**Kịch bản 2 trong `scenarios.md`**](scenarios.md#2-kịch-bản-2-nhắn-tin-msg_broadcast--msg_unicast-mã-hóa-aes-256--duy-trì-kết-nối-heartbeat)
- **Tóm tắt trực quan:**
  1. **Luồng nền Heartbeat (`5.0s`):** Các Client định kỳ gửi `HEARTBEAT (0x12)` tới cổng UDP `5001` để `AuthTracker` làm mới dấu thời gian `last_seen`.
  2. **Luồng Broadcast (`0x20`) & Unicast (`0x21`):** Tin nhắn được cấp `stream_id` riêng, mã hóa AES-256 (`flags = EOM | ENC = 0x03`) và xác nhận bằng `PACKET_ACK (0x40)`.
  3. **Luồng Tự phục hồi khi rớt mạng (`CLIENT_TIMEOUT = 15.0s`):** Khi Charlie mất kết nối đột ngột quá `15.0s`, luồng Reaper trên Server tự động thu hồi phiên, cô lập lỗi qua `error_handler.py` và phát `PEER_LIST (0x11)` mới cho Alice và Bob.

 [Mã nguồn PlantUML (`scenario_2.puml`)](scenario_2.puml)

---

## 3. Sơ Đồ 3: Truyền File Tin Cậy Qua UDP (`FILE_INIT` $\rightarrow$ `FILE_ACCEPT` $\rightarrow$ `FILE_CHUNK` $\rightarrow$ `FILE_END`), Rớt Gói `seq_num = 2` & Truyền Lại Chọn Lọc (`RET = 0x08`)

-  **Mã nguồn PlantUML:** [**`scenario_3.puml`**](scenario_3.puml) | 📖 **Diễn giải kỹ thuật chi tiết:** [**Kịch bản 3 trong `scenarios.md`**](scenarios.md#3-kịch-bản-3-truyền-file-tin-cậy-qua-udp-khôi-phục-rớt-gói-seq_num--2--đối-chiếu-sha-256)
- **Tóm tắt trực quan:**
  1. **Khởi tạo & Cắt mảnh an toàn MTU:** File `4000` bytes được cắt thành 3 mảnh `<= MAX_UDP_PAYLOAD (1400B)` trên `stream_id = 101` sau bước `FILE_INIT (0x30)` và `FILE_ACCEPT (0x31)`.
  2. **Rớt gói `seq_num = 2` & Selective ACK:** Gói `seq_num = 2` bị mất trên mạng; bên nhận lưu tạm gói `seq_num = 3` (có bật cờ `EOM = 0x01`) vào `out_of_order_buffer` và gửi Selective ACK (`PACKET_ACK = 0x40`) cho gói `1` và `3`.
  3. **Selective Retransmission (`0.5s`) & Kiểm tra SHA-256:** Sau `RETRANSMIT_TIMEOUT = 0.5s`, bên gửi giảm cửa sổ `cwnd` và **chỉ truyền lại gói `seq_num = 2`** với cờ `PacketFlag.RET (0x08)` (`flags = BIN | ENC | RET = 0x1A`), sau đó kết thúc bằng `FILE_END (0x33)` và đối chiếu khớp 100% mã băm SHA-256.

 [Mã nguồn PlantUML (`scenario_3.puml`)](scenario_3.puml)

---

## 4. Sơ Đồ 4: Minh Họa Trực Quan Chống Head-of-Line (HoL) Blocking Giữa Luồng File (`stream_id = 101`) Và Luồng Nhắn Tin (`stream_id = 102`)

-  **Mã nguồn PlantUML:** [**`scenario_4.puml`**](scenario_4.puml) | 📖 **Diễn giải kỹ thuật chi tiết:** [**Kịch bản 4 trong `scenarios.md`**](scenarios.md#4-kịch-bản-4-chống-head-of-line-hol-blocking-bằng-ghép-kênh-stream_id-độc-lập)
- **Tóm tắt trực quan:**
  1. **Luồng `stream_id = 101` (File Transfer) bị chặn cục bộ:** Mảnh `FILE_CHUNK` `seq_num = 2` bị rớt khiến `Stream Buffer #101` phải giữ lại `seq_num = 3` và chờ `0.5s` để nhận gói truyền lại.
  2. **Luồng `stream_id = 102` (Instant Chat) vượt qua điểm nghẽn:** Gói `MSG_UNICAST (0x21)` trên `stream_id = 102` đến sau được `StreamMultiplexer` phân kênh sang `Stream Buffer #102` độc lập, giải mã AES-256 và **đẩy thẳng lên tầng UI ngay lập tức (`0 ms waiting`)** mà không bị kẹt bởi gói rớt ở luồng `101`.

 [Mã nguồn PlantUML (`scenario_4.puml`)](scenario_4.puml)
