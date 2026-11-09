# Kiến Trúc Hệ Thống (System Architecture)

> **Điều hướng tài liệu:**
> - Đặc tả Giao thức Nhị phân 20-byte & Điều khiển Luồng: [**`docs/protocol_specification/specification.md`**](protocol_specification/specification.md)
> - Sơ đồ Máy Trạng Thái (PlantUML State Diagrams): [**`docs/protocol_specification/state_diagrams.md`**](protocol_specification/state_diagrams.md)
> - Sơ đồ Tuần tự (PlantUML Sequence Diagrams): [**`docs/sequence_diagrams/diagrams.md`**](sequence_diagrams/diagrams.md)
> - Phân tích Chi tiết Kịch bản Tương tác: [**`docs/sequence_diagrams/scenarios.md`**](sequence_diagrams/scenarios.md)
> - Báo cáo Thách thức Mạng & Giải pháp Kỹ thuật: [**`docs/challenges_and_solutions.md`**](challenges_and_solutions.md)

Tài liệu này mô tả chi tiết kiến trúc tổng thể của hệ thống **Distributed and Streaming-based Client-Server Collaboration Application** (BTL1), bao gồm mô hình phân tầng, sự phân tách giữa **Control Plane (TCP)** và **Streaming/Discovery Plane (UDP)**, trách nhiệm của từng thành phần trong mã nguồn và mô hình xử lý đồng thời (Concurrency Model).

---

## 1. Tổng Quan Kiến Trúc Phân Tầng (3-Tier Layered Architecture)

Hệ thống được thiết kế theo nguyên lý tách biệt mối quan tâm (**Separation of Concerns - SoC**), chia thành 3 tầng độc lập hoàn toàn:

1. **UI / Presentation Layer (Tầng Giao diện):**
   - Cung cấp giao diện tương tác cho người dùng thông qua hai chế độ: **CLI (Command-Line Interface)** và **Web UI (Client-side HTML/CSS/Vanilla JS)**.
   - Tầng UI **không** chứa bất kỳ logic đóng gói nhị phân hay quản lý socket trực tiếp nào với Server mà giao tiếp với tầng nghiệp vụ thông qua hàng đợi sự kiện (Event Queue) hoặc thông qua một **Raw-Socket Local HTTP Bridge** chạy tại `127.0.0.1:8080`.
2. **Application Protocol & Flow Control Layer (Tầng Giao thức Ứng dụng & Điều khiển Luồng):**
   - Đóng vai trò là "trái tim" của hệ thống, hiện thực hóa giao thức nhị phân tùy biến với Header cố định `20 bytes` (`HEADER_FORMAT = "!2sBBIIIHH"` — xem chi tiết tại [`protocol_specification/specification.md`](protocol_specification/specification.md)).
   - Cung cấp cơ chế ghép kênh luồng độc lập (`StreamMultiplexer`) để loại bỏ **Head-of-Line (HoL) Blocking**, đảm bảo độ tin cậy trên UDP (`ReliableUDP` với Sliding Window `8 -> 64`, Selective ACK, `RETRANSMIT_TIMEOUT = 0.5s`), điều khiển tắc nghẽn (`CongestionControl` mô phỏng CUBIC/BBR) và bảo mật dữ liệu (`AES-256` payload encryption).
3. **Raw Socket Transport Layer (Tầng Giao vận Socket Thuần):**
   - Sử dụng duy nhất thư viện `socket` chuẩn của Python (`AF_INET`, `SOCK_STREAM` cho TCP và `SOCK_DGRAM` cho UDP).
   - Tách biệt rõ rệt thành 2 mặt phẳng truyền thông (**Dual-Plane Transport**):
     - **TCP Control Plane (`TCP_CONTROL_PORT = 5000`):** Xử lý bắt tay khởi tạo phiên (`HANDSHAKE_SYN`/`ACK`), xác thực người dùng (`AUTH_REQ`/`RES`), đồng bộ danh sách peer ban đầu (`PEER_LIST`) và ngắt kết nối an toàn (`DISCONNECT`). Sử dụng `TCPStreamBuffer` để giải quyết triệt để hiện tượng dính gói (TCP Byte-Stream Stickiness).
     - **UDP Streaming & Discovery Plane (`UDP_STREAM_PORT = 5001`, `UDP_DISCOVERY_PORT = 5002`):** Đảm nhận toàn bộ luồng dữ liệu thời gian thực và băng thông lớn bao gồm: tin nhắn Broadcast/Unicast (`MSG_BROADCAST`, `MSG_UNICAST`), truyền file phân mảnh (`FILE_INIT`, `FILE_ACCEPT`, `FILE_CHUNK`, `FILE_END`), gói tin duy trì kết nối (`HEARTBEAT` mỗi `5.0s`), xác nhận gói (`PACKET_ACK`) và quảng bá tìm kiếm peer trong mạng LAN (`PEER_DISCOVER` trên cổng `5002`).

---

## 2. Sơ Đồ Kiến Trúc Tổng Thể (Architecture Diagrams)

### 2.1. Sơ Đồ Mermaid (`flowchart TB`)

```mermaid
flowchart TB
    subgraph ClientNode["CLIENT NODE (client/)"]
        direction TB
        subgraph UILayer["1. UI Layer (client/ui/)"]
            CLI["cli.py<br/>(Interactive Terminal UI)"]
            WebUI["web/ (index.html, style.css, app.js)<br/>(Pure Client-Side JS UI)"]
            LocalHTTP["local_http_server.py<br/>(Raw-Socket HTTP Server @ 127.0.0.1:8080)"]
            WebUI <-->|"HTTP GET/POST JSON<br/>(No Flask/WebSocket)"| LocalHTTP
        end

        subgraph ClientAppLayer["2. Client Services & Protocol Layer"]
            MainClient["client/main.py<br/>(Entrypoint & Mode Switcher)"]
            CoreClient["core_client.py<br/>(Session State & Socket Orchestrator)"]
            MsgService["messaging_service.py<br/>(Async Broadcast & Unicast Streams)"]
            FileStreamer["file_streamer.py<br/>(Chunking <= 1400B, SHA-256, Reassembly)"]
            
            subgraph ClientProto["protocol/ (Shared Protocol Engine)"]
                PktC["packet.py<br/>(20B Header !2sBBIIIHH & TCPStreamBuffer)"]
                MuxC["stream_multiplexer.py<br/>(Independent stream_id Queues - Anti HoL)"]
                RUDPC["reliable_udp.py<br/>(Sliding Window 8..64, SACK, Timeout 0.5s)"]
                CongC["congestion_control.py<br/>(BBR / CUBIC Window Scaling)"]
                CrypC["crypto.py<br/>(AES-256 Payload Encryption - Flag ENC)"]
            end
        end

        subgraph ClientTransport["3. Raw Socket Transport Layer (Python socket)"]
            TCPSockC["TCP Client Socket<br/>(Control & Auth)"]
            UDPSockC["UDP Unicast Socket<br/>(Data Streaming & Heartbeat)"]
            UDPDiscC["UDP Broadcast Socket<br/>(LAN Discovery)"]
        end

        CLI <--> MainClient
        LocalHTTP <--> MainClient
        MainClient --> CoreClient
        CoreClient <--> MsgService
        CoreClient <--> FileStreamer
        MsgService <--> MuxC
        FileStreamer <--> MuxC
        MuxC <--> RUDPC
        RUDPC <--> CongC
        RUDPC <--> CrypC
        CrypC <--> PktC
        CoreClient <--> PktC
        PktC <--> TCPSockC
        PktC <--> UDPSockC
        PktC <--> UDPDiscC
    end

    subgraph NetworkPlanes["DUAL-PLANE LAN / VPN NETWORK"]
        TCPPlane["TCP CONTROL PLANE<br/>Port 5000 (Reliable Control & Auth)<br/>HANDSHAKE_SYN/ACK, AUTH_REQ/RES, PEER_LIST, DISCONNECT"]
        UDPStreamPlane["UDP STREAMING PLANE<br/>Port 5001 (Multiplexed Low-Latency Streams)<br/>MSG_*, FILE_*, HEARTBEAT (5.0s), PACKET_ACK"]
        UDPDiscPlane["UDP DISCOVERY PLANE<br/>Port 5002 (LAN Broadcast)<br/>PEER_DISCOVER / PEER_LIST"]
    end

    subgraph ServerNode["SERVER / TRACKER NODE (server/)"]
        direction TB
        subgraph ServerTransport["3. Raw Socket Transport Layer (Python socket)"]
            TCPSockS["TCP Listening Socket<br/>(0.0.0.0:5000)"]
            UDPSockS["UDP Streaming Socket<br/>(0.0.0.0:5001)"]
            UDPDiscS["UDP Discovery Socket<br/>(0.0.0.0:5002)"]
        end

        subgraph ServerProto["2. Protocol & Flow Control Layer (protocol/)"]
            PktS["packet.py<br/>(20B Header, Checksum & TCPStreamBuffer)"]
            MuxS["stream_multiplexer.py<br/>(Per-Client Stream Demultiplexer)"]
            RUDPS["reliable_udp.py<br/>(Selective ACK & Retransmission)"]
            CongS["congestion_control.py<br/>(Rate & Window Pacing)"]
            CrypS["crypto.py<br/>(AES-256 Helper)"]
        end

        subgraph ServerCore["1. Server Core & Routing Engine"]
            MainServer["server/main.py<br/>(Server Bootstrap)"]
            ConnMgr["connection_manager.py<br/>(TCP Handshake & Multi-Client Thread/Async Pool)"]
            AuthTracker["auth_tracker.py<br/>(Online Peer Registry & 15.0s Timeout Eviction)"]
            StreamRouter["stream_router.py<br/>(Broadcast, Unicast & File Chunk Forwarding)"]
            ErrHandler["error_handler.py<br/>(Fault Isolation: BrokenPipe, Reset, Timeout)"]
        end

        TCPSockS <--> PktS
        UDPSockS <--> PktS
        UDPDiscS <--> PktS
        PktS <--> MuxS
        MuxS <--> RUDPS
        RUDPS <--> CongS
        PktS <--> ConnMgr
        ConnMgr <--> AuthTracker
        MuxS <--> StreamRouter
        StreamRouter <--> AuthTracker
        ConnMgr --> ErrHandler
        StreamRouter --> ErrHandler
        MainServer --> ConnMgr
    end

    TCPSockC <==>|"TCP Byte Stream (Framed via TCPStreamBuffer)"| TCPPlane
    TCPPlane <==> TCPSockS

    UDPSockC <==>|"UDP Datagrams (<= 1420B, MTU Safe)"| UDPStreamPlane
    UDPStreamPlane <==> UDPSockS

    UDPDiscC -.->|"UDP Broadcast (255.255.255.255:5002)"| UDPDiscPlane
    UDPDiscPlane -.-> UDPDiscS
    UDPDiscPlane -.->|"Direct LAN Peer Discovery"| UDPDiscC
```

---

### 2.2. Sơ Đồ Kiến Trúc ASCII (ASCII Architecture Diagram)

```text
+===================================================================================================+
|                                     CLIENT NODE (client/)                                         |
|                                                                                                   |
|  [1. UI LAYER (client/ui/)]                                                                       |
|  +-----------------------------------+         +-----------------------------------------------+  |
|  | cli.py (Terminal Interactive UI)  |         | web/ (index.html, style.css, app.js)          |  |
|  +-----------------+-----------------+         +-----------------------+-----------------------+  |
|                    |                                                   | HTTP Poll / Fetch JSON   |
|                    |                                                   v (127.0.0.1:8080)         |
|                    |                           +-----------------------------------------------+  |
|                    |                           | local_http_server.py (Raw-Socket HTTP Server) |  |
|                    +--------------------+------+-----------------------+-----------------------+  |
|                                         | Event / Command Queues       |                          |
|  ---------------------------------------+------------------------------+------------------------  |
|  [2. APPLICATION & PROTOCOL LAYER]      v                              v                          |
|  +---------------------------------------------------------------------------------------------+  |
|  | core_client.py (Session Orchestrator, Heartbeat Timer 5.0s, Discovery Handler)              |  |
|  +----------------------------+-----------------------------------+----------------------------+  |
|                               |                                   |                               |
|                               v                                   v                               |
|  +-----------------------------------------+         +-----------------------------------------+  |
|  | messaging_service.py                    |         | file_streamer.py                        |  |
|  | - Broadcast (0x20) & Unicast (0x21)     |         | - Chunking (MAX_UDP_PAYLOAD = 1400B)    |  |
|  | - AES-256 Encryption via crypto.py      |         | - FILE_INIT/ACCEPT/CHUNK/END + SHA-256  |  |
|  +--------------------+--------------------+         +--------------------+--------------------+  |
|                       | stream_id (Chat)                                  | stream_id (File)      |
|                       +-------------------------+-------------------------+                       |
|                                                 v                                                 |
|  +---------------------------------------------------------------------------------------------+  |
|  | protocol/ Engine:                                                                           |  |
|  | - stream_multiplexer.py : Tách biệt các luồng theo stream_id (Triệt tiêu HoL Blocking)      |  |
|  | - reliable_udp.py       : Sliding Window (8 -> 64), Selective ACK, Timeout = 0.5s, Retry=5  |  |
|  | - congestion_control.py : Điều chỉnh cwnd động theo mô hình CUBIC / BBR                     |  |
|  | - crypto.py             : Mã hóa/Giải mã AES-256 (DEFAULT_AES_KEY 32B, Flag ENC = 0x02)     |  |
|  | - packet.py             : Header 20B (!2sBBIIIHH), Checksum 16-bit, TCPStreamBuffer         |  |
|  +--------------+-------------------------------+-------------------------------+--------------+  |
|                 |                               |                               |                 |
|  ---------------+-------------------------------+-------------------------------+---------------  |
|  [3. RAW SOCKET TRANSPORT LAYER (Python stdlib `socket`)]                       |                 |
|                 |                               |                               |                 |
|        [TCP Socket]                    [UDP Stream Socket]             [UDP Broadcast Socket]     |
+=================|===============================|===============================|=================+
                  |                               |                               |
                  | TCP Control Plane             | UDP Streaming Plane           | UDP Discovery
                  | Port: 5000                    | Port: 5001                    | Port: 5002
                  | - HANDSHAKE_SYN (0x01)        | - MSG_BROADCAST (0x20)        | - PEER_DISCOVER
                  | - HANDSHAKE_ACK (0x02)        | - MSG_UNICAST   (0x21)        |   (0x10)
                  | - AUTH_REQ      (0x03)        | - FILE_INIT/ACCEPT/CHUNK/END  | - PEER_LIST
                  | - AUTH_RES      (0x04)        |   (0x30..0x33)                |   (0x11)
                  | - DISCONNECT    (0x05)        | - HEARTBEAT     (0x12)        |
                  | - PEER_LIST     (0x11)        | - PACKET_ACK    (0x40)        |
                  v                               v                               v
+=================|===============================|===============================|=================+
|        [TCP Listener :5000]            [UDP Receiver :5001]            [UDP Listener :5002]       |
|                 |                               |                               |                 |
|  ---------------+-------------------------------+-------------------------------+---------------  |
|  [SERVER / TRACKER NODE (server/)]              |                               |                 |
|                 |                               v                               |                 |
|                 |         +-------------------------------------------+         |                 |
|                 |         | packet.py & stream_multiplexer.py         |<--------+                 |
|                 |         | (Verify Magic 'NS', 16-bit Checksum)      |                           |
|                 |         +---------------------+---------------------+                           |
|                 v                               |                                                 |
|  +------------------------------------+         |         +------------------------------------+  |
|  | connection_manager.py              |         +-------->| stream_router.py                   |  |
|  | - TCP Handshake & Framing          |                   | - Route MSG_BROADCAST to all peers |  |
|  | - Multi-threading Pool (10-20+ C)  |                   | - Route MSG_UNICAST & FILE_*       |  |
|  +-----------------+------------------+                   +-----------------+------------------+  |
|                    |                                                        |                     |
|                    +----------------------------+---------------------------+                     |
|                                                 v                                                 |
|  +---------------------------------------------------------------------------------------------+  |
|  | auth_tracker.py                        | error_handler.py                                   |  |
|  | - Quản lý Active Peers (IP, TCP/UDP)   | - Bắt lỗi socket.timeout, BrokenPipeError,         |  |
|  | - Kiểm tra HEARTBEAT (5.0s)            |   ConnectionResetError                             |  |
|  | - Evict peer nếu quá 15.0s (TIMEOUT)   | - Cô lập lỗi từng Client, bảo vệ tiến trình Server |  |
|  +---------------------------------------------------------------------------------------------+  |
+===================================================================================================+
```

---

## 3. Phân Tích Chi Tiết Trách Nhiệm Từng Module Trong Cây Thư Mục

### 3.1. Cấu hình Toàn cục ([`config.py`](../config.py))
Tập trung toàn bộ các hằng số vận hành hệ thống để đảm bảo tính nhất quán giữa Client, Server và bộ Kiểm thử:
- **Địa chỉ & Cổng mạng:** `SERVER_HOST = "127.0.0.1"`, `TCP_CONTROL_PORT = 5000`, `UDP_STREAM_PORT = 5001`, `UDP_DISCOVERY_PORT = 5002`.
- **Giới hạn kích thước gói tin:** `HEADER_SIZE = 20` bytes, `MAX_UDP_PAYLOAD = 1400` bytes (tổng gói tin UDP tối đa `1420` bytes, nhỏ hơn ngưỡng MTU `1500` bytes của Ethernet để triệt tiêu phân mảnh IP - *IP Fragmentation*), `TCP_BUFFER_SIZE = 4096` bytes.
- **Tham số Điều khiển Luồng & Độ tin cậy:** `INITIAL_WINDOW_SIZE = 8`, `MAX_WINDOW_SIZE = 64`, `RETRANSMIT_TIMEOUT = 0.5` giây, `MAX_RETRIES = 5`.
- **Tham số Duy trì Kết nối:** `HEARTBEAT_INTERVAL = 5.0` giây, `CLIENT_TIMEOUT = 15.0` giây.
- **Cấu hình Web UI & Bảo mật:** `UI_HTTP_HOST = "127.0.0.1"`, `UI_HTTP_PORT = 8080`, `DEFAULT_AES_KEY` (khóa 32 bytes chuẩn AES-256).

### 3.2. Tầng Giao thức Ứng dụng (`protocol/`)
- **[`protocol/packet.py`](../protocol/packet.py):**
  - Định nghĩa cấu trúc nhị phân cố định 20 bytes (`HEADER_FORMAT = "!2sBBIIIHH"`, `MAGIC_BYTES = b"NS"`).
  - Cung cấp enum `MessageType` (15 loại bản tin từ `0x01` đến `0xFF`) và bitmask `PacketFlag` (`NONE`, `EOM`, `ENC`, `ACK`, `RET`, `BIN`).
  - Thực hiện thuật toán `calculate_checksum()` (16-bit one's complement Internet Checksum) trên toàn bộ Header (với trường checksum tạm bằng `0`) cộng với `payload`.
  - Cung cấp lớp `Packet` (với `to_bytes()`, `from_bytes()`, `from_json()`, `get_json()`) và lớp `TCPStreamBuffer` để gom mảnh, đọc trước `payload_len` tại byte `16:18` và tách chính xác từng gói tin trên dòng byte TCP.
- **`protocol/stream_multiplexer.py`:**
  - Quản lý việc ghép kênh (Multiplexing) và phân kênh (Demultiplexing) nhiều luồng dữ liệu logic trên cùng một socket UDP duy nhất thông qua trường `stream_id` (32-bit unsigned integer).
  - Mỗi tác vụ (ví dụ: gửi tin nhắn chat, truyền file A, truyền file B) được cấp phát một `stream_id` độc lập và một hàng đợi tái tổ hợp (Reassembly Buffer) riêng biệt. Nhờ đó, nếu một gói `FILE_CHUNK` trên `stream_id = 101` bị rớt và phải chờ truyền lại, các gói `MSG_UNICAST` trên `stream_id = 102` vẫn được xử lý và đẩy lên tầng UI ngay lập tức (**Eliminate Head-of-Line Blocking** — xem minh họa tại [`sequence_diagrams/diagrams.md`](sequence_diagrams/diagrams.md#4-sơ-đồ-4-minh-họa-trực-quan-chống-head-of-line-hol-blocking-giữa-luồng-file-stream_id--101-và-luồng-nhắn-tin-stream_id--102)).
- **`protocol/reliable_udp.py`:**
  - Hiện thực hóa tầng giao vận tin cậy trên nền UDP (tương tự QUIC/RUDP).
  - Duy trì số thứ tự đơn điệu `seq_num` cho từng `stream_id`, quản lý bộ đệm gửi (Unacknowledged Packets Buffer) và bộ đệm nhận (Out-of-Order Receive Buffer).
  - Hỗ trợ **Selective Acknowledgment (Selective ACK)** thông qua gói `PACKET_ACK (0x40)` kèm cờ `PacketFlag.ACK (0x04)` và `ack_num`. Khi quá thời gian `RETRANSMIT_TIMEOUT = 0.5s` mà một `seq_num` chưa được xác nhận, chỉ đúng gói tin bị thất lạc đó mới được truyền lại (**Selective Retransmission**) với cờ `PacketFlag.RET (0x08)` được bật, tối đa `MAX_RETRIES = 5` lần.
- **`protocol/congestion_control.py`:**
  - Điều khiển tốc độ bơm gói tin vào mạng thông qua kích thước cửa sổ tắc nghẽn `cwnd` (Congestion Window), khởi tạo tại `INITIAL_WINDOW_SIZE = 8` và mở rộng tối đa tới `MAX_WINDOW_SIZE = 64`.
  - Mô phỏng thuật toán lai **CUBIC / BBR**:
    - Tăng trưởng cửa sổ khi nhận `PACKET_ACK` liên tiếp và RTT ổn định (Slow Start / Congestion Avoidance & BBR Bandwidth Probing).
    - Giảm cửa sổ chủ động (Multiplicative Decrease) khi phát hiện sự kiện rớt gói (Timeout / Retransmission) hoặc khi RTT tăng đột biến.
- **`protocol/crypto.py`:**
  - Đảm bảo tính bí mật dữ liệu (**Confidentiality**) bằng thuật toán mã hóa đối xứng **AES-256** sử dụng khóa `DEFAULT_AES_KEY` (32 bytes) hoặc khóa phiên thỏa thuận.
  - Khi mã hóa, payload gốc được biến đổi thành ciphertext và gói tin được đánh dấu cờ `PacketFlag.ENC (0x02)`. Phía nhận kiểm tra cờ `ENC` để tự động giải mã trước khi chuyển giao cho tầng xử lý JSON hoặc ghi file.

### 3.3. Phía Server / Tracker (`server/`)
- **`server/main.py`:**
  - Điểm khởi chạy của Server: nạp cấu hình từ `config.py`, khởi tạo `AuthTracker`, `ConnectionManager`, `StreamRouter`, `ErrorHandler` và lắng nghe đồng thời trên các cổng TCP `5000`, UDP `5001` và UDP Discovery `5002`.
- **`server/connection_manager.py`:**
  - Chịu trách nhiệm lắng nghe kết nối TCP tại `TCP_CONTROL_PORT = 5000`.
  - Thực hiện quy trình bắt tay 2 bước (`HANDSHAKE_SYN` -> `HANDSHAKE_ACK`) và xác thực người dùng (`AUTH_REQ` -> `AUTH_RES`) sử dụng `TCPStreamBuffer`.
  - Quản lý mô hình đa luồng (Multi-threading Worker Pool kết hợp Non-blocking Queue) để phục vụ đồng thời tối thiểu **10–20+ clients** mà không gây nghẽn cổ chai.
- **`server/auth_tracker.py`:**
  - Lưu trữ bảng trạng thái người dùng trực tuyến (**Active Peer Registry**) được bảo vệ bởi `threading.RLock`, ánh xạ `username` tới `(tcp_socket, udp_ip, udp_port, last_seen_timestamp, session_state)`.
  - Xử lý bản tin `HEARTBEAT (0x12)` gửi định kỳ mỗi `HEARTBEAT_INTERVAL = 5.0s` từ các Client để cập nhật `last_seen_timestamp`.
  - Chạy một luồng giám sát ngầm (Reaper Thread) quét định kỳ; bất kỳ Client nào không gửi tín hiệu quá `CLIENT_TIMEOUT = 15.0s` sẽ bị đánh dấu mất kết nối, xóa khỏi danh sách active và phát thông báo cập nhật `PEER_LIST (0x11)` cho toàn mạng.
- **`server/stream_router.py`:**
  - Lắng nghe và phân luồng toàn bộ datagram UDP đến cổng `UDP_STREAM_PORT = 5001`.
  - Đối với `MSG_BROADCAST (0x20)`: nhân bản và chuyển tiếp gói tin tới toàn bộ các active peers đang online.
  - Đối với `MSG_UNICAST (0x21)` và các gói truyền file (`FILE_INIT`, `FILE_ACCEPT`, `FILE_CHUNK`, `FILE_END`, `PACKET_ACK`): tra cứu địa chỉ UDP đích trong `AuthTracker` để định tuyến chuyển tiếp (Relay) hoặc hỗ trợ kết nối P2P trực tiếp trong LAN.
- **`server/error_handler.py`:**
  - Tập trung xử lý các ngoại lệ mạng phổ biến (`socket.timeout`, `ConnectionResetError`, `BrokenPipeError`, `ValueError` do sai Checksum hoặc Magic bytes).
  - Đảm bảo nguyên lý **Fault Isolation**: một Client gửi gói tin lỗi hoặc ngắt kết nối đột ngột (kill process, rớt mạng Wi-Fi) chỉ làm đóng phiên của chính Client đó và dọn dẹp tài nguyên liên quan, tuyệt đối không làm sập tiến trình Server hay ảnh hưởng đến các Client khác.

### 3.4. Phía Client & Giao diện Tách biệt (`client/` & `client/ui/`)
- **`client/main.py`:**
  - Điểm khởi chạy ứng dụng phía người dùng; cho phép chọn chế độ giao diện (`--ui cli` hoặc `--ui web --http-port 8080`), khởi tạo `CoreClient` và gắn kết với tầng UI tương ứng.
- **`client/core_client.py`:**
  - Quản lý vòng đời kết nối của Client (xem máy trạng thái tại [`protocol_specification/state_diagrams.md`](protocol_specification/state_diagrams.md)): thiết lập kết nối TCP (`5000`) để bắt tay và đăng nhập, mở socket UDP (`5001`) để nhận/gửi luồng dữ liệu, và phát sóng UDP Broadcast (`5002`) với bản tin `PEER_DISCOVER (0x10)` để tìm kiếm nhanh các peers cùng mạng LAN.
  - Duy trì luồng nền gửi `HEARTBEAT (0x12)` đúng chu kỳ `5.0s`.
- **`client/messaging_service.py`:**
  - Cung cấp API bất đồng bộ để gửi và nhận tin nhắn `MSG_BROADCAST (0x20)` và `MSG_UNICAST (0x21)`.
  - Mỗi tin nhắn được gán một `stream_id` riêng, mã hóa AES-256 (`PacketFlag.ENC = 0x02`), đánh dấu `PacketFlag.EOM = 0x01` ở mảnh cuối và gửi qua `ReliableUDP`.
- **`client/file_streamer.py`:**
  - Đảm nhận truyền tải file tin cậy qua UDP theo quy trình 4 pha:
    1. Gửi `FILE_INIT (0x30)` chứa metadata (`filename`, `filesize`, `total_chunks`, `sha256`).
    2. Chờ bên nhận phản hồi `FILE_ACCEPT (0x31)`.
    3. Cắt file thành các mảnh nhị phân có kích thước tối đa `MAX_UDP_PAYLOAD = 1400` bytes, đóng gói vào `FILE_CHUNK (0x32)` với cờ `PacketFlag.BIN (0x10)` (và `PacketFlag.ENC (0x02)` nếu bật mã hóa), mảnh cuối bật thêm `PacketFlag.EOM (0x01)`. Truyền qua `ReliableUDP` + `CongestionControl`.
    4. Khi hoàn tất, gửi `FILE_END (0x33)` để bên nhận kiểm tra mã băm SHA-256 toàn cục trước khi lưu xuống đĩa.
- **`client/ui/cli.py`:**
  - Giao diện dòng lệnh tương tác thời gian thực: hỗ trợ các lệnh `/peers`, `/msg <user> <text>`, `/broadcast <text>`, `/sendfile <user> <filepath>`, `/status` (hiển thị trực quan kích thước cửa sổ trượt `cwnd`, tỷ lệ ACK, tiến độ truyền file `%`).
- **`client/ui/local_http_server.py` & `client/ui/web/` (`index.html`, `style.css`, `app.js`):**
  - Thực thi đúng yêu cầu **Raw Sockets Only**: không dùng Flask, Django hay WebSockets.
  - `local_http_server.py` sử dụng trực tiếp `socket.socket(AF_INET, SOCK_STREAM)` lắng nghe tại `127.0.0.1:8080`, tự phân tích cú pháp HTTP Request (`GET /`, `GET /api/state`, `POST /api/message`, `POST /api/file`) để phục vụ các file tĩnh (`index.html`, `style.css`, `app.js`) và cầu nối JSON giữa trình duyệt với `CoreClient`.

---

## 4. Mô Hình Xử Lý Đồng Thời (Concurrency & Threading Model)

Hệ thống kết hợp mô hình **Multi-threading** với **Thread-safe Non-blocking Queues (`queue.Queue`)** để đạt hiệu năng cao và tránh hoàn toàn hiện tượng khóa chết (Deadlock):

### 4.1. Tại Phía Server (Chịu tải 10–20+ Clients đồng thời)
1. **TCP Acceptor Thread (`connection_manager.py`):** Lắng nghe liên tục trên cổng `5000`, chấp nhận kết nối mới (`accept()`) và bàn giao mỗi socket kết nối cho một **Client Control Worker Thread** riêng biệt để xử lý Handshake, Auth và lệnh điều khiển thông qua `TCPStreamBuffer`.
2. **UDP Receiver & Demuxer Thread (`stream_router.py`):** Đọc liên tục các datagram từ cổng `5001` với kích thước bộ đệm tối ưu, giải nén `Packet.from_bytes()` và đẩy vào hàng đợi xử lý theo `stream_id` mà không thực hiện tác vụ I/O chặn (blocking I/O) trên luồng đọc socket.
3. **UDP Discovery Responder Thread:** Lắng nghe cổng `5002`, phản hồi nhanh các yêu cầu `PEER_DISCOVER (0x10)` bằng gói `PEER_LIST (0x11)`.
4. **Heartbeat Reaper Thread (`auth_tracker.py`):** Chạy ngầm mỗi `1.0s`, kiểm tra dấu thời gian hoạt động cuối cùng của mọi Client và thu hồi các phiên vượt quá `CLIENT_TIMEOUT = 15.0s`.

### 4.2. Tại Phía Client (Vừa truyền File dung lượng lớn vừa Chat thời gian thực mượt mà)
1. **TCP Control Reader Thread:** Duy trì kênh điều khiển với Server trên cổng `5000`, nhận thông báo hệ thống và cập nhật danh sách peer (`PEER_LIST`).
2. **UDP Socket I/O Thread:** Đọc toàn bộ các gói tin UDP đến và phân phối ngay lập tức vào `StreamMultiplexer` dựa trên `stream_id`.
3. **Reliable UDP Timer & Retransmission Thread:** Quét định kỳ bộ đệm các gói chưa nhận ACK trên từng `stream_id`. Nếu quá `RETRANSMIT_TIMEOUT = 0.5s`, tự động phát lại gói tin với cờ `RET (0x08)` và cập nhật `CongestionControl`.
4. **File Streamer Worker Thread:** Đọc từng chunk `1400 bytes` từ đĩa và đẩy vào cửa sổ trượt của `stream_id` dành riêng cho file. Khi cửa sổ đầy (`in_flight >= cwnd`), chỉ luồng truyền file tạm dừng chờ ACK, trong khi luồng **Messaging Service** (sử dụng một `stream_id` khác) vẫn gửi/nhận tin nhắn chat tức thời.
5. **Heartbeat Sender Thread:** Định kỳ mỗi `HEARTBEAT_INTERVAL = 5.0s` phát một gói `HEARTBEAT (0x12)` qua UDP tới Server.
6. **UI Thread (`cli.py` hoặc `local_http_server.py` tại cổng `8080`):** Hoạt động hoàn toàn độc lập với các luồng mạng, giao tiếp qua `queue.Queue` an toàn luồng (thread-safe), đảm bảo giao diện người dùng luôn phản hồi mượt mà ngay cả khi băng thông mạng đang bão hòa.
