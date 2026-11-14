// Web UI chạy hoàn toàn phía trình duyệt: gọi API JSON của local_http_server.py bằng fetch().
// Không dùng WebSocket (đề bài cấm), nên cập nhật bằng polling GET /api/state mỗi POLL_MS.
// Kênh "general" = chat chung (MSG_BROADCAST); kênh "@<tên>" = nhắn riêng (MSG_UNICAST).
"use strict";

const POLL_MS = 700;
const GENERAL = "general";          // khóa nội bộ của kênh chung
const GENERAL_LABEL = "chung";      // tên hiển thị
const STATUS_TEXT = {
    PREPARING: "chuẩn bị", WAIT_ACCEPT: "chờ chấp nhận", TRANSFERRING: "đang truyền",
    WAIT_RESULT: "chờ kiểm tra SHA-256", COMPLETED: "hoàn tất", FAILED: "thất bại",
};
const $ = (id) => document.getElementById(id);

const channels = new Map([[GENERAL, { lines: [], unread: 0 }]]);   // tên kênh -> {lines, unread}
let current = GENERAL;
let lastLogId = 0;
let me = "";
let stopped = false;

function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;   // textContent: không chèn HTML từ người dùng (chống XSS)
    return node;
}

function size(n) {
    const units = ["B", "KB", "MB", "GB"];
    let i = 0;
    while (n >= 1000 && i < units.length - 1) { n /= 1000; i++; }   // hệ 1000 như Finder
    return (i === 0 ? n : n.toFixed(1)) + " " + units[i];
}

const clock = (ts) => new Date(ts * 1000).toLocaleTimeString("vi-VN", { hour12: false });

function showBanner(text) {
    $("banner").textContent = text;
    $("banner").hidden = !text;
}

function channel(name) {
    if (!channels.has(name)) channels.set(name, { lines: [], unread: 0 });
    return channels.get(name);
}

// ------------------------------------------------------------------ kênh
function openChannel(name) {
    current = name;
    channel(name).unread = 0;
    $("title").textContent = name === GENERAL ? GENERAL_LABEL : "@" + name;
    if (name !== GENERAL && [...$("file-to").options].some((o) => o.value === name)) $("file-to").value = name;
    renderChannels();
    renderLog();
    $("text").focus();
}

function renderChannels() {
    const list = $("channels");
    list.replaceChildren();
    channels.forEach((ch, name) => {
        const li = el("li", name === current ? "active" : "", name === GENERAL ? GENERAL_LABEL : "@" + name);
        if (ch.unread) li.append(" ", el("span", "unread", `(${ch.unread})`));
        li.tabIndex = 0;
        li.addEventListener("click", () => openChannel(name));
        li.addEventListener("keydown", (e) => { if (e.key === "Enter") openChannel(name); });
        list.append(li);
    });
}

function renderLog() {
    const log = $("log");
    log.replaceChildren(...channel(current).lines.map((l) => el("div", l.cls, l.text)));
    log.scrollTop = log.scrollHeight;
}

function addLine(name, cls, text) {
    const ch = channel(name);
    ch.lines.push({ cls, text });
    if (name !== current) ch.unread++;
}

function handleLog(entries) {
    if (!entries.length) return;
    entries.forEach((e) => {
        lastLogId = Math.max(lastLogId, e.id);
        const time = `[${clock(e.time)}]`;
        if (e.type === "message") {
            const name = e.kind === "broadcast" ? GENERAL : (e.sender === me ? e.recipient : e.sender);
            addLine(name, "", `${time} ${e.sender}: ${e.content}`);
        } else if (e.type === "error") {
            addLine(current, "err", `${time} ${e.text}`);   // lỗi hiện ngay ở kênh đang xem
        } else {
            addLine(GENERAL, "sys", `${time} Server: ${e.text}`);
        }
    });
    renderChannels();
    renderLog();
}

// ------------------------------------------------------------------ trạng thái, người online, file
function renderStatus(s) {
    me = s.username;
    $("heading").textContent = document.title = `${s.username} Chat`;
    $("status").firstChild.textContent =
        `Client_id: ${s.client_id ?? "-"} · Server: ${s.server} · Trạng thái: `;
    $("state").textContent = s.state;
    $("state").className = s.state === "ONLINE" ? "ok" : "";
    const u = s.udp_stats || {};
    $("net").textContent = `Mạng: UDP cục bộ :${s.local_udp_port ?? "-"} · gói gửi ${u.sent ?? 0}, nhận ${u.received ?? 0}, ` +
        `gửi lại ${(u.retransmitted ?? 0) + (u.fast_retransmitted ?? 0)}, trùng ${u.duplicates ?? 0} · ` +
        `file đang truyền ${s.active_transfers}`;
    const online = s.state === "ONLINE";
    document.querySelectorAll("form button").forEach((b) => { b.disabled = !online; });
}

function renderPeers(peers) {
    const list = $("peers");
    list.replaceChildren();
    peers.forEach((p) => {
        const mine = p.username === me;
        const li = el("li", mine ? "me" : "", `${p.username}${mine ? " (bạn)" : ""} ${p.ip}:${p.udp_port}`);
        if (!mine) {
            li.tabIndex = 0;
            li.addEventListener("click", () => openChannel(p.username));
            li.addEventListener("keydown", (e) => { if (e.key === "Enter") openChannel(p.username); });
        }
        list.append(li);
    });
    const select = $("file-to");
    const keep = select.value;
    select.replaceChildren(...peers.filter((p) => p.username !== me).map((p) => new Option(p.username, p.username)));
    if ([...select.options].some((o) => o.value === keep)) select.value = keep;
}

function renderTransfers(transfers) {
    const list = $("transfers");
    list.replaceChildren();
    transfers.slice().reverse().forEach((t) => {
        const li = el("li", t.status, `${t.filename} ${t.direction === "send" ? "→" : "←"} ${t.peer} (${size(t.filesize)}) `);
        const bar = el("progress");
        bar.max = 100;
        bar.value = t.progress;
        bar.setAttribute("aria-label", `Tiến độ ${t.filename}`);
        li.append(bar);
        let info = ` ${t.progress.toFixed(1)}% · ${STATUS_TEXT[t.status] || t.status}`;
        if (t.status === "TRANSFERRING") info += ` · ${t.speed_kbps.toFixed(0)} KB/s`;
        if (t.message && (t.status === "COMPLETED" || t.status === "FAILED")) info += ` · ${t.message}`;
        li.append(info);
        list.append(li);
    });
}

// ------------------------------------------------------------------ polling
async function poll() {
    if (stopped) return;
    try {
        const data = await fetch(`/api/state?since=${lastLogId}`).then((r) => r.json());
        renderStatus(data.status);
        renderPeers(data.peers);
        handleLog(data.log);
        renderTransfers(data.transfers);
    } catch (err) {
        showBanner("Mất kết nối tới client cục bộ (tiến trình client đã thoát?).");
    }
    setTimeout(poll, POLL_MS);
}

async function post(url, body) {
    const res = await fetch(url, { method: "POST", body });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
}

// ------------------------------------------------------------------ hành động
$("msg-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const text = $("text").value.trim();
    if (!text) return;
    $("text").value = "";                       // xóa ngay để gõ tin tiếp theo không dính tin cũ
    try {
        await post("/api/message", JSON.stringify({ to: current === GENERAL ? "ALL" : current, text }));
        showBanner("");
    } catch (err) {
        if (!$("text").value) $("text").value = text;   // gửi lỗi: trả lại nội dung để sửa
        showBanner(err.message);
    }
});

$("file-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const file = $("file").files[0];
    const to = $("file-to").value;
    if (!file || !to) { showBanner("Chọn người nhận và file trước."); return; }
    const button = e.submitter;
    button.disabled = true;
    button.textContent = "Đang tải lên...";
    try {
        await post(`/api/file?to=${encodeURIComponent(to)}&name=${encodeURIComponent(file.name)}`, file);
        $("file").value = "";
        showBanner("");
    } catch (err) {
        showBanner(err.message);
    }
    button.disabled = false;
    button.textContent = "Gửi file";
});

$("quit").addEventListener("click", async () => {
    try { await post("/api/quit"); } catch (err) { /* client có thể đã tắt */ }
    stopped = true;
    showBanner("Đã thoát. Có thể đóng tab này.");
});

renderChannels();
poll();
