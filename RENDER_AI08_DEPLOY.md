# Hướng dẫn Thử nghiệm AI08 Kết nối Trực tiếp Render Cloud Server (Staging)

Tài liệu này triển khai môi trường **Render Staging độc lập**, giữ nguyên 100% hệ thống LAN hiện tại (`HTTP :8088` + `Face WS :7788` trong `Server/server/config.json`) và bật **Safe Test Mode** (`SB_RENDER_TEST_SAFE_MODE=1`) để không bao giờ xóa người dùng, sửa dữ liệu sinh trắc học hoặc tự kích hoạt máy bơm trong quá trình thử nghiệm AI08.

---

## 1. Đối chiếu Giao thức TIMY AI08 & Render WebSocket

- **Giao thức AI08 (`timyteco.net/pages/aifacewebsocket`)**:
  - AI08 đóng vai trò WebSocket Client chủ động kết nối tới `/pub/chat`.
  - Hỗ trợ `ws://<host>:7788/pub/chat` (LAN) và theo tài liệu TIMY có `wss://<domain>:443/pub/chat` (phụ thuộc phiên bản firmware cụ thể của AI08).
  - Sau khi bắt tay WebSocket (`HTTP 101 Switching Protocols`), AI08 gửi JSON `{"cmd":"reg","sn":"ZXQL19027433"}`, Server trả về `{"ret":"reg","result":true,"cloudtime":"..."}`.
  - Heartbeat: AI08 gửi WebSocket `PING` mỗi 10 giây; nếu quá 30 giây không nhận `PONG`, AI08 tự ngắt và tự kết nối lại.
- **Kiến trúc Server trên Render (`render.com/docs/websocket`)**:
  - Render xử lý TLS (`wss://` / `https://`) ở tầng proxy cổng `443` và định tuyến vào duy nhất 1 cổng `PORT` nội bộ (`0.0.0.0:$PORT`).
  - `Server/server/face_bridge.py` tự động phát hiện biến môi trường `PORT`, chạy chế độ 1 cổng phục vụ đồng thời:
    - `GET /health` và `GET /healthz` (kiểm tra sức khỏe Render, không lộ bí mật)
    - `GET /pub/chat` (WebSocket Upgrade cho AI08, thủ công trả `PONG` và ghi log `[FACE-DIAG]`)
    - `GET /ws/gateway` (ESP32-S3), `GET /ws/app` (Mobile App), `/api/*`, `/music/*`
    - `GET /api/face/diagnostics` (xem lịch sử bắt tay/heartbeat/reconnect đã ẩn dữ liệu nhạy cảm)
    - `POST /api/face/test-command` (gửi lệnh đọc an toàn `getdevinfo`, `getuserlist`, `getusername`, `gettime` từ Server xuống AI08; chặn mọi lệnh xóa/ghi).

---

## 2. Triển khai môi trường Staging lên Render (không ảnh hưởng LAN)

1. Đẩy code thư mục `Server/` lên một nhánh Git riêng (ví dụ `staging/render-ai08-wss`), **tuyệt đối không commit** `server/config.json`, `server/serviceAccountKey.json`, hay `server/face_outbox.sqlite3`.
2. Trên **Render Dashboard → New → Blueprint** (chọn file `Server/render.yaml`) hoặc **New → Web Service**:
   - **Root Directory**: `Server`
   - **Region**: `Singapore` (gần Việt Nam nhất trên Render)
   - **Build Command**: `pip install -r requirements.txt -r requirements-online-music.txt`
   - **Start Command**: `python server/face_bridge.py --config /etc/secrets/config.json`
   - **Health Check Path**: `/health`
3. Thêm **Secret Files** (hoặc dùng Secret Environment Variables theo `.env.example`):
   - `/etc/secrets/config.json`: copy từ `Server/server/config.render.example.json`, điền `api_key`, `gateway_key` của bạn, giữ `"allowed_device_ips": ["*"]` và `"allowed_device_serials": ["ZXQL19027433"]`.
   - `/etc/secrets/serviceAccountKey.json`: dán nội dung file service account Firebase của dự án `smartbathroom`.
4. Kiểm tra Environment Variables:
   - `SB_DATA_DIR=/tmp/smartbathroom_data`
   - `SB_ALLOWED_DEVICE_IPS=*`
   - `SB_RENDER_TEST_SAFE_MODE=1` *(chặn xóa user, chặn bật bơm bồn tắm/vòi sen trong lúc test!)*

---

## 3. Bước 4 — Kiểm tra WSS từ Laptop TRƯỚC KHI chạm vào AI08

Chạy lệnh sau trên laptop (bắt buộc xác minh chứng chỉ TLS thật, không tắt TLS verify):

```powershell
d:\Project_SmartBathroom\Server\.venv\Scripts\python.exe d:\Project_SmartBathroom\Server\tools\verify_render_wss.py --domain <ten-service>.onrender.com --sn ZXQL19027433
```

Cần thấy đủ 5 dòng `PASS`:
1. `[1/5 DNS] PASS` — phân giải DNS thành công.
2. `[2/5 TLS] PASS` — chứng chỉ hợp lệ, đúng SNI & hạn dùng.
3. `[3/5 HEALTH] PASS` — HTTP `200`, `mode=render`, `safe_mode=True`, `face_endpoint=/pub/chat`.
4. `[4/5 HANDSHAKE] PASS` — `HTTP 101 Switching Protocols`.
5. `[5/5 PROTOCOL] PASS` — `reg` trả `result=True` + `PING/PONG` thành công.

> Nếu bất kỳ bước nào FAIL, sửa Backend/Render trước rồi mới cấu hình AI08.

---

## 4. Bước 5 — Cấu hình trên thiết bị AI08 10 inch

1. Kiểm tra và ghi lại phiên bản firmware tại **`Sys info → Info`** trên màn hình AI08 *(KHÔNG cập nhật firmware, KHÔNG reset nhà máy, KHÔNG xóa khuôn mặt)*.
2. Kiểm tra ngày giờ hệ thống trên AI08 khớp giờ Việt Nam (`UTC+7`) — sai ngày giờ quá xa sẽ làm lỗi xác minh chứng chỉ TLS!
3. Vào **`Menu → Server`** và cài đặt:
   - `Server Req`: **`Yes`**
   - `Use domainNm`: **`Yes`**
   - `DomainNm`: **`<ten-service>.onrender.com`** *(không gõ `https://`, không gõ `/pub/chat` trừ khi firmware có ô Path riêng)*
   - `SerPortNo`: **`443`**
   - `Heartbeat`: **`3`** (hoặc giữ nguyên mặc định hiện tại)
   - Nếu firmware có thêm ô `Protocol` / `SSL` / `Path`: chọn `WSS` / bật `SSL`, Path `/pub/chat`.
4. Lưu cài đặt và theo dõi **Render Logs** (tìm các dòng `[FACE-DIAG]`).

---

## 5. Bước 7 — Danh sách 12 bước kiểm thử chức năng thực tế

| # | Hạng mục kiểm thử | Cách xác minh |
|---|---|---|
| 1 | AI08 kết nối trực tiếp Render | Render Logs hiện `[FACE-DIAG] ... HANDSHAKE_101 proto='https' path='/pub/chat'` và `CONNECT` |
| 2 | Server xác nhận thiết bị | Log hiện `[FACE-DIAG] ... REGISTER sn='ZXQL19027433' allowed=True` |
| 3 | Nhận diện người dùng ID `2` (`van`) | Đứng trước AI08; log hiện `FACE_RECOGNITION user_id='2' name='van' registered=True` |
| 4 | Kiểm tra ID, tên, thời gian | Kiểm tra `date`, `mode='8'`, và log `FRESH_FACE session_created=True` |
| 5 | Đồng bộ ảnh (nếu có) | Kiểm tra `GET /api/users/2/avatar` (log không bao giờ in Base64 ảnh) |
| 6 | Gửi lệnh đọc an toàn Server → AI08 | Gọi `POST /api/face/test-command` với `{"cmd":"getdevinfo"}` hoặc `{"cmd":"getuserlist","params":{"stn":true}}` (header `X-API-Key`) |
| 7 | Kiểm tra Firebase | Mở Firebase Console kiểm tra `rooms/room_1/state/session` và `rooms/room_1/face_logs/*` |
| 8 | Kiểm tra Mobile App | Trỏ App tới `https://<ten-service>.onrender.com` + `API Key`, kiểm tra hiển thị phiên của `van` |
| 9 | Tắt Laptop | Tắt hoàn toàn laptop chạy server LAN cũ, quét lại mặt trên AI08 → kiểm tra Firebase/App vẫn cập nhật |
| 10 | Khởi động lại AI08 | Rút/cấp nguồn lại AI08 |
| 11 | Tự kết nối lại Render | Kiểm tra `GET /api/face/diagnostics` thấy `reconnect_count >= 1` và `online: true` |
| 12 | Render restart & cold start | Nhấn Manual Restart trên Render (và thử sau khi ngủ đông) → theo dõi thời gian AI08 tự nối lại & ghi log |

---

## 6. Bước 8 — Chẩn đoán nếu AI08 không bắt tay được WSS

Kiểm tra theo đúng thứ tự, **không tắt xác minh chứng chỉ TLS**:
1. **Không thấy log nào trên Render khi AI08 kết nối**: kiểm tra Wi-Fi trên AI08 có Internet, DNS phân giải được `<ten-service>.onrender.com`, và kiểm tra xem AI08 có đang bật Wi-Fi đúng mạng không.
2. **Thấy `[FACE-DIAG] NON_WS_HTTP` (HTTP 426)**: AI08 đã qua được TLS/HTTPS cổng 443 nhưng gửi HTTP request thường thay vì WebSocket Upgrade → xem xét giao thức **HTTPS polling (`aifacehttphttps`)** của TIMY.
3. **Laptop PASS `verify_render_wss.py` nhưng AI08 báo offline / không xuất hiện trên Render Logs**:
   - Kiểm tra ngày giờ trên AI08 (lệch năm sẽ rớt TLS).
   - Kiểm tra firmware trong `Sys info → Info`: nhiều firmware AI08 chỉ dùng `ws://` thuần (không có TLS client hoặc chỉ hỗ trợ TLS 1.0/1.1 cũ bị Render từ chối, thiếu SNI, hoặc thiếu Root CA của Let's Encrypt / Google Trust Services mà Render đang cấp).
   - Nếu muốn phân biệt nhanh tại chỗ xem AI08 gửi gói TLS `ClientHello` hay `ws://` thuần khi đặt `SerPortNo = 443`, chạy `Server/tools/test_ai08_wss_local.py --port 443` trên mạng LAN.
4. **Quyết định cuối**:
   - Nếu tất cả 12 bước PASS ổn định → chốt **AI08 kết nối trực tiếp Render** (tắt `SB_RENDER_TEST_SAFE_MODE=0` khi chuyển sang vận hành thật, cân nhắc nâng gói Starter $7/tháng để tránh ngủ đông và gắn Persistent Disk cho SQLite).
   - Nếu xác định rõ firmware AI08 không hỗ trợ TLS 1.2+/SNI/CA của Render → chuyển sang **VPS Linux IPv4 Việt Nam** mở trực tiếp cổng `7788` (và `8088`).
