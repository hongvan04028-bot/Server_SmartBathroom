# HƯỚNG DẪN TRIỂN KHAI SMART BATHROOM LÊN RENDER CLOUD SERVER

Tài liệu này hướng dẫn triển khai **Python Backend** (`Server/`), **Proxy hai chiều AI08** (`face_proxy/`), cấu hình **ESP32-S3**, **App React Native v4.0.0**, **Web UI**, bảo mật **GitHub / Firebase**, kế hoạch **21 Test Cases cho khóa luận** và phương án **Rollback về mạng LAN**.

---

## 1. Kiến trúc hệ thống mục tiêu (Render Cloud + Firebase)

```
                          INTERNET
                              │
                RENDER CLOUD SERVER (Python aiohttp)
                Single-port $PORT (TLS :443 tại Render Proxy)
                HTTP API + /health + /pub/chat + /ws/gateway + /ws/app + /music/*
                     │        │          │
                     │        │          └── Firebase / Firestore (smartbathroom / room_1)
                     │        │
                     │        └───────────── App React Native (Wi-Fi/4G/5G) & Web UI (HTTPS/WSS)
                     │
           ┌─────────┴──────────┐
           │                    │
       WSS/HTTPS :443       WSS :443 (X-Face-Proxy-Key)
           │                    │
       ESP32-S3 N16R8       face_proxy (Laptop test → Mini Linux / Raspberry Pi / Router)
       XiaoZhi AI               │
           │                WS :7788 (/pub/chat)
          UART                  │
           │                  AI08 (ai810_f80v_v4.25, ZXQL19027433)
      ESP32 DevKit V1
      Cảm biến & Relay
```

> **Nguyên tắc giữ nguyên bắt buộc**:
> - **Không** đưa Face Proxy lên ESP32-S3 (tránh ảnh hưởng PSRAM/CPU của XiaoZhi AI & WakeNet9).
> - **Không** thay đổi PCB, sơ đồ GPIO ESP32 DevKit V1, giao diện App v4.0.0 hay thiết bị AI08 firmware.
> - **Không** ghi đè hay xóa Server Node.js thử nghiệm (`https://sbface.onrender.com`); triển khai Python Backend như một Web Service staging riêng.

---

## 2. Phân loại dữ liệu bền vững trên Render Free (Ephemeral Disk)

Render Free xóa ổ đĩa cục bộ (`/tmp/...`) mỗi khi restart hoặc redeploy. Backend Python đã được chuẩn hóa để tách bạch rõ:

| Dữ liệu | Nguồn gốc bền vững (Authoritative) | Khả năng sống sót sau Render restart |
|---|---|---|
| Phiên đăng nhập (`session`), lịch sử nhận diện (`face_logs`) | Firestore `rooms/room_1/state/session`, `face_logs/*` | **100% bền vững** |
| Danh sách người dùng (`users/*`), cá nhân hóa (`profiles/*`) | Firestore `rooms/room_1/users/*`, `profiles/*` | **100% bền vững** |
| Ảnh đại diện người dùng (`user_avatars/*`) | Firestore `rooms/room_1/user_avatars/*` (tự nạp lại vào SQLite cache; chỉ truy cập qua `/api/users/{id}/avatar` có `X-API-Key`, **không** có URL công khai) | **100% bền vững** |
| Tombstone người dùng đã xóa (`deleted_users`) | Firestore `rooms/room_1/state/deleted_users` | **100% bền vững** |
| Danh mục & thư viện nhạc (`music_catalog`, `music_libraries/*`) | Firestore `state/music_catalog`, `music_libraries/*` (tự hydrate khi khởi động) | **100% bền vững** |
| Telemetry, lịch sử bơm, CCT, cảnh báo không khí, hiệu chuẩn | Firestore `state/telemetry`, `pump_logs/*`, `cct_logs/*`, `air_alerts/*`, `state/hardware_calibration` | **100% bền vững** |
| Hàng đợi tạm SQLite (`face_outbox.sqlite3`), cache nhạc `.ogg` | `/tmp/smartbathroom_data` (ephemeral cache) | Tự tái tạo an toàn (không chứa dữ liệu gốc) |

---

## 3. Kiểm tra bảo mật trước khi đẩy mã nguồn lên GitHub

Tuyệt đối **KHÔNG** commit các tệp bí mật lên GitHub (đã được chặn trong `Server/.gitignore` và `face_proxy/.gitignore`):
- `Server/server/config.json`
- `Server/server/serviceAccountKey.json`, `*firebase-adminsdk*.json`
- `face_proxy/config.json`
- `.env`, `*.sqlite3*`, `*.key`, `*.crt`, `*.pem`, `*.log`
- `S3/esp32_s3/main/bathroom/bathroom_lan_config.h` (chứa key thật)

Trước khi chạy `git push`, kiểm tra:
```powershell
git status --ignored
git grep -i "BEGIN PRIVATE KEY"
git grep -i "api_key" -- ":!*.example*" ":!tests/*"
```

### Bảo mật Firebase / Firestore Rules (Khuyến nghị kiểm tra trong Firebase Console)
Vì Backend Python kết nối Firestore qua **Firebase Admin SDK (Service Account)** (vượt qua client rules), toàn bộ App/Web nên đi qua Backend HTTP API (đã xác thực `X-API-Key`). Trong **Firestore → Rules**, đặt mặc định **từ chối truy cập công khai từ client không xác thực**:
```javascript
rules_version = '2';
service cloud.firestore {
  match /databases/{database}/documents {
    // Khóa toàn bộ truy cập client công khai; mọi ghi/đọc nhạy cảm đi qua Backend Python (Admin SDK)
    match /rooms/{roomId}/{document=**} {
      allow read, write: if false;
    }
  }
}
```
> Nếu App mobile vẫn cần đọc trực tiếp Firestore ở chế độ cloud thuần (khi không kết nối Backend), hãy chỉ cấp quyền đọc sau khi bật **Firebase Auth** (Email/Anonymous token gắn với `room_1`), **tuyệt đối không** để `allow read, write: if true;`.

---

## 4. Triển khai Python Backend Staging lên Render

1. **Sinh khóa bảo mật mới cho môi trường Cloud** (3 khóa độc lập, mỗi khóa >= 32 ký tự):
   ```powershell
   d:\Project_SmartBathroom\Server\.venv\Scripts\python.exe -c "import secrets; print('SB_API_KEY=' + secrets.token_urlsafe(32)); print('SB_GATEWAY_KEY=' + secrets.token_urlsafe(32)); print('SB_FACE_PROXY_KEY=' + secrets.token_urlsafe(32))"
   ```
2. **Tạo Web Service mới trên Render Dashboard** (giữ nguyên service `sbface` cũ để so sánh):
   - **Repository**: Repo GitHub chứa thư mục `Server/`
   - **Name**: `smart-bathroom-cloud-staging` (hoặc tên bạn chọn)
   - **Region**: `Singapore` (độ trễ thấp nhất từ Việt Nam)
   - **Runtime**: `Python 3`
   - **Root Directory**: `Server`
   - **Build Command**: `pip install -r requirements.txt -r requirements-online-music.txt`
   - **Start Command**: `python server/face_bridge.py --config /etc/secrets/config.json`
   - **Health Check Path**: `/health`
   - **Plan**: `Free` (không nâng cấp gói trả phí nếu chưa cần)
3. **Nạp Secret Files (khuyên dùng)** tại **Render → Environment → Secret Files**:
   - `/etc/secrets/serviceAccountKey.json`: nội dung tệp Firebase Service Account thật của dự án `smartbathroom`.
   - `/etc/secrets/config.json`: sao chép từ `Server/server/config.render.example.json`, thay `api_key`, `gateway_key`, `face_proxy_key` bằng 3 khóa vừa sinh.
   - *(Hoặc dùng biến môi trường `SB_CONFIG_JSON` và `SB_FIREBASE_SERVICE_ACCOUNT_JSON` nếu không dùng Secret Files.)*
4. **Cài biến môi trường** tại **Render → Environment → Environment Variables**:
   - `TZ=Asia/Ho_Chi_Minh`
   - `SB_DATA_DIR=/tmp/smartbathroom_data`
   - `SB_ALLOWED_DEVICE_IPS=*`
   - `SB_ALLOWED_DEVICE_SERIALS=ZXQL19027433`
   - `SB_RATE_LIMIT_RPM=300`
   - `SB_RENDER_TEST_SAFE_MODE=1` *(Bật trong giai đoạn kiểm thử để chặn xóa user & chặn kích hoạt máy bơm/vòi sen tự động; đổi thành `0` khi chốt vận hành chính thức.)*
   - `SB_FACE_PROXY_KEY=<khóa face_proxy_key vừa sinh>`
5. Nhấn **Deploy** và chờ trạng thái **Live**.

---

## 5. Kiểm tra tiền trạm WSS từ Laptop (Trước khi nối AI08)

Chạy script kiểm tra tự động (bắt buộc xác thực chứng chỉ TLS chuẩn):
```powershell
d:\Project_SmartBathroom\Server\.venv\Scripts\python.exe d:\Project_SmartBathroom\Server\tools\verify_render_wss.py `
  --domain <ten-service-render>.onrender.com `
  --sn ZXQL19027433 `
  --proxy-key "<SB_FACE_PROXY_KEY>"
```
Xác nhận **5/5 PASS**:
1. `[1/5 DNS]`: Phân giải IP hợp lệ.
2. `[2/5 TLS]`: Chứng chỉ TLS hợp lệ (TLSv1.2/1.3, khớp CN/SAN, chưa hết hạn).
3. `[3/5 HEALTH]`: `GET /health` → HTTP 200, `mode="render"`, `safe_mode=True`, `face_endpoint="/pub/chat"`.
4. `[4/5 HANDSHAKE]`: `wss://<domain>/pub/chat` → HTTP 101 Switching Protocols với `X-Face-Proxy-Key`.
5. `[5/5 PROTOCOL]`: `reg(sn='ZXQL19027433') -> result=True` và `PING/PONG` thành công.

---

## 6. Chạy Proxy hai chiều (`face_proxy`) và kiểm thử AI08 thật

1. Tạo cấu hình cục bộ từ mẫu:
   ```powershell
   Copy-Item d:\Project_SmartBathroom\face_proxy\config.example.json d:\Project_SmartBathroom\face_proxy\config.json
   ```
2. Điền vào `face_proxy\config.json`:
   - `cloud_wss_url`: `"wss://<ten-service-render>.onrender.com/pub/chat"`
   - `proxy_key`: đúng giá trị `SB_FACE_PROXY_KEY` trên Render
   - `allowed_device_serials`: `["ZXQL19027433"]`
3. Chạy Proxy:
   ```powershell
   d:\Project_SmartBathroom\Server\.venv\Scripts\python.exe d:\Project_SmartBathroom\face_proxy\face_proxy.py --config d:\Project_SmartBathroom\face_proxy\config.json
   ```
4. Cấu hình trên màn hình AI08 (**Menu → Comm → Server**):
   - `Server Req`: `Yes`
   - `Use domainNm`: `No`
   - `Server IP`: IP máy chạy Proxy (ví dụ `192.168.137.001` khi dùng Mobile Hotspot laptop)
   - `SerPortNo`: `7788`
   - `Heartbeat`: `3`
   - `Server approval`: `No`
5. Kiểm tra lệnh đọc an toàn từ Render xuống AI08 (không làm thay đổi dữ liệu):
   ```powershell
   Invoke-RestMethod -Method Post `
     -Uri "https://<ten-service-render>.onrender.com/api/face/test-command" `
     -Headers @{ "X-API-Key" = "<SB_API_KEY>"; "Content-Type" = "application/json" } `
     -Body '{"sn":"ZXQL19027433","cmd":"getuserlist"}'
   ```
6. Kiểm tra chẩn đoán bảo mật (không chứa Base64/ảnh):
   ```powershell
   Invoke-RestMethod -Uri "https://<ten-service-render>.onrender.com/api/face/diagnostics" -Headers @{ "X-API-Key" = "<SB_API_KEY>" }
   Invoke-RestMethod -Uri "http://127.0.0.1:7789/metrics"
   ```

---

## 7. Giải pháp chạy Proxy độc lập (Khi tắt Laptop — Giai đoạn Production)

So sánh kỹ thuật 3 phương án để hệ thống tự vận hành 24/7 không cần laptop:

| Tiêu chí | Phương án A: Router cài OpenWrt | Phương án B: Mini Linux Gateway / Raspberry Pi Zero 2W *(Khuyến nghị)* | Phương án C: VPS + WireGuard VPN |
|---|---|---|---|
| **Chi phí phần cứng / tháng** | Thấp nếu đã có router flash được OpenWrt (~300k–700k, 0đ/tháng) | ~450k–650k (Pi Zero 2W / Orange Pi Zero 2W + nguồn 5V), 0đ/tháng | 100k–150k/tháng + vẫn cần thiết bị LAN làm VPN client |
| **Tài nguyên RAM / Flash** | Hạn chế (router rẻ chỉ 8–16MB Flash, khó cài Python + OpenSSL CA đầy đủ) | Dư dả (512MB RAM, thẻ nhớ 16GB, chạy Python 3 + `systemd` ổn định) | Dư dả trên VPS, nhưng tăng độ phức tạp mạng |
| **Độ tin cậy tự khởi động** | Tốt (`procd`) nếu đủ Flash | Rất cao (`systemd` + `install.sh` có sẵn, `Restart=always`, giới hạn `MemoryMax=128M`) | Phụ thuộc 2 lớp tunnel (VPN + WSS) |
| **Độ khó triển khai & bảo trì** | Trung bình – Cao (nguy cơ brick router nếu flash sai firmware) | **Dễ nhất** (chạy 1 lệnh `sudo ./face_proxy/install.sh`) | Cao (quản trị 2 server + NAT/firewall) |
| **Đề xuất cho khóa luận** | Phù hợp nếu sẵn router OpenWrt >= 32MB Flash / 128MB RAM | **Lựa chọn tối ưu số 1** cho bản demo & vận hành độc lập | Chỉ dùng nếu sau này bỏ Render sang tự host VPS |

---

## 8. Kết nối ESP32-S3, Mobile App và Web UI lên Render Cloud

### 8.1. ESP32-S3 N16R8 (chỉ thực hiện SAU KHI Render Staging & Proxy đã PASS)
- **Không** sửa PCB/GPIO hay đụng vào ESP32 DevKit V1.
- Đã chuẩn bị sẵn tệp mẫu: `S3/esp32_s3/main/bathroom/bathroom_lan_config.render.example.h`.
- `bathroom_lan_socket.h` đã hỗ trợ sẵn `wss://` (TLS với `esp_crt_bundle_attach`, cổng 443, tự đổi `wss://.../ws/gateway` → `https://...` cho Online Music) và đã nâng `esp_transport_connect` timeout lên `8000 ms` cho WSS Cloud.
- Khi chuyển sang Cloud:
  1. Sao lưu tệp `bathroom_lan_config.h` hiện tại (LAN).
  2. Điền URL `wss://<ten-service-render>.onrender.com/ws/gateway` và `SB_GATEWAY_KEY` từ tệp mẫu vào `bathroom_lan_config.h`.
  3. Build & flash lại ESP32-S3, sau đó đo và so sánh `free_heap`, `free_psram`, `min_free_heap` và độ trễ XiaoZhi AI trước/sau chuyển Cloud.

### 8.2. App React Native v4.0.0 (`App/mobile`) & Web UI (`Server/web/index.html`)
- **Web UI**: Mở trực tiếp `https://<ten-service-render>.onrender.com/` và nhập `SB_API_KEY` (toàn bộ API dùng đường dẫn tương đối, tương thích HTTPS sẵn).
- **App Mobile v4.0.0**: Không cần sửa giao diện hay đổi màn hình. Trong màn hình **Cài đặt nâng cao**:
  - Chọn chế độ kết nối trực tiếp Backend (`lan` / Server URL).
  - Nhập `Server URL`: `https://<ten-service-render>.onrender.com` (App `client.cjs` tự nâng cấp sang `wss://<domain>/ws/app` cho real-time WebSocket).
  - Nhập `API Key`: giá trị `SB_API_KEY` trên Render.
  - Kiểm thử hoạt động trên cả **Wi-Fi ngoài nhà** và **4G/5G**.

---

## 9. Kế hoạch kiểm thử khóa luận (21 Test Cases)

| ID | Hạng mục kiểm thử | Trạng thái | Ghi chú / Chỉ số đo |
|---|---|---|---|
| TC01 | Render `/health` & `/healthz` phản hồi HTTP 200 | Đã test mô phỏng (`PASS`) — Chờ test Render thật | Latency (ms), `mode=render` |
| TC02 | Kiểm tra DNS & TLS 1.2/1.3 (verify CA nghiêm ngặt) | Chờ chạy `verify_render_wss.py` trên Render thật | TLS version, Issuer, Expiry |
| TC03 | Handshake `wss://<domain>/pub/chat` với `X-Face-Proxy-Key` hợp lệ | Đã test mô phỏng (`PASS`) — Chờ test Render thật | HTTP 101, Handshake ms |
| TC04 | Từ chối `X-Face-Proxy-Key` sai/thiếu (`401`) & serial lạ | Đã test mô phỏng (`PASS`) — Chờ test Render thật | HTTP 401 / WS 1008 |
| TC05 | `face_proxy` kết nối AI08 thật (`WS :7788`) & chuyển tiếp `reg` | Chờ test AI08 thật | Latency `reg` (ms) |
| TC06 | Nhận diện người dùng ID 2 thật → `sendlog` toàn vẹn lên Render | Chờ test AI08 thật | Payload bytes, Latency ms |
| TC07 | Lưu `session` + `face_logs` vào Firestore `room_1` | Đã test mô phỏng (`PASS`) — Chờ test Render thật | Kiểm tra Firebase Console |
| TC08 | Đồng bộ danh sách người dùng (`getuserlist` / `senduser`) & ảnh đại diện | Đã test mô phỏng (`PASS`) — Chờ test AI08 thật | `has_avatar=True`, private API |
| TC09 | Gửi lệnh đọc an toàn từ Render → Proxy → AI08 (`getdevinfo`, `getuserlist`) | Đã test mô phỏng (`PASS`) — Chờ test AI08 thật | `ok=True`, RTT (ms) |
| TC10 | Chế độ an toàn `SB_RENDER_TEST_SAFE_MODE=1` chặn xóa user & chặn bật bơm | Đã test mô phỏng (`PASS`) — Chờ test Render thật | HTTP 403 |
| TC11 | Không giả mạo ACK khi Render ngắt kết nối / mất mạng | Đã test mô phỏng (`PASS`) — Chờ test thật | AI08 giữ log & gửi lại |
| TC12 | Tái khởi động AI08 → tự kết nối lại Proxy → Render | Chờ test AI08 thật | Thời gian reconnect (s) |
| TC13 | Render cold start / restart → giữ bền vững users, avatars, playlists, catalog | Đã test mô phỏng xóa SQLite (`PASS`) — Chờ test Render thật | Thời gian wake (s) |
| TC14 | Bảo mật log: không lộ Base64 ảnh, dữ liệu khuôn mặt, API/Proxy key | Đã test mô phỏng (`PASS`) — Chờ kiểm tra log thật | Kiểm tra Render + Proxy logs |
| TC15 | ESP32-S3 kết nối `wss://<domain>/ws/gateway` ổn định + giữ nguyên PSRAM | Chờ flash cấu hình Cloud lên S3 | Free heap / PSRAM / XiaoZhi AI |
| TC16 | Điều khiển đèn CCT Auto/Manual (UTC+7), RGB, quạt từ App qua 4G/5G | Chờ test tích hợp toàn hệ thống | Độ trễ điều khiển (ms) |
| TC17 | Điều khiển bồn tắm 4 mức / vòi sen ON-OFF & an toàn cục bộ DevKit (khi `SAFE_MODE=0`) | Chờ test khi tắt Safe Mode | Xác nhận dừng an toàn |
| TC18 | Cảnh báo MQ135 (`1200/1800`) + còi + quạt tự động đồng bộ lên Cloud/App | Chờ test tích hợp toàn hệ thống | Thời gian đồng bộ cảnh báo |
| TC19 | Nhạc trực tuyến `/music/*` qua HTTPS từ Render xuống ESP32-S3 | Chờ test trên Render thật | Thời gian đệm & phát nhạc |
| TC20 | Độ bền chạy dài hạn (`face_proxy` + Render + AI08) & RSS RAM | Chờ chạy soak test thực tế | RSS KB, reconnect count |
| TC21 | Vận hành độc lập khi tắt laptop (Proxy trên Raspberry Pi / Mini Linux) | Chờ triển khai phần cứng Proxy độc lập | Boot-to-ready time (s) |

---

## 10. Kế hoạch quay lui về mạng LAN (Rollback Plan — < 2 phút)

Hệ thống LAN cục bộ **không bị phá vỡ** bởi bất kỳ chỉnh sửa Cloud nào:
1. **Server**: Chạy lại đúng lệnh LAN cũ với `Server/server/config.json` (không đặt `PORT` → tự động mở lại song song HTTP `:8088` và Face WS `:7788`).
2. **AI08**: Chỉ cần đảm bảo `Server IP` trỏ về IP laptop chạy Server LAN, cổng `7788` (không cần đổi nếu chạy trên cùng laptop Hotspot `192.168.137.1`, chỉ tắt `face_proxy` và bật `face_bridge.py`).
3. **ESP32-S3**: Khôi phục tệp `bathroom_lan_config.h` bản sao lưu LAN (`ws://192.168.137.1:8088/ws/gateway`) và flash lại.
4. **App Mobile**: Đổi lại `Server URL` về `http://192.168.137.1:8088` và `API Key` bản LAN trong Cài đặt nâng cao.
5. **Render Staging**: Có thể Suspend service trên Render Dashboard bất kỳ lúc nào mà không ảnh hưởng dữ liệu Firestore hay thiết bị phần cứng.
