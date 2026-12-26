# Rust Media Downloader

Ứng dụng tải video/MP3 (`yt-dlp` + `ffmpeg`) và quét video MP4 / HLS / DASH kiểu Spider (BFS + cross-origin iframe/OOPIF + CDP Network Sniffer + chặn quảng cáo).

## 1. Host giao diện trên GitHub Pages

GitHub Pages chỉ host được file tĩnh (`index.html`), không chạy được server Rust / `yt-dlp` / `ffmpeg` trực tiếp. Repo đã cấu hình sẵn workflow GitHub Actions và giao diện có thanh **Backend URL** để nối tới server Rust của bạn.

1. Tạo repo mới trên GitHub và đẩy thư mục `rust-ytdl` lên nhánh `main`:
   ```bash
   git init
   git add .
   git commit -m "Initial commit"
   git branch -M main
   git remote add origin https://github.com/<tai-khoan>/<ten-repo>.git
   git push -u origin main
   ```
2. Vào **Settings → Pages → Source**, chọn **GitHub Actions**.
3. Workflow `.github/workflows/pages.yml` sẽ tự động deploy giao diện lên:
   `https://<tai-khoan>.github.io/<ten-repo>/`

## 2. Kết nối Backend cho trang GitHub Pages

### Cách 1: Chạy miễn phí trên máy cá nhân (qua Cloudflare Tunnel)
1. Mở server Rust trên máy bạn:
   ```powershell
   .\target\release\rust-ytdl.exe
   ```
2. Mở Cloudflare Tunnel trỏ tới cổng `3000`:
   ```powershell
   cloudflared tunnel --url http://127.0.0.1:3000
   ```
3. Dán URL `https://xxx.trycloudflare.com` vào ô **Backend** trên trang GitHub Pages rồi bấm **Lưu & Kiểm tra**.

*(Nếu chỉ dùng trên chính máy đang chạy `rust-ytdl.exe`, bạn có thể nhập `http://127.0.0.1:3000` — backend đã bật sẵn CORS + Private Network Access.)*

### Cách 2: Deploy Backend 24/7 bằng Docker (Render / Railway / Fly.io / VPS)
Repo đã có sẵn `Dockerfile` cài đủ `ffmpeg`, `chromium`, `yt-dlp` và cấu hình `HOST=0.0.0.0`, `PORT=3000`, `CHROME_BIN=/usr/bin/chromium`:
```bash
docker build -t rust-ytdl .
docker run -d -p 3000:3000 --name rust-ytdl rust-ytdl
```
Sau đó dán URL HTTPS của service cloud vào ô **Backend** trên trang GitHub Pages.

### Cách 3: Chạy local thuần (không cần GitHub Pages)
```powershell
cargo run --release
```
Mở thẳng `http://127.0.0.1:3000` — giao diện tự dùng Backend cùng server.

## Mẹo chia sẻ link cấu hình sẵn

Bạn có thể gắn tham số `?api=` vào URL GitHub Pages để tự lưu và kết nối Backend:
```
https://<tai-khoan>.github.io/<ten-repo>/?api=https://your-backend-url
```

## Biến môi trường

| Biến | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Địa chỉ lắng nghe (dùng `0.0.0.0` trong Docker/VPS) |
| `PORT` | `3000` | Cổng HTTP |
| `CHROME_BIN` | tự dò | Đường dẫn Chrome/Chromium/Edge cho CDP/AJAX Sniffer |
