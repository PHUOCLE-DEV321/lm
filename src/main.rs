use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes;
use futures_core::Stream;
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use reqwest::header::{ACCEPT, ACCEPT_LANGUAGE, ORIGIN, REFERER};
use serde::{Deserialize, Serialize};
use tokio::{process::Command, sync::Semaphore, task::JoinSet, time::timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::io::ReaderStream;
use tower_http::cors::CorsLayer;
use url::Url;

const INDEX_HTML: &str = include_str!("../index.html");
const MAX_CONCURRENT_JOBS: usize = 2; // Giới hạn số job yt-dlp/ffmpeg chạy song song
const INFO_TIMEOUT_SECS: u64 = 30;
const DOWNLOAD_TIMEOUT_SECS: u64 = 300;
const SCAN_TIMEOUT_SECS: u64 = 25;
const MAX_HTML_BYTES: usize = 10 * 1024 * 1024;
const MAX_SCAN_RESULTS: usize = 100;
const HEAD_PROBE_TIMEOUT_SECS: u64 = 4;
const HEAD_PROBE_CONCURRENCY: usize = 8;
const SPIDER_TOTAL_TIMEOUT_SECS: u64 = 60;
const SPIDER_PAGE_TIMEOUT_SECS: u64 = 10;
const SPIDER_MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
const SPIDER_CONCURRENCY: usize = 6;
const MAX_SPIDER_DEPTH: usize = 3;
const MAX_SPIDER_PAGES: usize = 100;
const MAX_SCRIPTS_PER_PAGE: usize = 5;
const MAX_SCRIPT_BYTES: usize = 1024 * 1024;

struct AppState {
    download_semaphore: Arc<Semaphore>,
    job_counter: AtomicU64,
    http_client: reqwest::Client,
}

#[derive(Deserialize)]
struct InfoRequest {
    url: String,
}

#[derive(Serialize)]
struct InfoResponse {
    title: String,
    uploader: String,
    duration: Option<u64>,
    thumbnail: Option<String>,
    qualities: Vec<u32>,
}

#[derive(Deserialize)]
struct DownloadQuery {
    url: String,
    mode: String, // "mp4" | "mp3"
    quality: Option<u32>,
    title: Option<String>,
}

#[derive(Deserialize)]
struct ScanRequest {
    url: String,
    max_depth: Option<usize>,
    max_pages: Option<usize>,
    ajax_mode: Option<bool>,
}

#[derive(Serialize)]
struct Mp4File {
    url: String,
    filename: String,
    size: Option<u64>,
    source_page: String,
    kind: String, // "mp4" | "hls"
    is_ad: bool,
}

#[derive(Serialize)]
struct ScanResponse {
    page_url: String,
    page_title: String,
    pages_scanned: usize,
    iframes_scanned: usize,
    ajax_used: bool,
    ytdlp_used: bool,
    files: Vec<Mp4File>,
}

#[derive(Deserialize)]
struct DownloadMp4Query {
    url: String,
    referer: Option<String>,
    filename: Option<String>,
    kind: Option<String>,
}

struct AppError(StatusCode, String);

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(serde_json::json!({ "error": self.1 })),
        )
            .into_response()
    }
}

/// Stream file về trình duyệt và tự xóa thư mục tạm khi stream xong hoặc bị hủy
struct CleanupStream {
    inner: Option<ReaderStream<tokio::fs::File>>,
    temp_dir: PathBuf,
}

impl Stream for CleanupStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut().inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_next(cx),
            None => Poll::Ready(None),
        }
    }
}

impl Drop for CleanupStream {
    fn drop(&mut self) {
        // Đóng file handle trước khi xóa thư mục (tránh lỗi lock file trên Windows)
        self.inner.take();
        let dir = self.temp_dir.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                for _ in 0..5 {
                    if tokio::fs::remove_dir_all(&dir).await.is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            });
        } else {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn is_valid_url(url: &str) -> bool {
    let u = url.trim();
    !u.is_empty()
        && u.len() <= 2048
        && (u.starts_with("http://") || u.starts_with("https://"))
        && !u.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn sanitize_filename(name: &str, ext: &str) -> String {
    let clean: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == ' ' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = clean.trim().trim_matches('_');
    let stem: String = if trimmed.is_empty() {
        "media".to_string()
    } else {
        trimmed.chars().take(80).collect()
    };
    format!("{stem}.{ext}")
}

fn make_temp_dir(counter: &AtomicU64) -> PathBuf {
    let id = counter.fetch_add(1, Ordering::Relaxed);
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    std::env::temp_dir().join(format!("rust-ytdl-{ts}-{id}"))
}

async fn find_media_file(dir: &Path) -> Result<PathBuf, AppError> {
    let mut entries = tokio::fs::read_dir(dir).await.map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Không đọc được thư mục tạm: {e}"),
        )
    })?;

    while let Some(entry) = entries.next_entry().await.map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Lỗi duyệt thư mục tạm: {e}"),
        )
    })? {
        let path = entry.path();
        if path.is_file() {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if name.starts_with("media.") && !name.ends_with(".part") && !name.ends_with(".ytdl")
                {
                    return Ok(path);
                }
            }
        }
    }

    Err(AppError(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Không tìm thấy file sau khi xử lý.".to_string(),
    ))
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

const STANDARD_QUALITIES: &[u32] = &[360, 480, 720, 1080, 1440, 2160, 4320];

fn parse_quality_from_note(note: &str) -> Option<u32> {
    let digits: String = note.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    let rest = &note[digits.len()..];
    if rest.starts_with('p') || rest.starts_with('P') {
        digits.parse::<u32>().ok()
    } else {
        None
    }
}

fn parse_quality_tier(f: &serde_json::Value) -> Option<u32> {
    let vcodec = f["vcodec"].as_str()?;
    if vcodec == "none" || f["ext"].as_str() == Some("mhtml") {
        return None;
    }

    // Ưu tiên format_note (vd: "2160p60", "1440p60") để nhận đúng cả video ultrawide
    if let Some(q) = f["format_note"].as_str().and_then(parse_quality_from_note) {
        if STANDARD_QUALITIES.contains(&q) {
            return Some(q);
        }
    }

    // Dùng cạnh ngắn min(width, height) để nhận đúng video dọc/4:5/vuông (vd: 1440x1800 -> 1440p, 2160x3840 -> 2160p)
    let short_side = match (f["width"].as_u64(), f["height"].as_u64()) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some(w.min(h) as u32),
        (_, Some(h)) if h > 0 => Some(h as u32),
        (Some(w), _) if w > 0 => Some(w as u32),
        _ => None,
    }?;

    STANDARD_QUALITIES.contains(&short_side).then_some(short_side)
}

async fn api_info(Json(payload): Json<InfoRequest>) -> Result<Json<InfoResponse>, AppError> {
    let url = payload.url.trim();
    if !is_valid_url(url) {
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            "URL không hợp lệ.".to_string(),
        ));
    }

    let mut cmd = Command::new("yt-dlp");
    cmd.args([
        "--dump-single-json",
        "--no-playlist",
        "--no-warnings",
        "--skip-download",
        "--",
        url,
    ])
    .kill_on_drop(true);

    let output = timeout(Duration::from_secs(INFO_TIMEOUT_SECS), cmd.output())
        .await
        .map_err(|_| {
            AppError(
                StatusCode::GATEWAY_TIMEOUT,
                "Quá thời gian lấy thông tin video.".to_string(),
            )
        })?
        .map_err(|e| {
            AppError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Không chạy được yt-dlp (đã cài vào PATH chưa?): {e}"),
            )
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            format!("yt-dlp lỗi: {}", stderr.trim()),
        ));
    }

    let meta: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Không đọc được JSON từ yt-dlp: {e}"),
        )
    })?;

    let title = meta["title"].as_str().unwrap_or("video").to_string();
    let uploader = meta["uploader"]
        .as_str()
        .or_else(|| meta["channel"].as_str())
        .unwrap_or("Unknown")
        .to_string();
    let duration = meta["duration"].as_u64();
    let thumbnail = meta["thumbnail"].as_str().map(String::from);

    let mut found = BTreeSet::new();
    if let Some(formats) = meta["formats"].as_array() {
        for f in formats {
            if let Some(q) = parse_quality_tier(f) {
                found.insert(q);
            }
        }
    }

    let mut qualities: Vec<u32> = found.into_iter().rev().collect();
    if qualities.is_empty() {
        qualities = vec![720, 360];
    }

    Ok(Json(InfoResponse {
        title,
        uploader,
        duration,
        thumbnail,
        qualities,
    }))
}

async fn api_download(
    State(state): State<Arc<AppState>>,
    Query(query): Query<DownloadQuery>,
) -> Result<Response, AppError> {
    let url = query.url.trim();
    if !is_valid_url(url) {
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            "URL không hợp lệ.".to_string(),
        ));
    }

    if query.mode != "mp4" && query.mode != "mp3" {
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            "mode phải là 'mp4' hoặc 'mp3'.".to_string(),
        ));
    }

    // Chờ slot xử lý để không làm quá tải CPU/ổ cứng
    let _permit = state
        .download_semaphore
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| AppError(StatusCode::SERVICE_UNAVAILABLE, "Server đang bận.".into()))?;

    let temp_dir = make_temp_dir(&state.job_counter);
    tokio::fs::create_dir_all(&temp_dir).await.map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Không tạo được thư mục tạm: {e}"),
        )
    })?;

    let output_template = temp_dir.join("media.%(ext)s");
    let mut cmd = Command::new("yt-dlp");
    cmd.args(["--no-playlist", "--no-warnings"])
        .arg("-o")
        .arg(&output_template)
        .kill_on_drop(true);

    if query.mode == "mp3" {
        cmd.args(["-x", "--audio-format", "mp3", "--audio-quality", "0"]);
    } else {
        let q = query.quality.unwrap_or(720).clamp(144, 4320);
        // -S res:{q} so sánh theo cạnh ngắn (hỗ trợ cả video ngang lẫn dọc/4:5).
        // Ưu tiên vcodec:h264 (H.264 -> VP9, tránh AV1 vốn Windows Media Player mặc định không phát được) và giữ nguyên 4K/2K.
        let sort = format!("res:{q},vcodec:h264,ext:mp4:m4a");
        cmd.args(["-S", &sort, "-f", "bv*+ba/b", "--merge-output-format", "mp4"]);
    }

    cmd.args(["--", url]);

    let run_result = timeout(Duration::from_secs(DOWNLOAD_TIMEOUT_SECS), cmd.output()).await;
    let output = match run_result {
        Ok(Ok(out)) => out,
        Ok(Err(e)) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(AppError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Lỗi thực thi yt-dlp: {e}"),
            ));
        }
        Err(_) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(AppError(
                StatusCode::GATEWAY_TIMEOUT,
                "Quá thời gian tải và ghép file.".to_string(),
            ));
        }
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            format!("Tải thất bại: {stderr}"),
        ));
    }

    // Giải phóng slot CPU sớm ngay khi tải + ghép xong, trước khi stream file về client
    drop(_permit);

    let file_path = match find_media_file(&temp_dir).await {
        Ok(p) => p,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(e);
        }
    };

    let file = match tokio::fs::File::open(&file_path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(AppError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Không mở được file đã tải: {e}"),
            ));
        }
    };

    let file_size = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    let ext = file_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or(&query.mode);
    let content_type = match ext {
        "mp3" => "audio/mpeg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    };

    let download_name = sanitize_filename(query.title.as_deref().unwrap_or("media"), ext);
    let stream = CleanupStream {
        inner: Some(ReaderStream::new(file)),
        temp_dir,
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type))
        .header(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&format!("attachment; filename=\"{download_name}\""))
                .unwrap_or_else(|_| HeaderValue::from_static("attachment; filename=\"media.bin\"")),
        );

    if file_size > 0 {
        if let Ok(len_val) = HeaderValue::from_str(&file_size.to_string()) {
            builder = builder.header(header::CONTENT_LENGTH, len_val);
        }
    }

    builder.body(Body::from_stream(stream)).map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Lỗi tạo response: {e}"),
        )
    })
}

fn unescape_for_scan(input: &str) -> String {
    input
        .replace(r"\/", "/")
        .replace(r"\u002F", "/")
        .replace(r"\u002f", "/")
        .replace(r"\x2F", "/")
        .replace(r"\x2f", "/")
        .replace(r"\u0026", "&")
        .replace(r"\x26", "&")
        .replace("&amp;", "&")
        .replace(r"\u003A", ":")
        .replace(r"\u003a", ":")
        .replace(r"\x3A", ":")
        .replace(r"\x3a", ":")
        .replace(r"\u003F", "?")
        .replace(r"\u003f", "?")
        .replace(r"\u003D", "=")
        .replace(r"\u003d", "=")
}

fn decode_percent_url(raw: &str) -> String {
    let re = Regex::new(r"(?i)%3A|%2F|%3F|%3D|%26").expect("valid percent regex");
    re.replace_all(raw, |caps: &regex::Captures| {
        match caps[0].to_ascii_lowercase().as_str() {
            "%3a" => ":",
            "%2f" => "/",
            "%3f" => "?",
            "%3d" => "=",
            "%26" => "&",
            other => other,
        }
        .to_string()
    })
    .into_owned()
}

fn is_mp4_url(u: &Url) -> bool {
    if !matches!(u.scheme(), "http" | "https") {
        return false;
    }
    let path_lower = u.path().to_ascii_lowercase();
    if path_lower.ends_with(".m3u8")
        || path_lower.ends_with(".mpd")
        || path_lower.ends_with(".ts")
    {
        return false;
    }
    if path_lower.ends_with(".mp4") {
        return true;
    }
    u.query()
        .map(|q| q.to_ascii_lowercase().contains(".mp4"))
        .unwrap_or(false)
}

fn is_non_mp4_media_or_image(path_lower: &str) -> bool {
    const EXCLUDED: &[&str] = &[
        ".webm", ".ogg", ".ogv", ".m3u8", ".mpd", ".mp3", ".wav", ".jpg", ".jpeg", ".png", ".webp",
        ".gif",
    ];
    EXCLUDED.iter().any(|ext| path_lower.ends_with(ext))
}

fn is_static_asset(path_lower: &str) -> bool {
    const STATIC_EXTS: &[&str] = &[
        ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico", ".css", ".woff", ".woff2", ".ttf",
        ".eot", ".pdf", ".zip", ".rar", ".7z", ".tar", ".gz", ".mp3", ".wav", ".ogg", ".mp4",
        ".webm", ".mkv", ".avi", ".mov", ".exe", ".dmg", ".apk",
    ];
    STATIC_EXTS.iter().any(|ext| path_lower.ends_with(ext))
}

fn normalize_host(host: &str) -> String {
    let lower = host.to_ascii_lowercase();
    lower.strip_prefix("www.").unwrap_or(&lower).to_string()
}

fn is_same_site(u: &Url, root_host: &str) -> bool {
    let Some(host) = u.host_str() else {
        return false;
    };
    let h = normalize_host(host);
    h == root_host || h.ends_with(&format!(".{root_host}"))
}

fn is_video_likely_url(u: &Url) -> bool {
    let target = format!(
        "{}?{}",
        u.path().to_ascii_lowercase(),
        u.query().unwrap_or("").to_ascii_lowercase()
    );
    const KEYWORDS: &[&str] = &[
        "video", "watch", "play", "clip", "movie", "film", "episode", "media", "embed", "player",
        "view", "post", "gallery",
    ];
    KEYWORDS.iter().any(|kw| target.contains(kw))
}

fn extract_tag_attr(tag: &str, attr_name: &str) -> Option<String> {
    let pattern = format!(
        r#"(?i)(?:^|[\s<]){}\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+))"#,
        regex::escape(attr_name)
    );
    let re = Regex::new(&pattern).ok()?;
    let caps = re.captures(tag)?;
    let val = caps
        .get(1)
        .or_else(|| caps.get(2))
        .or_else(|| caps.get(3))?
        .as_str()
        .trim()
        .replace("&amp;", "&");
    (!val.is_empty()).then_some(val)
}

const AD_DOMAIN_KEYWORDS: &[&str] = &[
    "doubleclick.net",
    "googlesyndication.com",
    "googleadservices.com",
    "imasdk.googleapis.com",
    "exoclick.com",
    "exosrv.com",
    "juicyads.com",
    "trafficjunky.",
    "adsterra.",
    "popads.net",
    "popcash.net",
    "propellerads.",
    "taboola.com",
    "outbrain.com",
    "mgid.com",
    "viously.com",
    "sparteo.com",
    "criteo.",
    "adnxs.com",
    "teads.tv",
    "pubmatic.com",
    "rubiconproject.com",
    "smartadserver.com",
    "openx.net",
    "adsrvr.org",
    "adsystem.com",
    "adservice.",
    "adserver.",
    "syndication.",
    "adclick",
    "track.",
    "beacon.",
    "google-analytics.com",
    "googletagmanager.com",
];

const AD_PATH_KEYWORDS: &[&str] = &[
    "/ads/",
    "/ad/",
    "/adv/",
    "/advert",
    "preroll",
    "midroll",
    "postroll",
    "vast",
    "vpaid",
    "banner",
    "sponsor",
    "commercial",
    "ad_video",
    "ad-video",
    "promo_",
    "/promo/",
    "teaser",
    "preview_thumb",
    "hover_preview",
];

const CDP_BLOCKED_AD_PATTERNS: &[&str] = &[
    "*doubleclick.net*",
    "*googlesyndication.com*",
    "*googleadservices.com*",
    "*imasdk.googleapis.com*",
    "*exoclick.com*",
    "*exosrv.com*",
    "*juicyads.com*",
    "*trafficjunky.*",
    "*adsterra.*",
    "*popads.net*",
    "*popcash.net*",
    "*propellerads.*",
    "*taboola.com*",
    "*outbrain.com*",
    "*mgid.com*",
    "*viously.com*",
    "*sparteo.com*",
    "*criteo.*",
    "*adnxs.com*",
    "*teads.tv*",
    "*pubmatic.com*",
    "*rubiconproject.com*",
    "*smartadserver.com*",
    "*openx.net*",
    "*adsrvr.org*",
    "*google-analytics.com*",
    "*googletagmanager.com*",
];

const MIN_REAL_VIDEO_BYTES: u64 = 1024 * 1024;

fn is_ad_url(u: &Url) -> bool {
    let host = u.host_str().unwrap_or("").to_ascii_lowercase();
    if AD_DOMAIN_KEYWORDS.iter().any(|kw| host.contains(kw)) {
        return true;
    }
    let path_query = format!(
        "{}?{}",
        u.path().to_ascii_lowercase(),
        u.query().unwrap_or("").to_ascii_lowercase()
    );
    AD_PATH_KEYWORDS.iter().any(|kw| path_query.contains(kw))
}

fn is_hls_url(u: &Url) -> bool {
    if !matches!(u.scheme(), "http" | "https") {
        return false;
    }
    let path_lower = u.path().to_ascii_lowercase();
    if path_lower.ends_with(".m3u8") {
        return true;
    }
    u.query()
        .map(|q| q.to_ascii_lowercase().contains(".m3u8"))
        .unwrap_or(false)
}

fn parse_content_range_total(header_val: &str) -> Option<u64> {
    let (_, total_part) = header_val.rsplit_once('/')?;
    let total = total_part.trim();
    if total == "*" || total.is_empty() {
        return None;
    }
    total.parse::<u64>().ok().filter(|&n| n > 0)
}

fn is_dash_url(u: &Url) -> bool {
    if !matches!(u.scheme(), "http" | "https") {
        return false;
    }
    let path_lower = u.path().to_ascii_lowercase();
    if path_lower.ends_with(".mpd") {
        return true;
    }
    u.query()
        .map(|q| q.to_ascii_lowercase().contains(".mpd"))
        .unwrap_or(false)
}

fn origin_from_url(raw: &str) -> Option<String> {
    let parsed = Url::parse(raw).ok()?;
    let host = parsed.host_str()?;
    match parsed.port() {
        Some(port) => Some(format!("{}://{host}:{port}", parsed.scheme())),
        None => Some(format!("{}://{host}", parsed.scheme())),
    }
}

fn is_non_video_binary_ext(path_lower: &str) -> bool {
    const EXCLUDED: &[&str] = &[
        ".js", ".css", ".woff", ".woff2", ".zip", ".wasm", ".png", ".jpg", ".jpeg", ".webp",
    ];
    EXCLUDED.iter().any(|ext| path_lower.ends_with(ext))
}

fn sort_media_files(files: &mut [Mp4File]) {
    files.sort_by(|a, b| {
        let bucket = |f: &Mp4File| -> u8 {
            if f.is_ad {
                4
            } else if f.kind == "mp4" && f.size.unwrap_or(0) >= MIN_REAL_VIDEO_BYTES {
                0
            } else if f.kind == "hls" || f.kind == "dash" {
                1
            } else if f.size.is_none() {
                2
            } else {
                3
            }
        };
        let ba = bucket(a);
        let bb = bucket(b);
        ba.cmp(&bb).then_with(|| b.size.unwrap_or(0).cmp(&a.size.unwrap_or(0)))
    });
}

#[derive(Clone)]
struct Mp4Candidate {
    url: Url,
    kind: String, // "mp4" | "hls"
    size: Option<u64>,
    needs_content_type_check: bool,
}

struct SniffedMedia {
    url: Url,
    kind: String, // "mp4" | "hls"
    size: Option<u64>,
    referer: String,
}

struct CdpSniffResult {
    dom: Option<String>,
    media: Vec<SniffedMedia>,
}

struct CrawlLinks {
    pages: Vec<Url>,
    iframes: Vec<Url>,
    scripts: Vec<Url>,
}

struct CrawlItem {
    url: Url,
    referer: String,
    depth: usize,
    is_iframe: bool,
}

fn filename_from_url(u: &Url, idx: usize) -> String {
    u.path_segments()
        .and_then(|mut segs| segs.next_back())
        .map(|s| s.replace("%20", " "))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("video_{}.mp4", idx + 1))
}

fn strip_mp4_ext(name: &str) -> &str {
    let trimmed = name.trim();
    if trimmed.len() >= 4 && trimmed[trimmed.len() - 4..].eq_ignore_ascii_case(".mp4") {
        &trimmed[..trimmed.len() - 4]
    } else {
        trimmed
    }
}

fn extract_page_title(html: &str, fallback: &str) -> String {
    let re = Regex::new(r"(?is)<title[^>]*>(.*?)</title>").expect("valid title regex");
    let raw = match re.captures(html).and_then(|c| c.get(1)) {
        Some(m) => m.as_str(),
        None => return fallback.to_string(),
    };
    let decoded = raw
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">");
    let collapsed = decoded.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        fallback.to_string()
    } else {
        collapsed
    }
}

fn extract_mp4_candidates(html: &str, base_url: &Url) -> Vec<Mp4Candidate> {
    let mut seen = HashSet::new();
    let mut results: Vec<Mp4Candidate> = Vec::new();

    let mut push_candidate = |resolved: Url, kind: &str, needs_check: bool| -> bool {
        if results.len() >= MAX_SCAN_RESULTS {
            return false;
        }
        let key = resolved.as_str().to_string();
        if let Some(existing) = results.iter_mut().find(|c| c.url.as_str() == key) {
            if !needs_check {
                existing.needs_content_type_check = false;
            }
            if kind == "mp4" {
                existing.kind = "mp4".to_string();
            }
        } else if seen.insert(key) {
            results.push(Mp4Candidate {
                url: resolved,
                kind: kind.to_string(),
                size: None,
                needs_content_type_check: needs_check,
            });
        }
        results.len() < MAX_SCAN_RESULTS
    };

    // Detector 1: <video> / <source> tags
    let video_tag_re = Regex::new(r"(?is)<(?:video|source)\b[^>]*>").expect("valid video tag regex");
    for m in video_tag_re.find_iter(html) {
        let tag = m.as_str();
        let src = extract_tag_attr(tag, "src").or_else(|| extract_tag_attr(tag, "data-src"));
        let mime = extract_tag_attr(tag, "type")
            .unwrap_or_default()
            .to_ascii_lowercase();
        if let Some(raw_src) = src {
            if let Ok(resolved) = base_url.join(&raw_src) {
                let path_lower = resolved.path().to_ascii_lowercase();
                if matches!(resolved.scheme(), "http" | "https") {
                    if is_hls_url(&resolved) || mime.contains("mpegurl") {
                        if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                            return results;
                        }
                    } else if is_dash_url(&resolved) || mime.contains("dash+xml") {
                        if !is_ad_url(&resolved) && !push_candidate(resolved, "dash", false) {
                            return results;
                        }
                    } else if !is_non_mp4_media_or_image(&path_lower) {
                        let is_direct = is_mp4_url(&resolved) || mime.contains("video/mp4");
                        if !push_candidate(resolved, "mp4", !is_direct) {
                            return results;
                        }
                    }
                }
            }
        }
    }

    // Detector 2: <meta> og:video / twitter:player:stream
    let meta_tag_re = Regex::new(r"(?is)<meta\b[^>]*>").expect("valid meta tag regex");
    for m in meta_tag_re.find_iter(html) {
        let tag = m.as_str();
        let prop = extract_tag_attr(tag, "property")
            .or_else(|| extract_tag_attr(tag, "name"))
            .unwrap_or_default()
            .to_ascii_lowercase();
        if prop.contains("og:video") || prop.contains("twitter:player:stream") {
            if let Some(content) = extract_tag_attr(tag, "content") {
                if let Ok(resolved) = base_url.join(&content) {
                    if is_mp4_url(&resolved) {
                        if !push_candidate(resolved, "mp4", false) {
                            return results;
                        }
                    } else if is_hls_url(&resolved) {
                        if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                            return results;
                        }
                    } else if is_dash_url(&resolved)
                        && !is_ad_url(&resolved)
                        && !push_candidate(resolved, "dash", false)
                    {
                        return results;
                    }
                }
            }
        }
    }

    // Detector 3: HTML attributes
    let attr_re = Regex::new(
        r#"(?i)(?:src|href|data-src|data-video|data-video-src|data-mp4|data-url|data-file|content)\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'=<>`]+))"#,
    )
    .expect("valid attr regex");
    for caps in attr_re.captures_iter(html) {
        if let Some(m) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
            let cleaned = m.as_str().trim().replace("&amp;", "&");
            if let Ok(resolved) = base_url.join(&cleaned) {
                if is_mp4_url(&resolved) {
                    if !push_candidate(resolved, "mp4", false) {
                        return results;
                    }
                } else if is_hls_url(&resolved) {
                    if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                        return results;
                    }
                } else if is_dash_url(&resolved)
                    && !is_ad_url(&resolved)
                    && !push_candidate(resolved, "dash", false)
                {
                    return results;
                }
            }
        }
    }

    // Detector 4: Unescaped HTML/JS/JSON URLs (.mp4, .m3u8, .mpd)
    let unescaped = unescape_for_scan(html);

    let abs_re = Regex::new(
        r#"(?i)(?:https?:)?//[^\s"'<>\\)]+?\.(?:mp4|m3u8|mpd)(?:\?[^\s"'<>\\)]*)?"#,
    )
    .expect("valid abs media regex");
    for m in abs_re.find_iter(&unescaped) {
        if let Ok(resolved) = base_url.join(m.as_str().trim()) {
            if is_mp4_url(&resolved) {
                if !push_candidate(resolved, "mp4", false) {
                    return results;
                }
            } else if is_hls_url(&resolved) {
                if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                    return results;
                }
            } else if is_dash_url(&resolved)
                && !is_ad_url(&resolved)
                && !push_candidate(resolved, "dash", false)
            {
                return results;
            }
        }
    }

    let rel_re = Regex::new(
        r#"(?i)["'](/[^"'\s<>\\]+\.(?:mp4|m3u8|mpd)(?:\?[^"'\s<>\\]*)?)["']"#,
    )
    .expect("valid rel media regex");
    for caps in rel_re.captures_iter(&unescaped) {
        if let Some(m) = caps.get(1) {
            if let Ok(resolved) = base_url.join(m.as_str().trim()) {
                if is_mp4_url(&resolved) {
                    if !push_candidate(resolved, "mp4", false) {
                        return results;
                    }
                } else if is_hls_url(&resolved) {
                    if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                        return results;
                    }
                } else if is_dash_url(&resolved)
                    && !is_ad_url(&resolved)
                    && !push_candidate(resolved, "dash", false)
                {
                    return results;
                }
            }
        }
    }

    // Detector 5: Percent-encoded URLs
    let enc_re = Regex::new(
        r#"(?i)https?%3A%2F%2F[^\s"'<>\\&)]+?\.(?:mp4|m3u8|mpd)(?:%3F[^\s"'<>\\&)]*)?"#,
    )
    .expect("valid percent media regex");
    for m in enc_re.find_iter(html) {
        let decoded = decode_percent_url(m.as_str());
        if let Ok(resolved) = base_url.join(decoded.trim()) {
            if is_mp4_url(&resolved) {
                if !push_candidate(resolved, "mp4", false) {
                    return results;
                }
            } else if is_hls_url(&resolved) {
                if !is_ad_url(&resolved) && !push_candidate(resolved, "hls", false) {
                    return results;
                }
            } else if is_dash_url(&resolved)
                && !is_ad_url(&resolved)
                && !push_candidate(resolved, "dash", false)
            {
                return results;
            }
        }
    }

    results
}

#[cfg(test)]
fn extract_mp4_urls(html: &str, base_url: &Url) -> Vec<Url> {
    extract_mp4_candidates(html, base_url)
        .into_iter()
        .filter(|c| !c.needs_content_type_check)
        .map(|c| c.url)
        .collect()
}

fn extract_crawl_links(
    html: &str,
    page_url: &Url,
    root_host: &str,
    allow_page_links: bool,
) -> CrawlLinks {
    let mut iframes = Vec::new();
    let mut seen_iframes = HashSet::new();
    let iframe_re = Regex::new(
        r#"(?is)<(?:iframe|frame)\b[^>]*\bsrc\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'=<>`]+))"#,
    )
    .expect("valid iframe regex");
    for caps in iframe_re.captures_iter(html) {
        if let Some(m) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
            let raw = m.as_str().trim().replace("&amp;", "&");
            if let Ok(mut resolved) = page_url.join(&raw) {
                if matches!(resolved.scheme(), "http" | "https") && !is_ad_url(&resolved) {
                    resolved.set_fragment(None);
                    let key = resolved.as_str().to_string();
                    if seen_iframes.insert(key) {
                        iframes.push(resolved);
                    }
                }
            }
        }
    }

    let mut scripts = Vec::new();
    let mut seen_scripts = HashSet::new();
    let script_re = Regex::new(
        r#"(?is)<script\b[^>]*\bsrc\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'=<>`]+))"#,
    )
    .expect("valid script regex");
    for caps in script_re.captures_iter(html) {
        if scripts.len() >= MAX_SCRIPTS_PER_PAGE {
            break;
        }
        if let Some(m) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
            let raw = m.as_str().trim().replace("&amp;", "&");
            if let Ok(mut resolved) = page_url.join(&raw) {
                if matches!(resolved.scheme(), "http" | "https")
                    && is_same_site(&resolved, root_host)
                {
                    resolved.set_fragment(None);
                    let key = resolved.as_str().to_string();
                    if seen_scripts.insert(key) {
                        scripts.push(resolved);
                    }
                }
            }
        }
    }

    let mut pages = Vec::new();
    if allow_page_links {
        let mut seen_pages = HashSet::new();
        let a_re = Regex::new(
            r#"(?is)<a\b[^>]*\bhref\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'=<>`]+))"#,
        )
        .expect("valid anchor regex");
        for caps in a_re.captures_iter(html) {
            if let Some(m) = caps.get(1).or_else(|| caps.get(2)).or_else(|| caps.get(3)) {
                let raw = m.as_str().trim().replace("&amp;", "&");
                if raw.starts_with('#')
                    || raw.starts_with("javascript:")
                    || raw.starts_with("mailto:")
                    || raw.starts_with("tel:")
                {
                    continue;
                }
                if let Ok(mut resolved) = page_url.join(&raw) {
                    resolved.set_fragment(None);
                    let path_lower = resolved.path().to_ascii_lowercase();
                    if matches!(resolved.scheme(), "http" | "https")
                        && is_same_site(&resolved, root_host)
                        && !is_static_asset(&path_lower)
                        && !is_ad_url(&resolved)
                    {
                        let key = resolved.as_str().to_string();
                        if seen_pages.insert(key) {
                            pages.push(resolved);
                        }
                    }
                }
            }
        }
        pages.sort_by_key(|u| !is_video_likely_url(u));
    }

    CrawlLinks {
        pages,
        iframes,
        scripts,
    }
}

fn find_chromium_binary() -> Option<PathBuf> {
    if let Ok(env_bin) = std::env::var("CHROME_BIN") {
        let p = PathBuf::from(env_bin.trim());
        if p.is_file() {
            return Some(p);
        }
    }
    let candidates = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/usr/bin/google-chrome",
        "/usr/bin/google-chrome-stable",
    ];
    candidates
        .iter()
        .map(PathBuf::from)
        .find(|p| p.is_file())
}

fn get_header_ci(headers: &serde_json::Value, name: &str) -> Option<String> {
    let map = headers.as_object()?;
    for (k, v) in map {
        if k.eq_ignore_ascii_case(name) {
            if let Some(s) = v.as_str() {
                return Some(s.to_string());
            }
        }
    }
    None
}

async fn cdp_sniff_page(
    client: &reqwest::Client,
    browser: &Path,
    url: &str,
    counter: &AtomicU64,
) -> Option<CdpSniffResult> {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").ok()?;
        listener.local_addr().ok()?.port()
    };

    let profile_dir = make_temp_dir(counter);
    let _ = tokio::fs::create_dir_all(&profile_dir).await;
    let user_data_arg = format!("--user-data-dir={}", profile_dir.display());
    let debug_port_arg = format!("--remote-debugging-port={port}");

    let mut cmd = Command::new(browser);
    cmd.args([
        "--headless=new",
        "--disable-gpu",
        "--no-sandbox",
        "--disable-dev-shm-usage",
        "--disable-extensions",
        "--mute-audio",
        "--disable-background-networking",
        "--disable-sync",
        "--no-first-run",
        "--autoplay-policy=no-user-gesture-required",
        "--window-size=1280,720",
        "--disable-blink-features=AutomationControlled",
        "--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        &debug_port_arg,
        "--remote-debugging-address=127.0.0.1",
        &user_data_arg,
        "about:blank",
    ])
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(_) => {
            let _ = tokio::fs::remove_dir_all(&profile_dir).await;
            return None;
        }
    };

    let result = async {
        let list_url = format!("http://127.0.0.1:{port}/json/list");
        let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut ws_url = None;

        while tokio::time::Instant::now() < poll_deadline {
            if let Ok(resp) = client
                .get(&list_url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                if let Ok(bytes) = resp.bytes().await {
                    if let Ok(list) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                        if let Some(arr) = list.as_array() {
                            for target in arr {
                                if target["type"].as_str() == Some("page") {
                                    if let Some(u) = target["webSocketDebuggerUrl"].as_str() {
                                        ws_url = Some(u.to_string());
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if ws_url.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }

        let ws_url = ws_url?;
        let (ws_stream, _) = timeout(Duration::from_secs(4), connect_async(&ws_url))
            .await
            .ok()?
            .ok()?;
        let (mut write, mut read) = ws_stream.split();

        let mut next_id = 1u64;
        async fn send_cmd<S>(
            write: &mut S,
            id: &mut u64,
            method: &str,
            params: serde_json::Value,
            session_id: Option<&str>,
        ) -> u64
        where
            S: SinkExt<Message> + Unpin,
        {
            let cid = *id;
            *id += 1;
            let mut payload = serde_json::json!({
                "id": cid,
                "method": method,
                "params": params
            });
            if let Some(sid) = session_id {
                payload["sessionId"] = serde_json::Value::String(sid.to_string());
            }
            let _ = write.send(Message::Text(payload.to_string())).await;
            cid
        }

        send_cmd(&mut write, &mut next_id, "Network.enable", serde_json::json!({}), None).await;
        send_cmd(&mut write, &mut next_id, "Page.enable", serde_json::json!({}), None).await;
        send_cmd(&mut write, &mut next_id, "Runtime.enable", serde_json::json!({}), None).await;
        send_cmd(
            &mut write,
            &mut next_id,
            "Page.addScriptToEvaluateOnNewDocument",
            serde_json::json!({
                "source": "Object.defineProperty(navigator, 'webdriver', { get: () => undefined });"
            }),
            None,
        )
        .await;
        send_cmd(
            &mut write,
            &mut next_id,
            "Network.setBlockedURLs",
            serde_json::json!({ "urls": CDP_BLOCKED_AD_PATTERNS }),
            None,
        )
        .await;
        send_cmd(
            &mut write,
            &mut next_id,
            "Target.setAutoAttach",
            serde_json::json!({
                "autoAttach": true,
                "waitForDebuggerOnStart": false,
                "flatten": true
            }),
            None,
        )
        .await;
        send_cmd(
            &mut write,
            &mut next_id,
            "Page.navigate",
            serde_json::json!({ "url": url }),
            None,
        )
        .await;

        let mut attached_sessions: HashMap<String, String> = HashMap::new();
        let mut req_meta: HashMap<(Option<String>, String), (String, String)> = HashMap::new();
        let mut pending_json_bodies: HashMap<(Option<String>, String), (String, String)> =
            HashMap::new();
        let mut json_body_cmds: HashMap<u64, (String, String)> = HashMap::new();
        let mut json_bodies_inspected = 0usize;
        let mut media_map: HashMap<String, SniffedMedia> = HashMap::new();
        let mut dom: Option<String> = None;

        let record_media = |media_map: &mut HashMap<String, SniffedMedia>,
                            raw_url: &str,
                            kind: &str,
                            size: Option<u64>,
                            referer: &str| {
            if let Ok(parsed) = Url::parse(raw_url) {
                if !matches!(parsed.scheme(), "http" | "https") || is_ad_url(&parsed) {
                    return;
                }
                let key = parsed.as_str().to_string();
                if let Some(existing) = media_map.get_mut(&key) {
                    if existing.size.is_none() && size.is_some() {
                        existing.size = size;
                    } else if let (Some(old), Some(new)) = (existing.size, size) {
                        if new > old {
                            existing.size = Some(new);
                        }
                    }
                    if kind == "mp4" {
                        existing.kind = "mp4".to_string();
                    }
                } else {
                    media_map.insert(
                        key,
                        SniffedMedia {
                            url: parsed,
                            kind: kind.to_string(),
                            size,
                            referer: referer.to_string(),
                        },
                    );
                }
            }
        };

        let start = tokio::time::Instant::now();
        let hard_deadline = start + Duration::from_secs(18);
        let load_fallback = start + Duration::from_secs(6);
        let mut trigger_sent = false;
        let mut click_coords_cmd_id: Option<u64> = None;
        let mut post_load_deadline: Option<tokio::time::Instant> = None;
        let mut dom_cmd_id: Option<u64> = None;
        let mut dom_deadline: Option<tokio::time::Instant> = None;

        let trigger_js = r#"try {
            document.querySelectorAll('video').forEach(v => { v.muted = true; v.play().catch(()=>{}); });
            document.querySelectorAll('button[class*="play"], .vjs-big-play-button, .jw-icon-display, .plyr__control--overlaid').forEach(b => b.click());
        } catch (e) {}"#;

        let find_click_target_js = r#"(() => {
            let best = null;
            let bestArea = 0;
            document.querySelectorAll('video, iframe').forEach(el => {
                const r = el.getBoundingClientRect();
                if (r.width >= 200 && r.height >= 120) {
                    const area = r.width * r.height;
                    if (area > bestArea) {
                        bestArea = area;
                        best = { x: Math.round(r.left + r.width / 2), y: Math.round(r.top + r.height / 2) };
                    }
                }
            });
            return best ? JSON.stringify(best) : '';
        })()"#;

        loop {
            let now = tokio::time::Instant::now();
            if now >= hard_deadline {
                break;
            }
            if !trigger_sent && now >= load_fallback {
                trigger_sent = true;
                send_cmd(
                    &mut write,
                    &mut next_id,
                    "Runtime.evaluate",
                    serde_json::json!({ "expression": trigger_js }),
                    None,
                )
                .await;
                for sid in attached_sessions.keys() {
                    send_cmd(
                        &mut write,
                        &mut next_id,
                        "Runtime.evaluate",
                        serde_json::json!({ "expression": trigger_js }),
                        Some(sid),
                    )
                    .await;
                }
                click_coords_cmd_id = Some(
                    send_cmd(
                        &mut write,
                        &mut next_id,
                        "Runtime.evaluate",
                        serde_json::json!({ "expression": find_click_target_js, "returnByValue": true }),
                        None,
                    )
                    .await,
                );
                post_load_deadline = Some(now + Duration::from_secs(4));
            }
            if dom_cmd_id.is_none() {
                if let Some(pd) = post_load_deadline {
                    if now >= pd {
                        let cid = send_cmd(
                            &mut write,
                            &mut next_id,
                            "Runtime.evaluate",
                            serde_json::json!({
                                "expression": "document.documentElement ? document.documentElement.outerHTML : ''",
                                "returnByValue": true
                            }),
                            None,
                        )
                        .await;
                        dom_cmd_id = Some(cid);
                        dom_deadline = Some(now + Duration::from_secs(2));
                    }
                }
            }
            if let Some(dd) = dom_deadline {
                if now >= dd {
                    break;
                }
            }

            let wait_until = dom_deadline
                .or(post_load_deadline)
                .unwrap_or(load_fallback)
                .min(hard_deadline);
            let wait_dur = wait_until.saturating_duration_since(now).max(Duration::from_millis(50));

            let msg = match timeout(wait_dur, read.next()).await {
                Ok(Some(Ok(m))) => m,
                Ok(None) | Ok(Some(Err(_))) => break,
                Err(_) => continue,
            };

            let Message::Text(text) = msg else {
                continue;
            };
            let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
                continue;
            };

            if let Some(msg_id) = v["id"].as_u64() {
                if dom_cmd_id == Some(msg_id) {
                    if let Some(s) = v["result"]["result"]["value"].as_str() {
                        if !s.is_empty() {
                            dom = Some(s.to_string());
                        }
                    }
                    break;
                }
                if click_coords_cmd_id == Some(msg_id) {
                    if let Some(raw_coords) = v["result"]["result"]["value"].as_str() {
                        if !raw_coords.is_empty() {
                            if let Ok(coords) = serde_json::from_str::<serde_json::Value>(raw_coords) {
                                if let (Some(x), Some(y)) =
                                    (coords["x"].as_f64(), coords["y"].as_f64())
                                {
                                    send_cmd(
                                        &mut write,
                                        &mut next_id,
                                        "Input.dispatchMouseEvent",
                                        serde_json::json!({
                                            "type": "mousePressed",
                                            "x": x,
                                            "y": y,
                                            "button": "left",
                                            "clickCount": 1
                                        }),
                                        None,
                                    )
                                    .await;
                                    send_cmd(
                                        &mut write,
                                        &mut next_id,
                                        "Input.dispatchMouseEvent",
                                        serde_json::json!({
                                            "type": "mouseReleased",
                                            "x": x,
                                            "y": y,
                                            "button": "left",
                                            "clickCount": 1
                                        }),
                                        None,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    continue;
                }
                if let Some((api_url, api_ref)) = json_body_cmds.remove(&msg_id) {
                    let is_b64 = v["result"]["base64Encoded"].as_bool().unwrap_or(false);
                    if !is_b64 {
                        if let Some(body) = v["result"]["body"].as_str() {
                            if let Ok(base) = Url::parse(&api_url) {
                                for c in extract_mp4_candidates(body, &base) {
                                    if !c.needs_content_type_check {
                                        record_media(
                                            &mut media_map,
                                            c.url.as_str(),
                                            &c.kind,
                                            c.size,
                                            &api_ref,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    continue;
                }
            }

            let sid_opt = v["sessionId"].as_str().map(String::from);

            match v["method"].as_str() {
                Some("Target.attachedToTarget") => {
                    let new_sid = v["params"]["sessionId"].as_str().unwrap_or("");
                    let target_url = v["params"]["targetInfo"]["url"].as_str().unwrap_or("");
                    let target_is_ad = Url::parse(target_url)
                        .map(|u| is_ad_url(&u))
                        .unwrap_or(false);
                    if !new_sid.is_empty() && !target_is_ad {
                        attached_sessions.insert(new_sid.to_string(), target_url.to_string());
                        send_cmd(
                            &mut write,
                            &mut next_id,
                            "Network.enable",
                            serde_json::json!({}),
                            Some(new_sid),
                        )
                        .await;
                        send_cmd(
                            &mut write,
                            &mut next_id,
                            "Network.setBlockedURLs",
                            serde_json::json!({ "urls": CDP_BLOCKED_AD_PATTERNS }),
                            Some(new_sid),
                        )
                        .await;
                    }
                }
                Some("Page.loadEventFired") if sid_opt.is_none() => {
                    if !trigger_sent {
                        trigger_sent = true;
                        send_cmd(
                            &mut write,
                            &mut next_id,
                            "Runtime.evaluate",
                            serde_json::json!({ "expression": trigger_js }),
                            None,
                        )
                        .await;
                        for sid in attached_sessions.keys() {
                            send_cmd(
                                &mut write,
                                &mut next_id,
                                "Runtime.evaluate",
                                serde_json::json!({ "expression": trigger_js }),
                                Some(sid),
                            )
                            .await;
                        }
                        click_coords_cmd_id = Some(
                            send_cmd(
                                &mut write,
                                &mut next_id,
                                "Runtime.evaluate",
                                serde_json::json!({ "expression": find_click_target_js, "returnByValue": true }),
                                None,
                            )
                            .await,
                        );
                        post_load_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(4));
                    }
                }
                Some("Network.requestWillBeSent") => {
                    let req_id = v["params"]["requestId"].as_str().unwrap_or("");
                    let req_url = v["params"]["request"]["url"].as_str().unwrap_or("");
                    let default_ref = sid_opt
                        .as_deref()
                        .and_then(|s| attached_sessions.get(s))
                        .map(|s| s.as_str())
                        .unwrap_or(url);
                    let ref_hdr = get_header_ci(&v["params"]["request"]["headers"], "referer")
                        .unwrap_or_else(|| default_ref.to_string());
                    if !req_id.is_empty() && !req_url.is_empty() {
                        req_meta.insert(
                            (sid_opt.clone(), req_id.to_string()),
                            (req_url.to_string(), ref_hdr.clone()),
                        );
                        if let Ok(parsed) = Url::parse(req_url) {
                            if is_mp4_url(&parsed) {
                                record_media(&mut media_map, req_url, "mp4", None, &ref_hdr);
                            } else if is_hls_url(&parsed) {
                                record_media(&mut media_map, req_url, "hls", None, &ref_hdr);
                            } else if is_dash_url(&parsed) {
                                record_media(&mut media_map, req_url, "dash", None, &ref_hdr);
                            }
                        }
                    }
                }
                Some("Network.responseReceived") => {
                    let req_id = v["params"]["requestId"].as_str().unwrap_or("");
                    let resp_obj = &v["params"]["response"];
                    let status = resp_obj["status"].as_u64().unwrap_or(0);
                    let resp_url = resp_obj["url"].as_str().unwrap_or("");
                    let mime = resp_obj["mimeType"]
                        .as_str()
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    let headers = &resp_obj["headers"];
                    let ct_hdr = get_header_ci(headers, "content-type")
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    let cl_hdr = get_header_ci(headers, "content-length")
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .filter(|&n| n > 0);
                    let cr_hdr = get_header_ci(headers, "content-range")
                        .and_then(|s| parse_content_range_total(&s));
                    let total_size = cr_hdr.or(cl_hdr);
                    let default_ref = sid_opt
                        .as_deref()
                        .and_then(|s| attached_sessions.get(s))
                        .map(|s| s.as_str())
                        .unwrap_or(url);
                    let referer = req_meta
                        .get(&(sid_opt.clone(), req_id.to_string()))
                        .map(|(_, r)| r.as_str())
                        .unwrap_or(default_ref);

                    if resp_url.is_empty() {
                        continue;
                    }
                    let Ok(parsed) = Url::parse(resp_url) else {
                        continue;
                    };
                    let path_lower = parsed.path().to_ascii_lowercase();

                    if mime.contains("video/mp4")
                        || mime.contains("video/quicktime")
                        || mime.contains("video/webm")
                        || ct_hdr.contains("video/mp4")
                        || ct_hdr.contains("video/quicktime")
                        || ct_hdr.contains("video/webm")
                        || (is_mp4_url(&parsed)
                            && !mime.starts_with("text/")
                            && !mime.starts_with("image/")
                            && !ct_hdr.starts_with("text/"))
                        || ((mime.contains("application/octet-stream")
                            || ct_hdr.contains("application/octet-stream"))
                            && total_size.unwrap_or(0) >= MIN_REAL_VIDEO_BYTES
                            && !is_non_video_binary_ext(&path_lower))
                    {
                        record_media(&mut media_map, resp_url, "mp4", total_size, referer);
                    } else if mime.contains("mpegurl")
                        || ct_hdr.contains("mpegurl")
                        || is_hls_url(&parsed)
                    {
                        record_media(&mut media_map, resp_url, "hls", None, referer);
                    } else if mime.contains("dash+xml")
                        || ct_hdr.contains("dash+xml")
                        || is_dash_url(&parsed)
                    {
                        record_media(&mut media_map, resp_url, "dash", None, referer);
                    } else if (200..300).contains(&status)
                        && (mime.contains("json") || ct_hdr.contains("json"))
                        && !is_ad_url(&parsed)
                        && json_bodies_inspected < 12
                        && !req_id.is_empty()
                    {
                        json_bodies_inspected += 1;
                        pending_json_bodies.insert(
                            (sid_opt.clone(), req_id.to_string()),
                            (resp_url.to_string(), referer.to_string()),
                        );
                    }
                }
                Some("Network.loadingFinished") => {
                    let req_id = v["params"]["requestId"].as_str().unwrap_or("");
                    if let Some((api_url, api_ref)) =
                        pending_json_bodies.remove(&(sid_opt.clone(), req_id.to_string()))
                    {
                        let cid = send_cmd(
                            &mut write,
                            &mut next_id,
                            "Network.getResponseBody",
                            serde_json::json!({ "requestId": req_id }),
                            sid_opt.as_deref(),
                        )
                        .await;
                        json_body_cmds.insert(cid, (api_url, api_ref));
                    }
                }
                _ => {}
            }
        }

        Some(CdpSniffResult {
            dom,
            media: media_map.into_values().collect(),
        })
    }
    .await;

    let _ = child.kill().await;
    let _ = tokio::fs::remove_dir_all(&profile_dir).await;
    result
}

async fn read_body_limited(
    resp: &mut reqwest::Response,
    max_bytes: usize,
    timeout_secs: u64,
) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    let res = timeout(Duration::from_secs(timeout_secs), async {
        while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
            let remaining = max_bytes.saturating_sub(buf.len());
            if remaining == 0 {
                break;
            }
            if chunk.len() > remaining {
                buf.extend_from_slice(&chunk[..remaining]);
                break;
            }
            buf.extend_from_slice(&chunk);
        }
        Ok::<(), String>(())
    })
    .await;

    match res {
        Ok(Ok(())) => Ok(buf),
        Ok(Err(e)) => Err(e),
        Err(_) => Err("timeout".to_string()),
    }
}

fn parse_content_length(resp: &reqwest::Response) -> Option<u64> {
    resp.headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .or_else(|| resp.content_length().filter(|&n| n > 0))
}

fn record_candidate(
    found_candidates: &mut Vec<(Mp4Candidate, String)>,
    seen_mp4: &mut HashSet<String>,
    candidate: Mp4Candidate,
    source_page: &str,
) {
    if found_candidates.len() >= MAX_SCAN_RESULTS {
        return;
    }
    let key = candidate.url.as_str().to_string();
    if let Some((existing, _)) = found_candidates
        .iter_mut()
        .find(|(c, _)| c.url.as_str() == key)
    {
        if !candidate.needs_content_type_check {
            existing.needs_content_type_check = false;
        }
        if candidate.kind == "mp4" {
            existing.kind = "mp4".to_string();
        }
        if existing.size.is_none() && candidate.size.is_some() {
            existing.size = candidate.size;
        } else if let (Some(old), Some(new)) = (existing.size, candidate.size) {
            if new > old {
                existing.size = Some(new);
            }
        }
    } else if seen_mp4.insert(key) {
        found_candidates.push((candidate, source_page.to_string()));
    }
}

async fn scan_scripts(
    client: &reqwest::Client,
    scripts: Vec<Url>,
    referer: &str,
    visited_scripts: &mut HashSet<String>,
    found_candidates: &mut Vec<(Mp4Candidate, String)>,
    seen_mp4: &mut HashSet<String>,
    deadline: tokio::time::Instant,
) {
    let mut join_set = JoinSet::new();
    for script_url in scripts {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let key = script_url.as_str().to_string();
        if !visited_scripts.insert(key) {
            continue;
        }
        let client = client.clone();
        let ref_header = referer.to_string();
        join_set.spawn(async move {
            let mut resp = timeout(
                Duration::from_secs(SPIDER_PAGE_TIMEOUT_SECS),
                client.get(script_url.clone()).header(REFERER, &ref_header).send(),
            )
            .await
            .ok()?
            .ok()?;
            if !resp.status().is_success() {
                return None;
            }
            let buf = read_body_limited(&mut resp, MAX_SCRIPT_BYTES, SPIDER_PAGE_TIMEOUT_SECS)
                .await
                .ok()?;
            let text = String::from_utf8_lossy(&buf);
            let base = Url::parse(&ref_header).unwrap_or(script_url);
            Some((extract_mp4_candidates(&text, &base), ref_header))
        });
    }

    while let Some(res) = join_set.join_next().await {
        if let Ok(Some((cands, src))) = res {
            for c in cands {
                if !c.needs_content_type_check {
                    record_candidate(found_candidates, seen_mp4, c, &src);
                }
            }
        }
    }
}

async fn extract_with_ytdlp(url: &str) -> Vec<(Mp4Candidate, String)> {
    let mut cmd = Command::new("yt-dlp");
    cmd.args([
        "--dump-single-json",
        "--no-playlist",
        "--no-warnings",
        "--skip-download",
        "--",
        url,
    ])
    .kill_on_drop(true);

    let Ok(Ok(output)) = timeout(Duration::from_secs(15), cmd.output()).await else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    let Ok(meta) = serde_json::from_slice::<serde_json::Value>(&output.stdout) else {
        return Vec::new();
    };

    let mut items: Vec<(u64, u64, Mp4Candidate, String)> = Vec::new();
    if let Some(formats) = meta["formats"].as_array() {
        for f in formats {
            if f["vcodec"].as_str() == Some("none") || f["ext"].as_str() == Some("mhtml") {
                continue;
            }
            let Some(f_url) = f["url"].as_str() else {
                continue;
            };
            let Ok(parsed) = Url::parse(f_url) else {
                continue;
            };
            if !matches!(parsed.scheme(), "http" | "https") || is_ad_url(&parsed) {
                continue;
            }
            let proto = f["protocol"].as_str().unwrap_or("").to_ascii_lowercase();
            let kind = if proto.contains("m3u8") || is_hls_url(&parsed) {
                "hls"
            } else if proto.contains("dash") || is_dash_url(&parsed) {
                "dash"
            } else {
                "mp4"
            };
            let height = f["height"].as_u64().unwrap_or(0);
            let tbr = f["tbr"].as_f64().unwrap_or(0.0) as u64;
            let size = f["filesize"]
                .as_u64()
                .or_else(|| f["filesize_approx"].as_u64())
                .filter(|&n| n > 0);
            let referer = f["http_headers"]["Referer"]
                .as_str()
                .unwrap_or(url)
                .to_string();
            items.push((
                height,
                tbr,
                Mp4Candidate {
                    url: parsed,
                    kind: kind.to_string(),
                    size,
                    needs_content_type_check: false,
                },
                referer,
            ));
        }
    } else if let Some(top_url) = meta["url"].as_str() {
        if let Ok(parsed) = Url::parse(top_url) {
            if matches!(parsed.scheme(), "http" | "https") && !is_ad_url(&parsed) {
                let kind = if is_hls_url(&parsed) {
                    "hls"
                } else if is_dash_url(&parsed) {
                    "dash"
                } else {
                    "mp4"
                };
                items.push((
                    meta["height"].as_u64().unwrap_or(0),
                    0,
                    Mp4Candidate {
                        url: parsed,
                        kind: kind.to_string(),
                        size: meta["filesize"].as_u64().filter(|&n| n > 0),
                        needs_content_type_check: false,
                    },
                    url.to_string(),
                ));
            }
        }
    }

    items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let mut seen_key = HashSet::new();
    let mut out = Vec::new();
    for (height, _, cand, referer) in items {
        if out.len() >= 6 {
            break;
        }
        if seen_key.insert((height, cand.kind.clone())) {
            out.push((cand, referer));
        }
    }
    out
}

async fn api_scan_mp4(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<ScanRequest>,
) -> Result<Json<ScanResponse>, AppError> {
    let raw_url = payload.url.trim();
    if !is_valid_url(raw_url) {
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            "URL không hợp lệ.".to_string(),
        ));
    }
    let parsed_url = Url::parse(raw_url)
        .map_err(|_| AppError(StatusCode::BAD_REQUEST, "URL không hợp lệ.".to_string()))?;

    let max_depth = payload.max_depth.unwrap_or(2).min(MAX_SPIDER_DEPTH);
    let max_pages = payload.max_pages.unwrap_or(25).clamp(1, MAX_SPIDER_PAGES);
    let ajax_mode = payload.ajax_mode.unwrap_or(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(SPIDER_TOTAL_TIMEOUT_SECS);

    let ytdlp_url = raw_url.to_string();
    let ytdlp_handle = tokio::spawn(async move { extract_with_ytdlp(&ytdlp_url).await });

    // Step A: Fetch entry URL
    let mut resp = timeout(
        Duration::from_secs(SCAN_TIMEOUT_SECS),
        state.http_client.get(parsed_url).send(),
    )
    .await
    .map_err(|_| {
        AppError(
            StatusCode::GATEWAY_TIMEOUT,
            "Quá thời gian kết nối tới trang web.".to_string(),
        )
    })?
    .map_err(|e| {
        AppError(
            StatusCode::BAD_GATEWAY,
            format!("Không tải được trang web: {e}"),
        )
    })?;

    if !resp.status().is_success() {
        return Err(AppError(
            StatusCode::BAD_GATEWAY,
            format!("Trang web trả về mã lỗi HTTP {}", resp.status().as_u16()),
        ));
    }

    let final_url = resp.url().clone();
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    // Direct MP4 shortcut
    if content_type.starts_with("video/mp4")
        || (is_mp4_url(&final_url) && !content_type.starts_with("text/"))
    {
        let filename = filename_from_url(&final_url, 0);
        let size = parse_content_length(&resp);
        return Ok(Json(ScanResponse {
            page_url: final_url.to_string(),
            page_title: filename.clone(),
            pages_scanned: 1,
            iframes_scanned: 0,
            ajax_used: false,
            ytdlp_used: false,
            files: vec![Mp4File {
                url: final_url.to_string(),
                filename,
                size,
                source_page: final_url.to_string(),
                kind: "mp4".to_string(),
                is_ad: is_ad_url(&final_url),
            }],
        }));
    }

    let buf = read_body_limited(&mut resp, MAX_HTML_BYTES, SCAN_TIMEOUT_SECS)
        .await
        .map_err(|e| {
            if e == "timeout" {
                AppError(
                    StatusCode::GATEWAY_TIMEOUT,
                    "Quá thời gian đọc nội dung trang web.".to_string(),
                )
            } else {
                AppError(
                    StatusCode::BAD_GATEWAY,
                    format!("Lỗi đọc nội dung trang web: {e}"),
                )
            }
        })?;

    let entry_html = String::from_utf8_lossy(&buf);
    let fallback_host = final_url.host_str().unwrap_or(final_url.as_str());
    let root_host = normalize_host(fallback_host);
    let mut page_title = extract_page_title(&entry_html, fallback_host);

    let mut canonical_entry = final_url.clone();
    canonical_entry.set_fragment(None);
    let entry_url_str = canonical_entry.to_string();

    let mut visited_pages = HashSet::new();
    visited_pages.insert(entry_url_str.clone());
    let mut visited_scripts = HashSet::new();
    let mut found_candidates: Vec<(Mp4Candidate, String)> = Vec::new();
    let mut seen_mp4 = HashSet::new();
    let mut discovered_iframes: Vec<Url> = Vec::new();
    let mut seen_discovered_iframes = HashSet::new();
    let mut queue: VecDeque<CrawlItem> = VecDeque::new();
    let mut pages_scanned = 1usize;
    let mut iframes_scanned = 0usize;
    let mut ajax_used = false;

    // Step B: Extract from entry HTML
    for c in extract_mp4_candidates(&entry_html, &final_url) {
        record_candidate(&mut found_candidates, &mut seen_mp4, c, &entry_url_str);
    }
    let mut entry_links = extract_crawl_links(&entry_html, &final_url, &root_host, true);

    // Step C: AJAX Spider on entry URL
    let chromium = if ajax_mode {
        find_chromium_binary()
    } else {
        None
    };

    if let Some(ref browser) = chromium {
        if tokio::time::Instant::now() < deadline {
            if let Some(sniff) =
                cdp_sniff_page(&state.http_client, browser, final_url.as_str(), &state.job_counter)
                    .await
            {
                ajax_used = true;
                for m in sniff.media {
                    record_candidate(
                        &mut found_candidates,
                        &mut seen_mp4,
                        Mp4Candidate {
                            url: m.url,
                            kind: m.kind,
                            size: m.size,
                            needs_content_type_check: false,
                        },
                        &m.referer,
                    );
                }
                if let Some(dom) = sniff.dom {
                    if page_title == fallback_host {
                        page_title = extract_page_title(&dom, fallback_host);
                    }
                    for c in extract_mp4_candidates(&dom, &final_url) {
                        record_candidate(&mut found_candidates, &mut seen_mp4, c, &entry_url_str);
                    }
                    let dom_links = extract_crawl_links(&dom, &final_url, &root_host, true);
                    entry_links.iframes.extend(dom_links.iframes);
                    entry_links.pages.extend(dom_links.pages);
                    entry_links.scripts.extend(dom_links.scripts);
                }
            }
        }
    }

    // Seed BFS queue with iframes first (high value), then pages
    for iframe_url in entry_links.iframes {
        let key = iframe_url.as_str().to_string();
        if seen_discovered_iframes.insert(key.clone()) {
            discovered_iframes.push(iframe_url.clone());
        }
        if visited_pages.insert(key) {
            queue.push_back(CrawlItem {
                url: iframe_url,
                referer: entry_url_str.clone(),
                depth: 1,
                is_iframe: true,
            });
        }
    }

    if max_depth > 0 {
        for p in entry_links.pages {
            let key = p.as_str().to_string();
            if visited_pages.insert(key) {
                queue.push_back(CrawlItem {
                    url: p,
                    referer: entry_url_str.clone(),
                    depth: 1,
                    is_iframe: false,
                });
            }
        }
    }

    // Scan entry page's same-site scripts (capped)
    entry_links.scripts.truncate(MAX_SCRIPTS_PER_PAGE);
    if found_candidates.len() < MAX_SCAN_RESULTS {
        scan_scripts(
            &state.http_client,
            entry_links.scripts,
            &entry_url_str,
            &mut visited_scripts,
            &mut found_candidates,
            &mut seen_mp4,
            deadline,
        )
        .await;
    }

    // Step D: BFS Spider loop
    while !queue.is_empty()
        && pages_scanned < max_pages
        && found_candidates.len() < MAX_SCAN_RESULTS
        && tokio::time::Instant::now() < deadline
    {
        let remaining_budget = max_pages.saturating_sub(pages_scanned);
        let batch_size = SPIDER_CONCURRENCY.min(remaining_budget).min(queue.len());
        let mut join_set = JoinSet::new();

        for _ in 0..batch_size {
            let Some(item) = queue.pop_front() else {
                break;
            };
            let client = state.http_client.clone();
            join_set.spawn(async move {
                let mut resp = timeout(
                    Duration::from_secs(SPIDER_PAGE_TIMEOUT_SECS),
                    client
                        .get(item.url.clone())
                        .header(REFERER, &item.referer)
                        .send(),
                )
                .await
                .ok()?
                .ok()?;

                if !resp.status().is_success() {
                    return None;
                }

                let resp_final_url = resp.url().clone();
                let ct = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_ascii_lowercase();

                if ct.starts_with("video/mp4")
                    || (is_mp4_url(&resp_final_url) && !ct.starts_with("text/"))
                {
                    return Some((item, resp_final_url, None::<String>));
                }

                if !ct.is_empty()
                    && !ct.contains("text/html")
                    && !ct.contains("application/xhtml")
                    && !ct.contains("text/plain")
                    && !ct.contains("application/json")
                {
                    return None;
                }

                let buf =
                    read_body_limited(&mut resp, SPIDER_MAX_PAGE_BYTES, SPIDER_PAGE_TIMEOUT_SECS)
                        .await
                        .ok()?;
                Some((
                    item,
                    resp_final_url,
                    Some(String::from_utf8_lossy(&buf).into_owned()),
                ))
            });
        }

        let mut scripts_to_scan: Vec<(Vec<Url>, String)> = Vec::new();

        while let Some(res) = join_set.join_next().await {
            let Ok(Some((item, resp_final_url, body_opt))) = res else {
                continue;
            };

            if item.is_iframe {
                iframes_scanned += 1;
            } else {
                pages_scanned += 1;
            }

            let Some(html) = body_opt else {
                record_candidate(
                    &mut found_candidates,
                    &mut seen_mp4,
                    Mp4Candidate {
                        url: resp_final_url,
                        kind: "mp4".to_string(),
                        size: None,
                        needs_content_type_check: false,
                    },
                    &item.referer,
                );
                continue;
            };

            let mut src_url = resp_final_url.clone();
            src_url.set_fragment(None);
            let src_str = src_url.to_string();

            for c in extract_mp4_candidates(&html, &resp_final_url) {
                record_candidate(&mut found_candidates, &mut seen_mp4, c, &src_str);
            }

            if item.depth < max_depth || item.is_iframe {
                let allow_pages =
                    item.depth < max_depth && (!item.is_iframe || is_same_site(&resp_final_url, &root_host));
                let links = extract_crawl_links(&html, &resp_final_url, &root_host, allow_pages);

                for iframe_url in links.iframes {
                    let key = iframe_url.as_str().to_string();
                    if seen_discovered_iframes.insert(key.clone()) {
                        discovered_iframes.push(iframe_url.clone());
                    }
                    if item.depth < max_depth && visited_pages.insert(key) {
                        queue.push_back(CrawlItem {
                            url: iframe_url,
                            referer: src_str.clone(),
                            depth: item.depth + 1,
                            is_iframe: true,
                        });
                    }
                }

                if allow_pages {
                    for p in links.pages {
                        let key = p.as_str().to_string();
                        if visited_pages.insert(key) {
                            queue.push_back(CrawlItem {
                                url: p,
                                referer: src_str.clone(),
                                depth: item.depth + 1,
                                is_iframe: false,
                            });
                        }
                    }
                }

                if found_candidates.len() < MAX_SCAN_RESULTS && !links.scripts.is_empty() {
                    let mut limited = links.scripts;
                    limited.truncate(2);
                    scripts_to_scan.push((limited, src_str));
                }
            }
        }

        for (scripts, referer) in scripts_to_scan {
            if found_candidates.len() >= MAX_SCAN_RESULTS || tokio::time::Instant::now() >= deadline
            {
                break;
            }
            scan_scripts(
                &state.http_client,
                scripts,
                &referer,
                &mut visited_scripts,
                &mut found_candidates,
                &mut seen_mp4,
                deadline,
            )
            .await;
        }
    }

    // Step E: CDP sniff fallback on up to 2 non-ad iframes if no real video found yet
    let has_real_media = found_candidates.iter().any(|(c, _)| {
        !is_ad_url(&c.url)
            && (c.kind == "hls"
                || c.kind == "dash"
                || c.size.map(|s| s >= MIN_REAL_VIDEO_BYTES).unwrap_or(false))
    });
    if !has_real_media {
        if let Some(ref browser) = chromium {
            for iframe_url in discovered_iframes
                .into_iter()
                .filter(|u| !is_ad_url(u))
                .take(2)
            {
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
                if let Some(sniff) = cdp_sniff_page(
                    &state.http_client,
                    browser,
                    iframe_url.as_str(),
                    &state.job_counter,
                )
                .await
                {
                    ajax_used = true;
                    let src_str = iframe_url.to_string();
                    for m in sniff.media {
                        record_candidate(
                            &mut found_candidates,
                            &mut seen_mp4,
                            Mp4Candidate {
                                url: m.url,
                                kind: m.kind,
                                size: m.size,
                                needs_content_type_check: false,
                            },
                            &m.referer,
                        );
                    }
                    if let Some(dom) = sniff.dom {
                        for c in extract_mp4_candidates(&dom, &iframe_url) {
                            record_candidate(&mut found_candidates, &mut seen_mp4, c, &src_str);
                        }
                    }
                }
            }
        }
    }

    // Merge parallel yt-dlp extractor results
    let mut ytdlp_used = false;
    if let Ok(ytdlp_items) = ytdlp_handle.await {
        if !ytdlp_items.is_empty() {
            ytdlp_used = true;
            for (cand, referer) in ytdlp_items {
                record_candidate(&mut found_candidates, &mut seen_mp4, cand, &referer);
            }
        }
    }

    // Step F: Concurrent HEAD probe (skip HLS/DASH and entries whose size was captured via CDP)
    let sem = Arc::new(Semaphore::new(HEAD_PROBE_CONCURRENCY));
    let mut join_set = JoinSet::new();

    for (idx, (candidate, source_page)) in found_candidates.into_iter().enumerate() {
        let client = state.http_client.clone();
        let sem = sem.clone();
        join_set.spawn(async move {
            let is_ad = is_ad_url(&candidate.url);
            let mut size = candidate.size;

            if candidate.kind != "hls"
                && candidate.kind != "dash"
                && (size.is_none() || candidate.needs_content_type_check)
            {
                let _permit = sem.acquire_owned().await.ok();
                let head_resp = timeout(
                    Duration::from_secs(HEAD_PROBE_TIMEOUT_SECS),
                    client
                        .head(candidate.url.clone())
                        .header(REFERER, &source_page)
                        .send(),
                )
                .await
                .ok()
                .and_then(|res| res.ok())
                .filter(|r| r.status().is_success());

                if candidate.needs_content_type_check {
                    let Some(ref r) = head_resp else {
                        return None;
                    };
                    let ct = r
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    if !ct.contains("video/mp4") && !ct.contains("application/octet-stream") {
                        return None;
                    }
                }

                if size.is_none() {
                    size = head_resp.as_ref().and_then(parse_content_length);
                }
            }

            let raw_name = filename_from_url(&candidate.url, idx);
            let raw_lower = raw_name.to_ascii_lowercase();
            let filename = if candidate.kind == "hls" && raw_lower.ends_with(".m3u8") {
                format!("{}.mp4", &raw_name[..raw_name.len() - 5])
            } else if candidate.kind == "dash" && raw_lower.ends_with(".mpd") {
                format!("{}.mp4", &raw_name[..raw_name.len() - 4])
            } else {
                raw_name
            };

            Some(Mp4File {
                url: candidate.url.to_string(),
                filename,
                size,
                source_page,
                kind: candidate.kind,
                is_ad,
            })
        });
    }

    let mut files = Vec::new();
    while let Some(res) = join_set.join_next().await {
        if let Ok(Some(item)) = res {
            files.push(item);
        }
    }
    sort_media_files(&mut files);

    Ok(Json(ScanResponse {
        page_url: entry_url_str,
        page_title,
        pages_scanned,
        iframes_scanned,
        ajax_used,
        ytdlp_used,
        files,
    }))
}

const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

async fn run_ytdlp_download_once(
    temp_dir: &Path,
    url: &str,
    referer: Option<&str>,
) -> Result<std::process::Output, AppError> {
    tokio::fs::create_dir_all(temp_dir).await.map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Không tạo được thư mục tạm: {e}"),
        )
    })?;

    let output_template = temp_dir.join("media.%(ext)s");
    let mut cmd = Command::new("yt-dlp");
    cmd.args([
        "--no-playlist",
        "--no-warnings",
        "--no-check-certificates",
        "--concurrent-fragments",
        "4",
        "--merge-output-format",
        "mp4",
        "--user-agent",
        BROWSER_USER_AGENT,
    ])
    .arg("-o")
    .arg(&output_template)
    .kill_on_drop(true);

    if let Some(r) = referer {
        if is_valid_url(r) {
            cmd.args(["--referer", r]);
        }
    }
    cmd.args(["--", url]);

    match timeout(Duration::from_secs(DOWNLOAD_TIMEOUT_SECS), cmd.output()).await {
        Ok(Ok(out)) => Ok(out),
        Ok(Err(e)) => Err(AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Lỗi thực thi yt-dlp: {e}"),
        )),
        Err(_) => Err(AppError(
            StatusCode::GATEWAY_TIMEOUT,
            "Quá thời gian tải bằng yt-dlp.".to_string(),
        )),
    }
}

async fn download_via_ytdlp(
    state: &AppState,
    url: &str,
    referer: Option<&str>,
    raw_name: &str,
) -> Result<Response, AppError> {
    let _permit = state
        .download_semaphore
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| AppError(StatusCode::SERVICE_UNAVAILABLE, "Server đang bận.".into()))?;

    let temp_dir = make_temp_dir(&state.job_counter);
    let mut output = match run_ytdlp_download_once(&temp_dir, url, referer).await {
        Ok(out) => out,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(e);
        }
    };

    if !output.status.success() && referer.is_some() {
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
        match run_ytdlp_download_once(&temp_dir, url, None).await {
            Ok(out) => output = out,
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&temp_dir).await;
                return Err(e);
            }
        }
    }

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        eprintln!("[download-mp4] yt-dlp failed for {url}: {stderr}");
        let _ = tokio::fs::remove_dir_all(&temp_dir).await;
        return Err(AppError(
            StatusCode::BAD_GATEWAY,
            format!("Tải bằng yt-dlp thất bại: {stderr}"),
        ));
    }

    drop(_permit);

    let file_path = match find_media_file(&temp_dir).await {
        Ok(p) => p,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(e);
        }
    };

    let file = match tokio::fs::File::open(&file_path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&temp_dir).await;
            return Err(AppError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Không mở được file đã tải: {e}"),
            ));
        }
    };

    let file_size = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    let stem = raw_name
        .trim()
        .strip_suffix(".m3u8")
        .or_else(|| raw_name.trim().strip_suffix(".M3U8"))
        .or_else(|| raw_name.trim().strip_suffix(".mpd"))
        .or_else(|| raw_name.trim().strip_suffix(".MPD"))
        .unwrap_or_else(|| strip_mp4_ext(raw_name));
    let download_name = sanitize_filename(stem, "mp4");

    let stream = CleanupStream {
        inner: Some(ReaderStream::new(file)),
        temp_dir,
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("video/mp4"))
        .header(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&format!("attachment; filename=\"{download_name}\""))
                .unwrap_or_else(|_| HeaderValue::from_static("attachment; filename=\"video.mp4\"")),
        );
    if file_size > 0 {
        if let Ok(len_val) = HeaderValue::from_str(&file_size.to_string()) {
            builder = builder.header(header::CONTENT_LENGTH, len_val);
        }
    }
    builder.body(Body::from_stream(stream)).map_err(|e| {
        AppError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Lỗi tạo response: {e}"),
        )
    })
}

async fn api_download_mp4(
    State(state): State<Arc<AppState>>,
    Query(query): Query<DownloadMp4Query>,
) -> Result<Response, AppError> {
    let url = query.url.trim();
    if !is_valid_url(url) {
        return Err(AppError(
            StatusCode::BAD_REQUEST,
            "URL không hợp lệ.".to_string(),
        ));
    }

    let parsed = Url::parse(url)
        .map_err(|_| AppError(StatusCode::BAD_REQUEST, "URL không hợp lệ.".to_string()))?;

    let valid_referer = query
        .referer
        .as_deref()
        .map(str::trim)
        .filter(|r| is_valid_url(r));
    let raw_name = query
        .filename
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(String::from)
        .unwrap_or_else(|| filename_from_url(&parsed, 0));

    let is_stream = matches!(query.kind.as_deref(), Some("hls") | Some("dash"))
        || is_hls_url(&parsed)
        || is_dash_url(&parsed);
    if is_stream {
        return download_via_ytdlp(&state, url, valid_referer, &raw_name).await;
    }

    // 4-step fallback chain for direct MP4:
    // 1. Referer only (no unsolicited Origin on non-CORS GET)
    // 2. Referer + Origin
    // 3. No Referer / No Origin
    // 4. yt-dlp fallback
    let mut attempts: Vec<(Option<&str>, bool)> = Vec::new();
    if let Some(r) = valid_referer {
        attempts.push((Some(r), false));
        attempts.push((Some(r), true));
        attempts.push((None, false));
    } else {
        attempts.push((None, false));
    }

    let mut chosen_resp: Option<reqwest::Response> = None;
    let mut last_status: Option<u16> = None;

    for (ref_opt, send_origin) in attempts {
        let mut req = state
            .http_client
            .get(parsed.clone())
            .header(ACCEPT, "*/*")
            .header(ACCEPT_LANGUAGE, "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7");
        if let Some(r) = ref_opt {
            req = req.header(REFERER, r);
            if send_origin {
                if let Some(origin) = origin_from_url(r) {
                    req = req.header(ORIGIN, origin);
                }
            }
        }

        match timeout(Duration::from_secs(30), req.send()).await {
            Ok(Ok(r)) => {
                if r.status().is_success() {
                    chosen_resp = Some(r);
                    break;
                }
                let code = r.status().as_u16();
                last_status = Some(code);
                if !matches!(code, 400 | 401 | 403) {
                    break;
                }
            }
            Ok(Err(e)) => {
                eprintln!("[download-mp4] reqwest error for {url}: {e}");
                break;
            }
            Err(_) => {
                eprintln!("[download-mp4] reqwest timeout for {url}");
                break;
            }
        }
    }

    let Some(resp) = chosen_resp else {
        eprintln!(
            "[download-mp4] direct reqwest failed for {url} (status: {:?}), falling back to yt-dlp",
            last_status
        );
        return download_via_ytdlp(&state, url, valid_referer, &raw_name).await;
    };

    let download_name = sanitize_filename(strip_mp4_ext(&raw_name), "mp4");

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, HeaderValue::from_static("video/mp4"))
        .header(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&format!("attachment; filename=\"{download_name}\""))
                .unwrap_or_else(|_| HeaderValue::from_static("attachment; filename=\"video.mp4\"")),
        );

    if let Some(len) = parse_content_length(&resp) {
        if let Ok(len_val) = HeaderValue::from_str(&len.to_string()) {
            builder = builder.header(header::CONTENT_LENGTH, len_val);
        }
    }

    builder
        .body(Body::from_stream(resp.bytes_stream()))
        .map_err(|e| {
            AppError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Lỗi tạo response: {e}"),
            )
        })
}

async fn api_health() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

#[tokio::main]
async fn main() {
    let http_client = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
        .connect_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::limited(10))
        .build()
        .expect("Không khởi tạo được HTTP client");

    let state = Arc::new(AppState {
        download_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_JOBS)),
        job_counter: AtomicU64::new(1),
        http_client,
    });

    let cors = CorsLayer::permissive().allow_private_network(true);

    let app = Router::new()
        .route("/", get(index))
        .route("/api/health", get(api_health))
        .route("/api/info", post(api_info))
        .route("/api/download", get(api_download))
        .route("/api/scan-mp4", post(api_scan_mp4))
        .route("/api/download-mp4", get(api_download_mp4))
        .layer(cors)
        .with_state(state);

    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("{host}:{port}");
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .unwrap_or_else(|e| panic!("Không bind được {addr}: {e}"));

    println!("Server đang chạy tại http://{addr}");
    axum::serve(listener, app).await.expect("Server dừng lỗi");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_mp4_urls() {
        let base = Url::parse("https://example.com/watch/page.html").unwrap();
        let html = r#"
            <html>
              <body>
                <video src="/clips/a.mp4"></video>
                <source src="https://cdn.example.com/b.mp4?k=1&amp;v=2" type="video/mp4">
                <source src="/clips/a.mp4">
                <img src="/thumb/pic.jpg">
                <a href="https://example.com/other.webm">webm</a>
                <a href="https://example.com/page.html">html</a>
                <script>
                  const data = {"url":"https:\/\/cdn.example.com\/c.mp4","alt":"//cdn.example.com/d.mp4"};
                  const dup = "https://cdn.example.com/b.mp4?k=1&v=2";
                </script>
              </body>
            </html>
        "#;

        let urls: Vec<String> = extract_mp4_urls(html, &base)
            .into_iter()
            .map(|u| u.to_string())
            .collect();

        assert_eq!(
            urls,
            vec![
                "https://example.com/clips/a.mp4",
                "https://cdn.example.com/b.mp4?k=1&v=2",
                "https://cdn.example.com/c.mp4",
                "https://cdn.example.com/d.mp4",
            ]
        );
    }

    #[test]
    fn test_extract_page_title() {
        let html = r#"<html><head><title>  Demo &amp; Test
            Page &quot;1&quot; &#39;ok&#39; </title></head></html>"#;
        assert_eq!(extract_page_title(html, "fallback"), "Demo & Test Page \"1\" 'ok'");
        assert_eq!(extract_page_title("<html></html>", "fallback"), "fallback");
    }

    #[test]
    fn test_strip_mp4_ext() {
        assert_eq!(strip_mp4_ext("clip.mp4"), "clip");
        assert_eq!(strip_mp4_ext("CLIP.MP4"), "CLIP");
        assert_eq!(strip_mp4_ext("video"), "video");
    }

    #[test]
    fn test_extract_encoded_and_typed_mp4() {
        let base = Url::parse("https://example.com/watch").unwrap();
        let html = r#"
            <video>
              <source type="video/mp4" src="/stream/999">
            </video>
            <script>
              const a = "https:\u002F\u002Fcdn.example.com\u002Fv1.mp4";
              const b = "https%3A%2F%2Fcdn.example.com%2Fv2.mp4%3Fsig%3Dabc";
            </script>
        "#;
        let urls = extract_mp4_urls(html, &base);
        let strs: Vec<String> = urls.into_iter().map(|u| u.to_string()).collect();
        assert!(strs.contains(&"https://example.com/stream/999".to_string()));
        assert!(strs.contains(&"https://cdn.example.com/v1.mp4".to_string()));
        assert!(strs.contains(&"https://cdn.example.com/v2.mp4?sig=abc".to_string()));
    }

    #[test]
    fn test_extract_crawl_links() {
        let page = Url::parse("https://www.example.com/index.html").unwrap();
        let html = r#"
            <a href="/about">About</a>
            <a href="/video/123">Watch Video</a>
            <a href="/static/logo.png">Logo</a>
            <a href="https://other.org/video/9">External</a>
            <iframe src="https://player.thirdparty.net/embed/42"></iframe>
            <script src="/js/player.js"></script>
            <script src="https://cdn.other.org/analytics.js"></script>
        "#;
        let links = extract_crawl_links(html, &page, "example.com", true);
        assert_eq!(
            links.pages.iter().map(|u| u.as_str()).collect::<Vec<_>>(),
            vec!["https://www.example.com/video/123", "https://www.example.com/about"]
        );
        assert_eq!(
            links.iframes.iter().map(|u| u.as_str()).collect::<Vec<_>>(),
            vec!["https://player.thirdparty.net/embed/42"]
        );
        assert_eq!(
            links.scripts.iter().map(|u| u.as_str()).collect::<Vec<_>>(),
            vec!["https://www.example.com/js/player.js"]
        );
    }

    #[test]
    fn test_is_ad_url() {
        assert!(is_ad_url(&Url::parse("https://pubads.g.doubleclick.net/gampad/ads.mp4").unwrap()));
        assert!(is_ad_url(&Url::parse("https://cdn.example.com/ads/preroll_15s.mp4").unwrap()));
        assert!(is_ad_url(&Url::parse("https://syndication.exosrv.com/video.mp4").unwrap()));
        assert!(!is_ad_url(&Url::parse("https://cdn.example.com/videos/movie_1080p.mp4").unwrap()));
    }

    #[test]
    fn test_parse_content_range_total() {
        assert_eq!(parse_content_range_total("bytes 0-1023/52428800"), Some(52_428_800));
        assert_eq!(parse_content_range_total("bytes 0-0/*"), None);
        assert_eq!(parse_content_range_total("invalid"), None);
    }

    #[test]
    fn test_is_hls_url() {
        assert!(is_hls_url(&Url::parse("https://cdn.example.com/master.m3u8").unwrap()));
        assert!(is_hls_url(&Url::parse("https://cdn.example.com/play?src=a.m3u8&t=1").unwrap()));
        assert!(!is_hls_url(&Url::parse("https://cdn.example.com/video.mp4").unwrap()));
    }

    #[test]
    fn test_sort_media_files() {
        let mut files = vec![
            Mp4File {
                url: "https://doubleclick.net/ad.mp4".into(),
                filename: "ad.mp4".into(),
                size: Some(10_000_000),
                source_page: "".into(),
                kind: "mp4".into(),
                is_ad: true,
            },
            Mp4File {
                url: "https://cdn.example.com/tiny.mp4".into(),
                filename: "tiny.mp4".into(),
                size: Some(200_000),
                source_page: "".into(),
                kind: "mp4".into(),
                is_ad: false,
            },
            Mp4File {
                url: "https://cdn.example.com/stream.m3u8".into(),
                filename: "stream.mp4".into(),
                size: None,
                source_page: "".into(),
                kind: "hls".into(),
                is_ad: false,
            },
            Mp4File {
                url: "https://cdn.example.com/real.mp4".into(),
                filename: "real.mp4".into(),
                size: Some(50_000_000),
                source_page: "".into(),
                kind: "mp4".into(),
                is_ad: false,
            },
        ];
        sort_media_files(&mut files);
        let names: Vec<&str> = files.iter().map(|f| f.filename.as_str()).collect();
        assert_eq!(names, vec!["real.mp4", "stream.mp4", "tiny.mp4", "ad.mp4"]);
    }

    #[test]
    fn test_is_dash_and_origin() {
        assert!(is_dash_url(&Url::parse("https://cdn.example.com/manifest.mpd").unwrap()));
        assert!(is_dash_url(&Url::parse("https://cdn.example.com/play?src=a.mpd&x=1").unwrap()));
        assert!(!is_dash_url(&Url::parse("https://cdn.example.com/video.mp4").unwrap()));

        assert_eq!(
            origin_from_url("https://player.example.com:8443/embed/123?a=1"),
            Some("https://player.example.com:8443".to_string())
        );
        assert_eq!(
            origin_from_url("https://example.com/watch"),
            Some("https://example.com".to_string())
        );
    }

    #[test]
    fn test_extract_hls_and_dash_candidates() {
        let base = Url::parse("https://example.com/watch").unwrap();
        let html = r#"
            <script>
              const hls = "https:\/\/cdn.example.com\/master.m3u8?token=abc";
              const dash = "https://cdn.example.com/video.mpd";
            </script>
        "#;
        let cands = extract_mp4_candidates(html, &base);
        let pairs: Vec<(String, String)> = cands
            .into_iter()
            .map(|c| (c.url.to_string(), c.kind))
            .collect();
        assert!(pairs.contains(&("https://cdn.example.com/master.m3u8?token=abc".into(), "hls".into())));
        assert!(pairs.contains(&("https://cdn.example.com/video.mpd".into(), "dash".into())));
    }

    #[test]
    fn test_sort_media_files_with_dash() {
        let mut files = vec![
            Mp4File {
                url: "https://cdn.example.com/tiny.mp4".into(),
                filename: "tiny.mp4".into(),
                size: Some(200_000),
                source_page: "".into(),
                kind: "mp4".into(),
                is_ad: false,
            },
            Mp4File {
                url: "https://cdn.example.com/dash.mpd".into(),
                filename: "dash.mp4".into(),
                size: None,
                source_page: "".into(),
                kind: "dash".into(),
                is_ad: false,
            },
            Mp4File {
                url: "https://cdn.example.com/real.mp4".into(),
                filename: "real.mp4".into(),
                size: Some(20_000_000),
                source_page: "".into(),
                kind: "mp4".into(),
                is_ad: false,
            },
        ];
        sort_media_files(&mut files);
        let names: Vec<&str> = files.iter().map(|f| f.filename.as_str()).collect();
        assert_eq!(names, vec!["real.mp4", "dash.mp4", "tiny.mp4"]);
    }
}