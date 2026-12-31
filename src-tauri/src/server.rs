use axum::{
    body::Body,
    extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{delete, get, post},
    Json, Router,
};
use futures_util::StreamExt;
use percent_encoding::{percent_decode_str, utf8_percent_encode, NON_ALPHANUMERIC};
use qrcode::{render::svg, QrCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    fs::{self, File, OpenOptions},
    io::SeekFrom,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    sync::broadcast,
};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

#[cfg(windows)]
use std::os::windows::fs::FileExt;
#[cfg(unix)]
use std::os::unix::fs::FileExt;

pub const APP_VERSION: &str = env!("CARGO_PKG_VERSION");
const DISCOVERY_PORT: u16 = 53318;
const STREAM_BUF_SIZE: usize = 4 * 1024 * 1024;
const GITHUB_REPO: &str = "toptopvibecoder/wifi-file-drop";

const INDEX_HTML: &[u8] = include_bytes!("../../public/index.html");
const ICON_180: &[u8] = include_bytes!("../../public/icon-180.png");
const ICON_512: &[u8] = include_bytes!("../../public/icon-512.png");
const MANIFEST_JSON: &[u8] = include_bytes!("../../public/manifest.json");

#[derive(Clone)]
pub struct SseMsg {
    pub event: String,
    pub data: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileMetaEntry {
    pub owner_device_id: String,
    pub device_label: String,
    pub created_at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteItem {
    pub id: String,
    pub text: String,
    pub owner_device_id: String,
    pub device_label: String,
    pub created_at: u64,
}

#[derive(Clone)]
pub struct ConnectedClient {
    pub id: String,
    pub device: String,
    pub ip: String,
    pub label: String,
    pub last_seen: u64,
}

#[derive(Clone)]
pub struct DiscoveredPeer {
    pub id: String,
    pub name: String,
    pub ip: String,
    pub port: u16,
    pub last_seen: u64,
}

#[derive(Clone)]
pub struct ActiveTransfer {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub received: u64,
    pub client_id: String,
    pub from: String,
    pub started_at: Instant,
}

pub struct ChunkUploadSession {
    pub file: Arc<File>,
    pub temp_path: PathBuf,
    pub final_path: PathBuf,
    pub name: String,
    pub owner_device_id: String,
    pub device_label: String,
}

pub struct ScanState {
    pub scanning: bool,
    pub scanned_at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferFileSummary {
    pub name: String,
    pub size: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingTransferRequest {
    pub id: String,
    pub from_name: String,
    pub from_ip: String,
    pub from_device: String,
    pub files: Vec<TransferFileSummary>,
    pub total_size: u64,
    pub status: String, // "pending" | "accepted" | "declined" | "cancelled"
    pub created_at: u64,
}

pub struct AppState {
    pub instance_id: String,
    pub port: u16,
    pub shared_dir: PathBuf,
    pub meta_path: PathBuf,
    pub sync_version: AtomicU64,
    pub shared_streams: Mutex<u8>,
    pub auto_accept: Mutex<bool>,
    pub ip_aliases: Mutex<HashMap<String, String>>,
    pub file_meta: Mutex<HashMap<String, FileMetaEntry>>,
    pub notes: Mutex<Vec<NoteItem>>,
    pub sse_tx: broadcast::Sender<SseMsg>,
    pub sse_clients: Mutex<HashMap<String, ConnectedClient>>,
    pub seen_clients: Mutex<HashMap<String, ConnectedClient>>,
    pub peers: Mutex<HashMap<String, DiscoveredPeer>>,
    pub scan_state: Mutex<ScanState>,
    pub active_transfers: Mutex<HashMap<String, ActiveTransfer>>,
    pub pending_requests: Mutex<HashMap<String, PendingTransferRequest>>,
    pub last_transfer_bcast: Mutex<Instant>,
    pub chunk_sessions: Mutex<HashMap<String, ChunkUploadSession>>,
    pub downloaded_update_path: Mutex<Option<PathBuf>>,
    pub downloaded_update_version: Mutex<Option<String>>,
    pub on_shutdown: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

const ADJECTIVES: &[&str] = &[
    "Cobalt", "Silver", "Arctic", "Velvet", "Crimson", "Solar", "Obsidian", "Amber",
    "Lunar", "Sonic", "Onyx", "Prism", "Titan", "Nova", "Frost", "Apex",
    "Cipher", "Storm", "Ivory", "Nitro", "Azure", "Phantom", "Vortex", "Kestrel",
];

const NOUNS: &[&str] = &[
    "Falcon", "Fox", "Lynx", "Wolf", "Hawk", "Panther", "Raven", "Tiger",
    "Otter", "Viper", "Crane", "Orca", "Stag", "Cobra", "Jaguar", "Puma",
    "Owl", "Mantis", "Heron", "Bison", "Draco", "Condor", "Shark", "Pegasus",
];

fn deterministic_pseudonym(key: &str) -> String {
    // FNV-1a 64-bit hash -> deterministic cool pseudonym permanently bound to IP
    let mut h: u64 = 0xcbf29ce484222325;
    for b in key.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    let adj = ADJECTIVES[(h as usize) % ADJECTIVES.len()];
    let noun = NOUNS[((h >> 16) as usize) % NOUNS.len()];
    format!("{} {}", adj, noun)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn clean_ip(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                v4.to_string()
            } else {
                v6.to_string()
            }
        }
    }
}

fn is_local_ip(ip: IpAddr) -> bool {
    ip.is_loopback()
}

fn parse_client_label(ua: &str) -> String {
    let u = ua.to_lowercase();
    if u.contains("iphone") {
        "iPhone".into()
    } else if u.contains("ipad") {
        "iPad".into()
    } else if u.contains("android") {
        "Android Phone".into()
    } else if u.contains("windows") {
        "Windows PC".into()
    } else if u.contains("macintosh") || u.contains("mac os x") {
        "Mac".into()
    } else if u.contains("linux") {
        "Linux PC".into()
    } else {
        "Browser Device".into()
    }
}

fn detect_device(ip: IpAddr, headers: &HeaderMap) -> &'static str {
    if is_local_ip(ip) {
        return "laptop";
    }
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_lowercase();
    if ua.contains("android")
        || ua.contains("iphone")
        || ua.contains("ipad")
        || ua.contains("ipod")
        || ua.contains("mobile")
    {
        "phone"
    } else {
        "laptop"
    }
}

fn host_name() -> String {
    hostname::get()
        .ok()
        .and_then(|s| s.into_string().ok())
        .unwrap_or_else(|| "Windows PC".into())
}

pub fn get_lan_ips() -> Vec<Ipv4Addr> {
    let mut preferred = Vec::new();
    let mut fallback = Vec::new();

    if let Ok(ifaces) = local_ip_address::list_afinet_netifas() {
        for (name, ip) in ifaces {
            if let IpAddr::V4(v4) = ip {
                if v4.is_loopback() || v4.is_link_local() {
                    continue;
                }
                let lower = name.to_lowercase();
                let is_virtual = lower.contains("virtual")
                    || lower.contains("vmware")
                    || lower.contains("vbox")
                    || lower.contains("wsl")
                    || lower.contains("docker")
                    || lower.contains("hyper-v")
                    || lower.contains("loopback");
                if !is_virtual
                    && (lower.contains("wi-fi")
                        || lower.contains("wifi")
                        || lower.contains("wlan")
                        || lower.contains("ethernet"))
                {
                    preferred.push(v4);
                } else if !is_virtual {
                    fallback.push(v4);
                }
            }
        }
    }

    preferred.extend(fallback);
    if preferred.is_empty() {
        if let Ok(IpAddr::V4(v4)) = local_ip_address::local_ip() {
            if !v4.is_loopback() {
                preferred.push(v4);
            }
        }
    }
    let mut seen = HashSet::new();
    preferred.retain(|ip| seen.insert(*ip));
    preferred
}

fn sanitize_filename(raw: &str) -> String {
    let base = Path::new(raw)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file")
        .trim();
    let mut out: String = base
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
                || (c as u32) < 0x20
            {
                '_'
            } else {
                c
            }
        })
        .collect();
    if out.is_empty() || out == "." || out == ".." {
        out = format!("file_{}", now_ms());
    }
    out
}

fn get_unique_path(shared_dir: &Path, raw_name: &str) -> (String, PathBuf) {
    let safe = sanitize_filename(raw_name);
    let p = Path::new(&safe);
    let stem = p
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file")
        .to_string();
    let ext = p
        .extension()
        .and_then(|s| s.to_str())
        .map(|e| format!(".{}", e))
        .unwrap_or_default();

    let mut candidate = safe;
    let mut counter = 1u32;
    while shared_dir.join(&candidate).exists() {
        candidate = format!("{} ({}){}", stem, counter, ext);
        counter += 1;
    }
    let full = shared_dir.join(&candidate);
    (candidate, full)
}

fn resolve_shared_file(shared_dir: &Path, raw_name: &str) -> Option<PathBuf> {
    let base = Path::new(raw_name).file_name()?.to_str()?;
    if base.is_empty() || base == "." || base == ".." || base == ".wifidrop-meta.json" {
        return None;
    }
    let full = shared_dir.join(base);
    if full.parent()? != shared_dir {
        return None;
    }
    Some(full)
}

struct RequesterScope {
    is_host: bool,
    device_id: String,
    device_label: String,
}

fn get_scope(
    state: &AppState,
    ip: IpAddr,
    headers: &HeaderMap,
    query_device_id: Option<&str>,
) -> RequesterScope {
    let is_host = is_local_ip(ip);
    let hdr_id = headers
        .get("x-device-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let device_id = hdr_id
        .or_else(|| query_device_id.map(|s| s.to_string()))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| if is_host { "pc".into() } else { "unknown".into() });
    let alias_ip = if is_host {
        state.host_lan_ip()
    } else {
        clean_ip(ip)
    };
    let device_label = state.alias_for_ip(&alias_ip);
    RequesterScope {
        is_host,
        device_id,
        device_label,
    }
}

impl AppState {
    pub fn new(shared_dir: PathBuf, port: u16) -> Arc<Self> {
        let _ = fs::create_dir_all(&shared_dir);
        let meta_path = shared_dir.join(".wifidrop-meta.json");
        let mut file_meta: HashMap<String, FileMetaEntry> = HashMap::new();
        let mut ip_aliases: HashMap<String, String> = HashMap::new();
        let mut shared_streams: u8 = 1;
        let mut auto_accept: bool = false;

        if let Ok(raw) = fs::read_to_string(&meta_path) {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                if let Some(obj) = val.as_object() {
                    if let Some(s) = obj
                        .get("__settings")
                        .and_then(|x| x.get("streams"))
                        .and_then(|x| x.as_u64())
                    {
                        shared_streams = (s as u8).clamp(1, 8);
                    }
                    if let Some(aa) = obj
                        .get("__settings")
                        .and_then(|x| x.get("autoAccept"))
                        .and_then(|x| x.as_bool())
                    {
                        auto_accept = aa;
                    }
                    if let Some(aliases) = obj.get("__aliases").and_then(|x| x.as_object()) {
                        for (k, v) in aliases {
                            if let Some(name) = v.as_str() {
                                ip_aliases.insert(k.clone(), name.to_string());
                            }
                        }
                    }
                    for (k, v) in obj {
                        if k == "__settings" || k == "__aliases" {
                            continue;
                        }
                        if let Ok(entry) = serde_json::from_value::<FileMetaEntry>(v.clone()) {
                            file_meta.insert(k.clone(), entry);
                        }
                    }
                }
            }
        }

        let (sse_tx, _) = broadcast::channel(128);
        Arc::new(Self {
            instance_id: Uuid::new_v4().to_string()[..12].to_string(),
            port,
            shared_dir,
            meta_path,
            sync_version: AtomicU64::new(1),
            shared_streams: Mutex::new(shared_streams),
            auto_accept: Mutex::new(auto_accept),
            ip_aliases: Mutex::new(ip_aliases),
            file_meta: Mutex::new(file_meta),
            notes: Mutex::new(Vec::new()),
            sse_tx,
            sse_clients: Mutex::new(HashMap::new()),
            seen_clients: Mutex::new(HashMap::new()),
            peers: Mutex::new(HashMap::new()),
            scan_state: Mutex::new(ScanState {
                scanning: false,
                scanned_at: 0,
            }),
            active_transfers: Mutex::new(HashMap::new()),
            pending_requests: Mutex::new(HashMap::new()),
            last_transfer_bcast: Mutex::new(Instant::now() - Duration::from_secs(1)),
            chunk_sessions: Mutex::new(HashMap::new()),
            downloaded_update_path: Mutex::new(None),
            downloaded_update_version: Mutex::new(None),
            on_shutdown: Mutex::new(None),
        })
    }

    pub fn broadcast(&self, event: &str, data: Value) {
        let _ = self.sse_tx.send(SseMsg {
            event: event.to_string(),
            data: data.to_string(),
        });
    }

    pub fn bump_version(&self, event: &str, mut data: Value) {
        let v = self.sync_version.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(obj) = data.as_object_mut() {
            obj.insert("version".into(), json!(v));
        }
        self.broadcast(event, data);
    }

    pub fn host_lan_ip(&self) -> String {
        get_lan_ips()
            .first()
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "127.0.0.1".into())
    }

    pub fn alias_for_ip(&self, ip: &str) -> String {
        let mut aliases = self.ip_aliases.lock().unwrap();
        if let Some(existing) = aliases.get(ip) {
            return existing.clone();
        }
        let generated = deterministic_pseudonym(ip);
        aliases.insert(ip.to_string(), generated.clone());
        drop(aliases);
        self.save_meta();
        generated
    }

    pub fn set_alias_for_ip(&self, ip: &str, name: &str) -> String {
        let cleaned: String = name.trim().chars().take(36).collect();
        let final_name = if cleaned.is_empty() {
            deterministic_pseudonym(ip)
        } else {
            cleaned
        };
        {
            let mut aliases = self.ip_aliases.lock().unwrap();
            aliases.insert(ip.to_string(), final_name.clone());
        }
        // Also update active SSE & seen clients matching this IP
        {
            let mut clients = self.sse_clients.lock().unwrap();
            for c in clients.values_mut() {
                if c.ip == ip {
                    c.label = final_name.clone();
                }
            }
        }
        self.save_meta();
        self.broadcast("devices_updated", self.devices_snapshot_json());
        self.bump_version("files_updated", json!({ "action": "rename" }));
        final_name
    }

    pub fn save_meta(&self) {
        let streams = *self.shared_streams.lock().unwrap();
        let auto_accept = *self.auto_accept.lock().unwrap();
        let aliases = self.ip_aliases.lock().unwrap().clone();
        let meta = self.file_meta.lock().unwrap();
        let mut root = serde_json::Map::new();
        root.insert(
            "__settings".into(),
            json!({ "streams": streams, "autoAccept": auto_accept }),
        );
        root.insert("__aliases".into(), json!(aliases));
        for (k, v) in meta.iter() {
            if let Ok(val) = serde_json::to_value(v) {
                root.insert(k.clone(), val);
            }
        }
        if let Ok(text) = serde_json::to_string_pretty(&Value::Object(root)) {
            let _ = fs::write(&self.meta_path, text);
        }
    }

    pub fn record_file_meta(&self, name: &str, owner_id: &str, label: &str) {
        {
            let mut meta = self.file_meta.lock().unwrap();
            meta.insert(
                name.to_string(),
                FileMetaEntry {
                    owner_device_id: owner_id.to_string(),
                    device_label: label.to_string(),
                    created_at: now_ms(),
                },
            );
        }
        self.save_meta();
    }

    pub fn delete_file_meta(&self, name: &str) {
        let removed = self.file_meta.lock().unwrap().remove(name).is_some();
        if removed {
            self.save_meta();
        }
    }

    pub fn touch_client(&self, ip: IpAddr, headers: &HeaderMap, explicit_device: Option<&str>) {
        if is_local_ip(ip) {
            return;
        }
        let ip_str = clean_ip(ip);
        let device = match explicit_device {
            Some("phone") => "phone".to_string(),
            Some("laptop") => "laptop".to_string(),
            _ => detect_device(ip, headers).to_string(),
        };
        let ua = headers
            .get(header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let kind = parse_client_label(ua);
        let is_new = {
            let mut seen = self.seen_clients.lock().unwrap();
            let existed = seen.contains_key(&ip_str);
            seen.insert(
                ip_str.clone(),
                ConnectedClient {
                    id: ip_str.clone(),
                    device,
                    ip: ip_str,
                    label: kind,
                    last_seen: now_ms(),
                },
            );
            !existed
        };
        if is_new {
            self.broadcast("presence", self.presence_json());
            self.broadcast("devices_updated", self.devices_snapshot_json());
        }
    }

    pub fn active_remote_clients(&self) -> Vec<ConnectedClient> {
        let now = now_ms();
        let mut by_ip: HashMap<String, ConnectedClient> = HashMap::new();
        {
            let clients = self.sse_clients.lock().unwrap();
            for c in clients.values() {
                if c.ip != "127.0.0.1" && c.ip != "::1" {
                    by_ip.insert(c.ip.clone(), c.clone());
                }
            }
        }
        {
            let mut seen = self.seen_clients.lock().unwrap();
            seen.retain(|_, c| now.saturating_sub(c.last_seen) <= 15_000);
            for (ip, c) in seen.iter() {
                by_ip.entry(ip.clone()).or_insert_with(|| c.clone());
            }
        }
        by_ip.into_values().collect()
    }

    pub fn presence_json(&self) -> Value {
        let remotes = self.active_remote_clients();
        let mut phones = 0usize;
        let mut laptops = 1usize; // host PC
        for c in &remotes {
            if c.device == "phone" {
                phones += 1;
            } else {
                laptops += 1;
            }
        }
        json!({ "phones": phones, "laptops": laptops })
    }

    pub fn transfer_list_json(&self) -> Value {
        let map = self.active_transfers.lock().unwrap();
        let list: Vec<Value> = map
            .values()
            .map(|t| {
                let elapsed = t.started_at.elapsed().as_secs_f64().max(0.1);
                json!({
                    "id": t.id,
                    "name": t.name,
                    "size": t.size,
                    "received": t.received,
                    "clientId": t.client_id,
                    "from": t.from,
                    "speed": (t.received as f64 / elapsed).round() as u64,
                })
            })
            .collect();
        Value::Array(list)
    }

    pub fn broadcast_transfers(&self, force: bool) {
        let should = {
            let mut last = self.last_transfer_bcast.lock().unwrap();
            if force || last.elapsed() >= Duration::from_millis(150) {
                *last = Instant::now();
                true
            } else {
                false
            }
        };
        if should {
            self.broadcast(
                "transfers_updated",
                json!({ "transfers": self.transfer_list_json() }),
            );
        }
    }

    pub fn devices_snapshot_json(&self) -> Value {
        let lan_ips = get_lan_ips();
        let host_ip = lan_ips
            .first()
            .map(|ip| ip.to_string())
            .unwrap_or_else(|| "127.0.0.1".into());
        let host_alias = self.alias_for_ip(&host_ip);
        let lan_urls: Vec<String> = lan_ips
            .into_iter()
            .map(|ip| format!("http://{}:{}", ip, self.port))
            .collect();

        let connected: Vec<Value> = self
            .active_remote_clients()
            .into_iter()
            .map(|c| {
                let alias = self.alias_for_ip(&c.ip);
                json!({
                    "ip": c.ip,
                    "device": c.device,
                    "label": alias,
                    "deviceKind": c.label,
                    "isLocal": false,
                })
            })
            .collect();

        let peers: Vec<Value> = {
            let now = now_ms();
            let mut map = self.peers.lock().unwrap();
            map.retain(|_, p| now.saturating_sub(p.last_seen) <= 25_000);
            map.values()
                .map(|p| {
                    let alias = self.ip_aliases.lock().unwrap().get(&p.ip).cloned().unwrap_or_else(|| p.name.clone());
                    json!({
                        "id": p.id,
                        "name": alias,
                        "ip": p.ip,
                        "port": p.port,
                        "url": format!("http://{}:{}", p.ip, p.port),
                        "lastSeen": p.last_seen,
                    })
                })
                .collect()
        };

        let scan = {
            let s = self.scan_state.lock().unwrap();
            json!({ "scanning": s.scanning, "scannedAt": s.scanned_at })
        };

        json!({
            "self": {
                "name": host_alias,
                "hostname": host_name(),
                "ip": host_ip,
                "port": self.port,
                "lanUrls": lan_urls,
            },
            "connected": connected,
            "peers": peers,
            "scan": scan,
        })
    }

    fn list_files_scoped(&self, scope: &RequesterScope) -> Vec<Value> {
        let meta = self.file_meta.lock().unwrap();
        let mut items: Vec<(u64, Value)> = Vec::new();
        if let Ok(entries) = fs::read_dir(&self.shared_dir) {
            for entry in entries.flatten() {
                let fname = match entry.file_name().into_string() {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                if fname.ends_with(".uploading") || fname == ".wifidrop-meta.json" {
                    continue;
                }
                let md = match entry.metadata() {
                    Ok(m) if m.is_file() => m,
                    _ => continue,
                };
                let (owner_id, dev_label) = match meta.get(&fname) {
                    Some(m) => (m.owner_device_id.as_str(), m.device_label.as_str()),
                    None => ("pc", "Laptop"),
                };
                if !scope.is_host && owner_id != "pc" && owner_id != scope.device_id {
                    continue;
                }
                let mod_ms = md
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                items.push((
                    mod_ms,
                    json!({
                        "name": fname,
                        "size": md.len(),
                        "modifiedAt": mod_ms,
                        "ownerDeviceId": owner_id,
                        "deviceLabel": dev_label,
                    }),
                ));
            }
        }
        items.sort_by(|a, b| b.0.cmp(&a.0));
        items.into_iter().map(|(_, v)| v).collect()
    }

    fn list_notes_scoped(&self, scope: &RequesterScope) -> Vec<NoteItem> {
        let notes = self.notes.lock().unwrap();
        if scope.is_host {
            return notes.clone();
        }
        notes
            .iter()
            .filter(|n| n.owner_device_id == "pc" || n.owner_device_id == scope.device_id)
            .cloned()
            .collect()
    }
}

// --- Handlers ---

async fn serve_index() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store, no-cache, must-revalidate"),
        ],
        INDEX_HTML,
    )
}

async fn serve_icon_180() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        ICON_180,
    )
}

async fn serve_icon_512() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        ICON_512,
    )
}

async fn serve_manifest() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/manifest+json; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        MANIFEST_JSON,
    )
}

#[derive(Deserialize)]
struct QrQuery {
    url: Option<String>,
}

async fn serve_qr(State(state): State<Arc<AppState>>, Query(q): Query<QrQuery>) -> impl IntoResponse {
    let target = q.url.unwrap_or_else(|| {
        get_lan_ips()
            .first()
            .map(|ip| format!("http://{}:{}", ip, state.port))
            .unwrap_or_else(|| format!("http://localhost:{}", state.port))
    });
    let svg_str = QrCode::new(target.as_bytes())
        .map(|code| {
            code.render::<svg::Color>()
                .quiet_zone(true)
                .min_dimensions(200, 200)
                .dark_color(svg::Color("#000000"))
                .light_color(svg::Color("#ffffff"))
                .build()
        })
        .unwrap_or_else(|_| "<svg xmlns=\"http://www.w3.org/2000/svg\"/>".into());

    (
        [
            (header::CONTENT_TYPE, "image/svg+xml; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        svg_str,
    )
}

async fn api_info(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Json<Value> {
    state.touch_client(addr.ip(), &headers, None);
    let lan_urls: Vec<String> = get_lan_ips()
        .into_iter()
        .map(|ip| format!("http://{}:{}", ip, state.port))
        .collect();
    let streams = *state.shared_streams.lock().unwrap();
    let auto_accept = *state.auto_accept.lock().unwrap();
    let is_local = is_local_ip(addr.ip());
    let viewer_ip = if is_local {
        state.host_lan_ip()
    } else {
        clean_ip(addr.ip())
    };
    let my_alias = state.alias_for_ip(&viewer_ip);
    let pending_reqs: Vec<PendingTransferRequest> = if is_local {
        state
            .pending_requests
            .lock()
            .unwrap()
            .values()
            .filter(|r| r.status == "pending")
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    Json(json!({
        "device": detect_device(addr.ip(), &headers),
        "viewerIp": viewer_ip,
        "myName": my_alias,
        "appVersion": APP_VERSION,
        "streams": streams,
        "autoAccept": auto_accept,
        "pendingRequests": pending_reqs,
        "lanUrls": lan_urls,
        "port": state.port,
        "sharedDir": state.shared_dir.to_string_lossy(),
        "version": state.sync_version.load(Ordering::SeqCst),
        "presence": state.presence_json(),
        "devices": state.devices_snapshot_json(),
    }))
}

#[derive(Deserialize)]
struct RenameDeviceBody {
    ip: String,
    name: String,
}

async fn api_rename_device(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RenameDeviceBody>,
) -> Json<Value> {
    let new_name = state.set_alias_for_ip(&body.ip, &body.name);
    Json(json!({ "ok": true, "ip": body.ip, "name": new_name, "devices": state.devices_snapshot_json() }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettingsBody {
    streams: Option<u8>,
    auto_accept: Option<bool>,
}

async fn api_settings(
    State(state): State<Arc<AppState>>,
    Json(body): Json<SettingsBody>,
) -> Json<Value> {
    let mut changed = false;
    if let Some(s) = body.streams {
        let clamped = s.clamp(1, 8);
        *state.shared_streams.lock().unwrap() = clamped;
        changed = true;
    }
    if let Some(aa) = body.auto_accept {
        *state.auto_accept.lock().unwrap() = aa;
        changed = true;
    }
    let streams = *state.shared_streams.lock().unwrap();
    let auto_accept = *state.auto_accept.lock().unwrap();
    if changed {
        state.save_meta();
        state.broadcast(
            "settings_updated",
            json!({ "streams": streams, "autoAccept": auto_accept }),
        );
    }
    Json(json!({ "ok": true, "streams": streams, "autoAccept": auto_accept }))
}

#[derive(Deserialize)]
struct TransferRequestBody {
    files: Vec<TransferFileSummary>,
}

async fn api_transfer_request(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<TransferRequestBody>,
) -> Json<Value> {
    let is_local = is_local_ip(addr.ip());
    let auto_accept = *state.auto_accept.lock().unwrap();
    let id = Uuid::new_v4().to_string()[..12].to_string();
    let total_size: u64 = body.files.iter().map(|f| f.size).sum();

    // Host PC or Auto-Accept mode approves immediately
    if is_local || auto_accept {
        return Json(json!({ "ok": true, "id": id, "status": "accepted" }));
    }

    let ip_str = clean_ip(addr.ip());
    let from_name = state.alias_for_ip(&ip_str);
    let from_device = detect_device(addr.ip(), &headers).to_string();

    let req_item = PendingTransferRequest {
        id: id.clone(),
        from_name,
        from_ip: ip_str,
        from_device,
        files: body.files,
        total_size,
        status: "pending".into(),
        created_at: now_ms(),
    };

    {
        let mut map = state.pending_requests.lock().unwrap();
        let cutoff = now_ms().saturating_sub(120_000);
        map.retain(|_, r| r.created_at >= cutoff);
        map.insert(id.clone(), req_item.clone());
    }

    state.broadcast("transfer_request", json!(req_item));
    Json(json!({ "ok": true, "id": id, "status": "pending" }))
}

#[derive(Deserialize)]
struct TransferRespondBody {
    id: String,
    decision: String, // "accepted" | "declined" | "cancelled"
    #[serde(rename = "alwaysAccept")]
    always_accept: Option<bool>,
}

async fn api_transfer_respond(
    State(state): State<Arc<AppState>>,
    Json(body): Json<TransferRespondBody>,
) -> Json<Value> {
    let decision = match body.decision.as_str() {
        "accepted" | "declined" | "cancelled" => body.decision.clone(),
        _ => "declined".to_string(),
    };
    if body.always_accept == Some(true) && decision == "accepted" {
        *state.auto_accept.lock().unwrap() = true;
        state.save_meta();
        let streams = *state.shared_streams.lock().unwrap();
        state.broadcast(
            "settings_updated",
            json!({ "streams": streams, "autoAccept": true }),
        );
    }
    if let Some(req) = state.pending_requests.lock().unwrap().get_mut(&body.id) {
        req.status = decision.clone();
    }
    state.broadcast(
        "transfer_decision",
        json!({ "id": body.id, "status": decision }),
    );
    Json(json!({ "ok": true, "id": body.id, "status": decision }))
}

async fn api_transfer_status(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> Json<Value> {
    let status = state
        .pending_requests
        .lock()
        .unwrap()
        .get(&id)
        .map(|r| r.status.clone())
        .unwrap_or_else(|| "declined".into());
    Json(json!({ "id": id, "status": status }))
}

#[derive(Deserialize)]
struct SyncQuery {
    v: Option<u64>,
    #[serde(rename = "deviceId")]
    device_id: Option<String>,
}

async fn api_sync(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<SyncQuery>,
) -> Json<Value> {
    state.touch_client(addr.ip(), &headers, None);
    let scope = get_scope(&state, addr.ip(), &headers, q.device_id.as_deref());
    let cur_v = state.sync_version.load(Ordering::SeqCst);
    let streams = *state.shared_streams.lock().unwrap();
    let auto_accept = *state.auto_accept.lock().unwrap();
    let devices = state.devices_snapshot_json();
    let pending_reqs: Vec<PendingTransferRequest> = if is_local_ip(addr.ip()) {
        state
            .pending_requests
            .lock()
            .unwrap()
            .values()
            .filter(|r| r.status == "pending")
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    if q.v.unwrap_or(0) == cur_v {
        return Json(json!({
            "changed": false,
            "version": cur_v,
            "streams": streams,
            "autoAccept": auto_accept,
            "pendingRequests": pending_reqs,
            "presence": state.presence_json(),
            "transfers": state.transfer_list_json(),
            "devices": devices,
        }));
    }
    Json(json!({
        "changed": true,
        "version": cur_v,
        "streams": streams,
        "autoAccept": auto_accept,
        "pendingRequests": pending_reqs,
        "files": state.list_files_scoped(&scope),
        "notes": state.list_notes_scoped(&scope),
        "presence": state.presence_json(),
        "transfers": state.transfer_list_json(),
        "devices": devices,
    }))
}

#[derive(Deserialize)]
struct EventsQuery {
    device: Option<String>,
}

struct SseDropGuard {
    state: Arc<AppState>,
    id: String,
}

impl Drop for SseDropGuard {
    fn drop(&mut self) {
        self.state.sse_clients.lock().unwrap().remove(&self.id);
        self.state.broadcast("presence", self.state.presence_json());
        self.state
            .broadcast("devices_updated", self.state.devices_snapshot_json());
    }
}

async fn api_events(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<EventsQuery>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let device = match q.device.as_deref() {
        Some("phone") => "phone".to_string(),
        Some("laptop") => "laptop".to_string(),
        _ => detect_device(addr.ip(), &headers).to_string(),
    };
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let id = Uuid::new_v4().to_string();
    let client = ConnectedClient {
        id: id.clone(),
        device,
        ip: clean_ip(addr.ip()),
        label: if is_local_ip(addr.ip()) {
            format!("{} (Desktop App)", host_name())
        } else {
            parse_client_label(ua)
        },
        last_seen: now_ms(),
    };

    state.sse_clients.lock().unwrap().insert(id.clone(), client);
    let rx = state.sse_tx.subscribe();
    let connected_payload = json!({
        "version": state.sync_version.load(Ordering::SeqCst),
        "presence": state.presence_json(),
    })
    .to_string();

    state.broadcast("presence", state.presence_json());
    state.broadcast("devices_updated", state.devices_snapshot_json());

    let guard = SseDropGuard {
        state: state.clone(),
        id,
    };

    let stream = async_stream_sse(connected_payload, rx, guard);
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

fn async_stream_sse(
    initial: String,
    rx: broadcast::Receiver<SseMsg>,
    guard: SseDropGuard,
) -> impl futures_util::Stream<Item = Result<Event, Infallible>> {
    let first = futures_util::stream::once(async move {
        Ok::<Event, Infallible>(Event::default().event("connected").data(initial))
    });
    let rest = tokio_stream::wrappers::BroadcastStream::new(rx).filter_map(move |msg| {
        let _keep_alive_guard = &guard;
        let res = match msg {
            Ok(m) => Some(Ok(Event::default().event(m.event).data(m.data))),
            Err(_) => None,
        };
        futures_util::future::ready(res)
    });
    first.chain(rest)
}

#[derive(Deserialize)]
struct DeviceIdQuery {
    #[serde(rename = "deviceId")]
    device_id: Option<String>,
}

async fn api_list_files(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<DeviceIdQuery>,
) -> Json<Value> {
    let scope = get_scope(&state, addr.ip(), &headers, q.device_id.as_deref());
    Json(json!({
        "files": state.list_files_scoped(&scope),
        "version": state.sync_version.load(Ordering::SeqCst),
    }))
}

async fn api_upload_single(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let raw_hdr = match headers.get("x-file-name").and_then(|v| v.to_str().ok()) {
        Some(s) => s,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Missing X-File-Name header" })),
            )
                .into_response()
        }
    };
    let decoded = percent_decode_str(raw_hdr).decode_utf8_lossy().to_string();
    let scope = get_scope(&state, addr.ip(), &headers, None);
    let (name, final_path) = get_unique_path(&state.shared_dir, &decoded);

    let transfer_id = Uuid::new_v4().to_string()[..12].to_string();
    let total_size = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let client_id = headers
        .get("x-client-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let from = headers
        .get("x-device")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_else(|| detect_device(addr.ip(), &headers))
        .to_string();

    state.active_transfers.lock().unwrap().insert(
        transfer_id.clone(),
        ActiveTransfer {
            id: transfer_id.clone(),
            name: name.clone(),
            size: total_size,
            received: 0,
            client_id,
            from,
            started_at: Instant::now(),
        },
    );
    state.broadcast_transfers(true);

    let temp_path = state
        .shared_dir
        .join(format!("{}.{}.uploading", name, transfer_id));

    // Guard declared BEFORE file so Windows closes the file handle before Drop removes temp_path!
    struct UploadCleanup {
        state: Arc<AppState>,
        transfer_id: String,
        temp_path: PathBuf,
        completed: bool,
    }
    impl Drop for UploadCleanup {
        fn drop(&mut self) {
            self.state
                .active_transfers
                .lock()
                .unwrap()
                .remove(&self.transfer_id);
            self.state.broadcast_transfers(true);
            if !self.completed {
                let _ = fs::remove_file(&self.temp_path);
            }
        }
    }

    let mut cleanup = UploadCleanup {
        state: state.clone(),
        transfer_id: transfer_id.clone(),
        temp_path: temp_path.clone(),
        completed: false,
    };

    let raw_file = match tokio::fs::File::create(&temp_path).await {
        Ok(f) => f,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    // 4 MB buffered writer running on a pipelined task fed by a bounded mpsc channel
    // so Wi-Fi TCP draining overlaps 100% with SSD flushes (LocalSend save.rs pattern)
    let mut writer_file = tokio::io::BufWriter::with_capacity(4 * 1024 * 1024, raw_file);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<axum::body::Bytes>(32);

    let writer_handle = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            writer_file.write_all(&bytes).await?;
        }
        writer_file.flush().await?;
        Ok::<(), std::io::Error>(())
    });

    let mut stream = body.into_data_stream();
    let mut pending_bytes: u64 = 0;
    let mut stream_err: Option<String> = None;
    while let Some(chunk_res) = stream.next().await {
        match chunk_res {
            Ok(bytes) => {
                let len = bytes.len() as u64;
                if tx.send(bytes).await.is_err() {
                    stream_err = Some("Disk writer terminated".into());
                    break;
                }
                pending_bytes += len;
                if pending_bytes >= 256 * 1024 {
                    if let Some(t) = state.active_transfers.lock().unwrap().get_mut(&transfer_id) {
                        t.received += pending_bytes;
                    }
                    pending_bytes = 0;
                    state.broadcast_transfers(false);
                }
            }
            Err(e) => {
                stream_err = Some(e.to_string());
                break;
            }
        }
    }
    drop(tx); // Signal writer task to flush and close Windows file handle

    let write_res = writer_handle.await;

    if let Some(err_msg) = stream_err {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": err_msg })),
        )
            .into_response();
    }
    if !matches!(write_res, Ok(Ok(()))) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Disk write failed" })),
        )
            .into_response();
    }

    if pending_bytes > 0 {
        if let Some(t) = state.active_transfers.lock().unwrap().get_mut(&transfer_id) {
            t.received += pending_bytes;
        }
    }

    if let Err(e) = fs::rename(&temp_path, &final_path) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }
    cleanup.completed = true;
    drop(cleanup);

    state.record_file_meta(
        &name,
        if scope.is_host { "pc" } else { &scope.device_id },
        &scope.device_label,
    );
    let size = fs::metadata(&final_path).map(|m| m.len()).unwrap_or(0);
    state.bump_version("files_updated", json!({ "action": "upload", "name": name }));
    Json(json!({
        "ok": true,
        "file": { "name": name, "size": size, "modifiedAt": now_ms() }
    }))
    .into_response()
}

#[derive(Deserialize)]
struct InitUploadBody {
    name: Option<String>,
    size: Option<u64>,
}

async fn api_upload_init(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<InitUploadBody>,
) -> Response {
    let scope = get_scope(&state, addr.ip(), &headers, None);
    let (name, final_path) =
        get_unique_path(&state.shared_dir, body.name.as_deref().unwrap_or("file"));
    let upload_id = Uuid::new_v4().to_string()[..16].to_string();
    let temp_path = state
        .shared_dir
        .join(format!("{}.{}.uploading", name, upload_id));
    let total_size = body.size.unwrap_or(0);

    let file = match OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(true)
        .open(&temp_path)
    {
        Ok(f) => f,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            )
                .into_response()
        }
    };
    // Note: Do NOT call file.set_len(total_size) on Windows NTFS — jumping ahead
    // on parallel writes triggers synchronous OS zero-fill stalls on large files!

    let client_id = headers
        .get("x-client-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let from = headers
        .get("x-device")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_else(|| detect_device(addr.ip(), &headers))
        .to_string();

    state.chunk_sessions.lock().unwrap().insert(
        upload_id.clone(),
        ChunkUploadSession {
            file: Arc::new(file),
            temp_path,
            final_path,
            name: name.clone(),
            owner_device_id: if scope.is_host {
                "pc".into()
            } else {
                scope.device_id
            },
            device_label: scope.device_label,
        },
    );
    state.active_transfers.lock().unwrap().insert(
        upload_id.clone(),
        ActiveTransfer {
            id: upload_id.clone(),
            name: name.clone(),
            size: total_size,
            received: 0,
            client_id,
            from,
            started_at: Instant::now(),
        },
    );
    state.broadcast_transfers(true);

    Json(json!({ "ok": true, "uploadId": upload_id, "name": name })).into_response()
}

fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        #[cfg(windows)]
        let n = file.seek_write(buf, offset)?;
        #[cfg(unix)]
        let n = file.write_at(buf, offset)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write zero",
            ));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

async fn api_upload_chunk(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let upload_id = headers
        .get("x-upload-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let start_offset = headers
        .get("x-chunk-offset")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    let (file, cur_off) = match start_offset {
        Some(off) => {
            let guard = state.chunk_sessions.lock().unwrap();
            match guard.get(&upload_id) {
                Some(sess) => (sess.file.clone(), off),
                None => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": "Invalid upload session" })),
                    )
                        .into_response()
                }
            }
        }
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Invalid chunk offset" })),
            )
                .into_response()
        }
    };

    // Pre-size buffer from Content-Length (eliminates 2MB->4MB->8MB realloc + memcpy per chunk)
    let expected_len = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok())
        .map(|n| n.min(32 * 1024 * 1024))
        .unwrap_or(8 * 1024 * 1024);
    let mut buf = Vec::with_capacity(expected_len);
    let mut stream = body.into_data_stream();
    let mut pending_bytes: u64 = 0;
    while let Some(chunk_res) = stream.next().await {
        match chunk_res {
            Ok(bytes) => {
                let len = bytes.len() as u64;
                buf.extend_from_slice(&bytes);
                pending_bytes += len;
                if pending_bytes >= 256 * 1024 {
                    if let Some(t) = state.active_transfers.lock().unwrap().get_mut(&upload_id) {
                        t.received += pending_bytes;
                    }
                    pending_bytes = 0;
                    state.broadcast_transfers(false);
                }
            }
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    }
    if pending_bytes > 0 {
        if let Some(t) = state.active_transfers.lock().unwrap().get_mut(&upload_id) {
            t.received += pending_bytes;
        }
        state.broadcast_transfers(false);
    }

    // Single coalesced offset write per chunk (eliminates per-packet thread thrashing)
    let f = file.clone();
    let write_res = tokio::task::spawn_blocking(move || write_all_at(&f, &buf, cur_off)).await;
    if !matches!(write_res, Ok(Ok(()))) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "Disk write failed" })),
        )
            .into_response();
    }

    Json(json!({ "ok": true })).into_response()
}

#[derive(Deserialize)]
struct UploadIdBody {
    #[serde(rename = "uploadId")]
    upload_id: String,
}

async fn api_upload_complete(
    State(state): State<Arc<AppState>>,
    Json(body): Json<UploadIdBody>,
) -> Response {
    let sess = state.chunk_sessions.lock().unwrap().remove(&body.upload_id);
    state.active_transfers.lock().unwrap().remove(&body.upload_id);
    state.broadcast_transfers(true);

    let sess = match sess {
        Some(s) => s,
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Upload session not found" })),
            )
                .into_response()
        }
    };

    let temp_path = sess.temp_path.clone();
    let final_path = sess.final_path.clone();
    let name = sess.name.clone();
    let owner_id = sess.owner_device_id.clone();
    let dev_label = sess.device_label.clone();
    drop(sess); // Close Windows file handle before rename!

    if let Err(e) = fs::rename(&temp_path, &final_path) {
        let _ = fs::remove_file(&temp_path);
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response();
    }

    state.record_file_meta(&name, &owner_id, &dev_label);
    let size = fs::metadata(&final_path).map(|m| m.len()).unwrap_or(0);
    state.bump_version("files_updated", json!({ "action": "upload", "name": name }));
    Json(json!({
        "ok": true,
        "file": { "name": name, "size": size, "modifiedAt": now_ms() }
    }))
    .into_response()
}

async fn api_upload_abort(
    State(state): State<Arc<AppState>>,
    Json(body): Json<UploadIdBody>,
) -> Json<Value> {
    state.active_transfers.lock().unwrap().remove(&body.upload_id);
    state.broadcast_transfers(true);
    if let Some(sess) = state.chunk_sessions.lock().unwrap().remove(&body.upload_id) {
        let temp_path = sess.temp_path.clone();
        drop(sess);
        let _ = fs::remove_file(&temp_path);
    }
    Json(json!({ "ok": true }))
}

async fn api_download(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath(raw_name): AxumPath<String>,
    Query(q): Query<DeviceIdQuery>,
) -> Response {
    let decoded = percent_decode_str(&raw_name).decode_utf8_lossy().to_string();
    let full_path = match resolve_shared_file(&state.shared_dir, &decoded) {
        Some(p) if p.exists() => p,
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "File not found" })),
            )
                .into_response()
        }
    };

    let file_name = full_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file")
        .to_string();
    let scope = get_scope(&state, addr.ip(), &headers, q.device_id.as_deref());
    {
        let meta = state.file_meta.lock().unwrap();
        if let Some(m) = meta.get(&file_name) {
            if !scope.is_host && m.owner_device_id != "pc" && m.owner_device_id != scope.device_id {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Not authorized for this file" })),
                )
                    .into_response();
            }
        }
    }

    let total_size = match fs::metadata(&full_path) {
        Ok(m) => m.len(),
        Err(_) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "File not found" })),
            )
                .into_response()
        }
    };

    let encoded_name = utf8_percent_encode(&file_name, NON_ALPHANUMERIC).to_string();
    let disp = format!(
        "attachment; filename=\"{}\"; filename*=UTF-8''{}",
        file_name.replace('"', ""),
        encoded_name
    );

    if let Some(range_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some(spec) = range_str.strip_prefix("bytes=") {
            let mut parts = spec.splitn(2, '-');
            let start = parts
                .next()
                .and_then(|s| if s.is_empty() { Some(0) } else { s.parse::<u64>().ok() })
                .unwrap_or(0);
            let end = parts
                .next()
                .and_then(|s| {
                    if s.is_empty() {
                        Some(total_size.saturating_sub(1))
                    } else {
                        s.parse::<u64>().ok()
                    }
                })
                .unwrap_or_else(|| total_size.saturating_sub(1))
                .min(total_size.saturating_sub(1));

            if start >= total_size || start > end {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", total_size))
                    .body(Body::empty())
                    .unwrap();
            }

            let len = end - start + 1;
            let mut file = match tokio::fs::File::open(&full_path).await {
                Ok(f) => f,
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            };
            if file.seek(SeekFrom::Start(start)).await.is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            let stream = ReaderStream::with_capacity(file.take(len), STREAM_BUF_SIZE);
            return Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(header::ACCEPT_RANGES, "bytes")
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {}-{}/{}", start, end, total_size),
                )
                .header(header::CONTENT_DISPOSITION, disp)
                .body(Body::from_stream(stream))
                .unwrap();
        }
    }

    let file = match tokio::fs::File::open(&full_path).await {
        Ok(f) => f,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let dl_state = state.clone();
    let dl_name = file_name.clone();
    let dl_start = Instant::now();
    let base_stream = ReaderStream::with_capacity(file, STREAM_BUF_SIZE);
    struct DlFinishGuard {
        state: Arc<AppState>,
        name: String,
        size: u64,
        started: Instant,
    }
    impl Drop for DlFinishGuard {
        fn drop(&mut self) {
            let elapsed = self.started.elapsed().as_secs_f64().max(0.001);
            let speed = (self.size as f64 / elapsed).round() as u64;
            self.state.broadcast(
                "download_done",
                json!({
                    "name": self.name,
                    "size": self.size,
                    "elapsedSec": elapsed,
                    "speed": speed,
                    "streams": 1,
                }),
            );
        }
    }
    let guard = DlFinishGuard {
        state: dl_state,
        name: dl_name,
        size: total_size,
        started: dl_start,
    };
    let tracked_stream = base_stream.map(move |chunk| {
        let _keep = &guard;
        chunk
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, total_size.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_DISPOSITION, disp)
        .body(Body::from_stream(tracked_stream))
        .unwrap()
}

async fn api_delete_file(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    AxumPath(raw_name): AxumPath<String>,
) -> Response {
    let decoded = percent_decode_str(&raw_name).decode_utf8_lossy().to_string();
    let full_path = match resolve_shared_file(&state.shared_dir, &decoded) {
        Some(p) if p.exists() => p,
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "File not found" })),
            )
                .into_response()
        }
    };
    let file_name = full_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();
    let scope = get_scope(&state, addr.ip(), &headers, None);
    {
        let meta = state.file_meta.lock().unwrap();
        if let Some(m) = meta.get(&file_name) {
            if !scope.is_host && m.owner_device_id != "pc" && m.owner_device_id != scope.device_id {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Not authorized to delete" })),
                )
                    .into_response();
            }
        }
    }

    let _ = fs::remove_file(&full_path);
    state.delete_file_meta(&file_name);
    state.bump_version(
        "files_updated",
        json!({ "action": "delete", "name": file_name }),
    );
    Json(json!({ "ok": true })).into_response()
}

#[derive(Deserialize)]
struct FileNameBody {
    name: String,
}

async fn api_open_file(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(body): Json<FileNameBody>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(full) = resolve_shared_file(&state.shared_dir, &body.name) {
        if full.exists() {
            let _ = open::that_detached(&full);
            return Json(json!({ "ok": true })).into_response();
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn api_reveal_file(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(body): Json<FileNameBody>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(full) = resolve_shared_file(&state.shared_dir, &body.name) {
        if full.exists() {
            #[cfg(windows)]
            {
                let _ = std::process::Command::new("explorer.exe")
                    .args(["/select,", &full.to_string_lossy()])
                    .spawn();
            }
            #[cfg(not(windows))]
            {
                let _ = open::that_detached(&state.shared_dir);
            }
            return Json(json!({ "ok": true })).into_response();
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn api_open_folder(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let _ = open::that_detached(&state.shared_dir);
    Json(json!({ "ok": true })).into_response()
}

async fn api_list_notes(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<DeviceIdQuery>,
) -> Json<Value> {
    let scope = get_scope(&state, addr.ip(), &headers, q.device_id.as_deref());
    Json(json!({
        "notes": state.list_notes_scoped(&scope),
        "version": state.sync_version.load(Ordering::SeqCst),
    }))
}

#[derive(Deserialize)]
struct NoteBody {
    text: String,
}

async fn api_add_note(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(body): Json<NoteBody>,
) -> Response {
    let text = body.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Note cannot be empty" })),
        )
            .into_response();
    }
    let scope = get_scope(&state, addr.ip(), &headers, None);
    let note = NoteItem {
        id: Uuid::new_v4().to_string()[..12].to_string(),
        text: text.chars().take(10_000).collect(),
        owner_device_id: if scope.is_host {
            "pc".into()
        } else {
            scope.device_id
        },
        device_label: scope.device_label,
        created_at: now_ms(),
    };
    {
        let mut notes = state.notes.lock().unwrap();
        notes.insert(0, note.clone());
        if notes.len() > 25 {
            notes.truncate(25);
        }
    }
    state.bump_version("notes_updated", json!({ "action": "add" }));
    Json(json!({ "ok": true, "note": note })).into_response()
}

async fn api_delete_note(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> Json<Value> {
    state.notes.lock().unwrap().retain(|n| n.id != id);
    state.bump_version("notes_updated", json!({ "action": "delete" }));
    Json(json!({ "ok": true }))
}

async fn api_devices(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(state.devices_snapshot_json())
}

async fn api_devices_scan(State(state): State<Arc<AppState>>) -> Json<Value> {
    run_udp_probe(state.clone()).await;
    Json(state.devices_snapshot_json())
}

async fn run_udp_probe(state: Arc<AppState>) {
    {
        let mut s = state.scan_state.lock().unwrap();
        if s.scanning {
            return;
        }
        s.scanning = true;
    }
    state.broadcast("devices_updated", state.devices_snapshot_json());

    let lan_ips = get_lan_ips();
    if let Some(local_ip) = lan_ips.first().copied() {
        let oct = local_ip.octets();
        let probe = json!({
            "type": "wifidrop-probe",
            "id": state.instance_id,
            "name": host_name(),
            "port": state.port,
        })
        .to_string();

        if let Ok(sock) = UdpSocket::bind("0.0.0.0:0").await {
            let _ = sock.set_broadcast(true);
            let _ = sock
                .send_to(probe.as_bytes(), ("255.255.255.255", DISCOVERY_PORT))
                .await;
            for last in 1..=254u8 {
                let target = Ipv4Addr::new(oct[0], oct[1], oct[2], last);
                if target == local_ip {
                    continue;
                }
                let _ = sock
                    .send_to(probe.as_bytes(), (target, DISCOVERY_PORT))
                    .await;
            }
            tokio::time::sleep(Duration::from_millis(450)).await;
        }
    }

    {
        let mut s = state.scan_state.lock().unwrap();
        s.scanning = false;
        s.scanned_at = now_ms();
    }
    state.broadcast("devices_updated", state.devices_snapshot_json());
}

// --- Native GitHub Self-Updater ---

fn parse_semver(tag: &str) -> (u64, u64, u64) {
    let clean = tag.trim().trim_start_matches('v');
    let mut parts = clean.split('.');
    let major = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let minor = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let patch = parts
        .next()
        .and_then(|s| s.split('-').next())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (major, minor, patch)
}

pub async fn check_github_update(state: Arc<AppState>) -> Value {
    let client = match reqwest::Client::builder()
        .user_agent("Wi-Fi-File-Drop-Updater")
        .timeout(Duration::from_secs(12))
        .build()
    {
        Ok(c) => c,
        Err(_) => return json!({ "status": "error", "version": APP_VERSION }),
    };

    let url = format!(
        "https://api.github.com/repos/{}/releases/latest",
        GITHUB_REPO
    );
    let rel: Value = match client.get(&url).send().await {
        Ok(r) if r.status().is_success() => match r.json().await {
            Ok(j) => j,
            Err(_) => return json!({ "status": "error", "version": APP_VERSION }),
        },
        _ => return json!({ "status": "error", "version": APP_VERSION }),
    };

    let tag = rel
        .get("tag_name")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let remote_ver = tag.trim_start_matches('v').to_string();
    if parse_semver(&remote_ver) <= parse_semver(APP_VERSION) {
        return json!({ "status": "up-to-date", "version": APP_VERSION });
    }

    // Prefer raw wifi-file-drop.exe for instant in-place swap (no NSIS uninstall!), fallback to setup .exe
    let assets = rel.get("assets").and_then(|v| v.as_array());
    let raw_bin_url = assets.and_then(|arr| {
        arr.iter().find_map(|a| {
            let name = a.get("name")?.as_str()?;
            if name.eq_ignore_ascii_case("wifi-file-drop.exe") {
                a.get("browser_download_url")?.as_str().map(|s| s.to_string())
            } else {
                None
            }
        })
    });
    let setup_url = assets.and_then(|arr| {
        arr.iter().find_map(|a| {
            let name = a.get("name")?.as_str()?;
            if name.ends_with(".exe") && !name.eq_ignore_ascii_case("wifi-file-drop.exe") {
                a.get("browser_download_url")?.as_str().map(|s| s.to_string())
            } else {
                None
            }
        })
    });
    let (exe_url, is_raw_bin) = match (raw_bin_url, setup_url) {
        (Some(u), _) => (u, true),
        (None, Some(u)) => (u, false),
        _ => return json!({ "status": "up-to-date", "version": APP_VERSION }),
    };

    // Already downloaded?
    if state.downloaded_update_version.lock().unwrap().as_deref() == Some(remote_ver.as_str()) {
        state.broadcast(
            "update_status",
            json!({ "status": "downloaded", "version": remote_ver }),
        );
        return json!({ "status": "available", "version": remote_ver });
    }

    // Download in background with real MB / speed progress
    let st = state.clone();
    let ver_clone = remote_ver.clone();
    tokio::spawn(async move {
        st.broadcast(
            "update_status",
            json!({
                "status": "downloading",
                "version": ver_clone,
                "percent": 0,
                "transferred": 0,
                "total": 0,
                "bytesPerSecond": 0
            }),
        );
        let dl_client = match reqwest::Client::builder()
            .user_agent("Wi-Fi-File-Drop-Updater")
            .build()
        {
            Ok(c) => c,
            Err(_) => return,
        };
        let resp = match dl_client.get(&exe_url).send().await {
            Ok(r) if r.status().is_success() => r,
            _ => return,
        };
        let total = resp.content_length().unwrap_or(0);
        let file_name = if is_raw_bin {
            format!("wifi-file-drop-{}.bin.exe", ver_clone)
        } else {
            format!("Wi-Fi-File-Drop-Setup-{}.exe", ver_clone)
        };
        let out_path = std::env::temp_dir().join(file_name);
        let mut out_file = match tokio::fs::File::create(&out_path).await {
            Ok(f) => f,
            Err(_) => return,
        };

        let started = Instant::now();
        let mut last_emit = Instant::now() - Duration::from_secs(1);
        let mut transferred: u64 = 0;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(b) => {
                    if out_file.write_all(&b).await.is_err() {
                        return;
                    }
                    transferred += b.len() as u64;
                    if last_emit.elapsed() >= Duration::from_millis(200) {
                        last_emit = Instant::now();
                        let pct = if total > 0 {
                            ((transferred as f64 / total as f64) * 100.0).min(99.0)
                        } else {
                            0.0
                        };
                        let bps = (transferred as f64 / started.elapsed().as_secs_f64().max(0.1))
                            .round() as u64;
                        st.broadcast(
                            "update_status",
                            json!({
                                "status": "downloading",
                                "version": ver_clone,
                                "percent": pct,
                                "transferred": transferred,
                                "total": total,
                                "bytesPerSecond": bps
                            }),
                        );
                    }
                }
                Err(_) => return,
            }
        }
        let _ = out_file.flush().await;
        drop(out_file);

        *st.downloaded_update_path.lock().unwrap() = Some(out_path);
        *st.downloaded_update_version.lock().unwrap() = Some(ver_clone.clone());
        st.broadcast(
            "update_status",
            json!({ "status": "downloaded", "version": ver_clone }),
        );
    });

    json!({ "status": "available", "version": remote_ver })
}

async fn api_update_check(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    Json(check_github_update(state).await).into_response()
}

async fn api_update_install(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let path = state.downloaded_update_path.lock().unwrap().clone();
    if let Some(exe) = path {
        if exe.exists() {
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                const CREATE_NO_WINDOW: u32 = 0x08000000;
                let raw_cur = std::env::current_exe()
                    .map(|p| p.to_string_lossy().to_string())
                    .unwrap_or_default();
                let current_exe = raw_cur
                    .strip_prefix(r"\\?\")
                    .unwrap_or(&raw_cur)
                    .to_string();
                let raw_dl = exe.to_string_lossy().to_string();
                let downloaded = raw_dl
                    .strip_prefix(r"\\?\")
                    .unwrap_or(&raw_dl)
                    .to_string();
                let ps_escape = |s: &str| s.replace('\'', "''");
                let cur_q = ps_escape(&current_exe);
                let dl_q = ps_escape(&downloaded);
                let is_raw_swap = downloaded.ends_with(".bin.exe");
                let ps1_path = std::env::temp_dir().join("wifidrop_update.ps1");
                let ps1_body = if is_raw_swap {
                    format!(
                        "Start-Sleep -Milliseconds 500\r\nfor ($i = 0; $i -lt 40; $i++) {{\r\n  try {{\r\n    Move-Item -LiteralPath '{}' -Destination '{}' -Force -ErrorAction Stop\r\n    break\r\n  }} catch {{\r\n    Start-Sleep -Milliseconds 250\r\n  }}\r\n}}\r\nStart-Process -FilePath '{}'\r\nRemove-Item -LiteralPath $MyInvocation.MyCommand.Path -Force -ErrorAction SilentlyContinue\r\n",
                        dl_q, cur_q, cur_q
                    )
                } else {
                    format!(
                        "Start-Sleep -Milliseconds 500\r\nStart-Process -FilePath '{}' -ArgumentList '/S' -Wait\r\nStart-Process -FilePath '{}'\r\nRemove-Item -LiteralPath $MyInvocation.MyCommand.Path -Force -ErrorAction SilentlyContinue\r\n",
                        dl_q, cur_q
                    )
                };
                let _ = fs::write(&ps1_path, ps1_body);
                let _ = std::process::Command::new("powershell.exe")
                    .args([
                        "-NoProfile",
                        "-ExecutionPolicy",
                        "Bypass",
                        "-WindowStyle",
                        "Hidden",
                        "-File",
                        &ps1_path.to_string_lossy(),
                    ])
                    .creation_flags(CREATE_NO_WINDOW)
                    .spawn();
            }
            #[cfg(not(windows))]
            {
                let _ = std::process::Command::new(&exe).spawn();
            }
            let st = state.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Some(cb) = st.on_shutdown.lock().unwrap().as_ref() {
                    cb();
                } else {
                    std::process::exit(0);
                }
            });
            return Json(json!({ "ok": true })).into_response();
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn api_shutdown(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Response {
    if !is_local_ip(addr.ip()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let st = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        if let Some(cb) = st.on_shutdown.lock().unwrap().as_ref() {
            cb();
        } else {
            std::process::exit(0);
        }
    });
    Json(json!({ "ok": true })).into_response()
}

fn spawn_udp_discovery(state: Arc<AppState>) {
    tokio::spawn(async move {
        let sock = match UdpSocket::bind(("0.0.0.0", DISCOVERY_PORT)).await {
            Ok(s) => Arc::new(s),
            Err(_) => return,
        };
        let _ = sock.set_broadcast(true);

        // Periodic hello broadcast
        let s_tx = sock.clone();
        let st_tx = state.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                let host_alias = st_tx.alias_for_ip(&st_tx.host_lan_ip());
                let hello = json!({
                    "type": "wifidrop-hello",
                    "id": st_tx.instance_id,
                    "name": host_alias,
                    "port": st_tx.port,
                })
                .to_string();
                let _ = s_tx
                    .send_to(hello.as_bytes(), ("255.255.255.255", DISCOVERY_PORT))
                    .await;
            }
        });

        let mut buf = [0u8; 2048];
        loop {
            let (n, peer_addr) = match sock.recv_from(&mut buf).await {
                Ok(v) => v,
                Err(_) => continue,
            };
            let ip_str = clean_ip(peer_addr.ip());
            if peer_addr.ip().is_loopback()
                || get_lan_ips().iter().any(|ip| ip.to_string() == ip_str)
            {
                continue;
            }
            let Ok(val) = serde_json::from_slice::<Value>(&buf[..n]) else {
                continue;
            };
            let remote_id = val.get("id").and_then(|v| v.as_str()).unwrap_or("");
            if remote_id.is_empty() || remote_id == state.instance_id {
                continue;
            }
            match val.get("type").and_then(|v| v.as_str()) {
                Some("wifidrop-probe") => {
                    let host_alias = state.alias_for_ip(&state.host_lan_ip());
                    let reply = json!({
                        "type": "wifidrop-hello",
                        "id": state.instance_id,
                        "name": host_alias,
                        "port": state.port,
                    })
                    .to_string();
                    let _ = sock
                        .send_to(reply.as_bytes(), (peer_addr.ip(), DISCOVERY_PORT))
                        .await;
                }
                Some("wifidrop-hello") => {
                    let port = val.get("port").and_then(|v| v.as_u64()).unwrap_or(8080) as u16;
                    let name = val
                        .get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("File Drop PC")
                        .to_string();
                    let is_new = {
                        let mut peers = state.peers.lock().unwrap();
                        let existed = peers.contains_key(remote_id);
                        peers.insert(
                            remote_id.to_string(),
                            DiscoveredPeer {
                                id: remote_id.to_string(),
                                name,
                                ip: ip_str,
                                port,
                                last_seen: now_ms(),
                            },
                        );
                        !existed
                    };
                    if is_new {
                        state.broadcast("devices_updated", state.devices_snapshot_json());
                    }
                }
                _ => {}
            }
        }
    });
}

fn bind_tuned_listener(port: u16) -> Result<TcpListener, std::io::Error> {
    let addr: SocketAddr = ([0, 0, 0, 0], port).into();
    let sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    let _ = sock.set_reuse_address(true);
    let _ = sock.set_nodelay(true);
    let _ = sock.set_recv_buffer_size(2 * 1024 * 1024);
    let _ = sock.set_send_buffer_size(2 * 1024 * 1024);
    sock.set_nonblocking(true)?;
    sock.bind(&addr.into())?;
    sock.listen(128)?;
    let std_listener: std::net::TcpListener = sock.into();
    TcpListener::from_std(std_listener)
}

pub async fn start_http_server(shared_dir: PathBuf) -> Result<(u16, Arc<AppState>), std::io::Error> {
    let listener = match bind_tuned_listener(8080) {
        Ok(l) => l,
        Err(_) => bind_tuned_listener(0)?,
    };
    let port = listener.local_addr()?.port();
    let state = AppState::new(shared_dir, port);

    spawn_udp_discovery(state.clone());

    // Watch shared_dir for files added/removed externally via Windows Explorer
    let st_watch = state.clone();
    tokio::spawn(async move {
        let snapshot_dir = |dir: &Path| -> u64 {
            let mut h: u64 = 0xcbf29ce484222325;
            if let Ok(rd) = fs::read_dir(dir) {
                let mut names: Vec<(String, u64)> = Vec::new();
                for e in rd.flatten() {
                    if let Ok(name) = e.file_name().into_string() {
                        if name.ends_with(".uploading") || name == ".wifidrop-meta.json" {
                            continue;
                        }
                        if let Ok(md) = e.metadata() {
                            if md.is_file() {
                                names.push((name, md.len()));
                            }
                        }
                    }
                }
                names.sort_by(|a, b| a.0.cmp(&b.0));
                for (n, sz) in names {
                    for b in n.as_bytes() {
                        h ^= *b as u64;
                        h = h.wrapping_mul(0x100000001b3);
                    }
                    h ^= sz;
                    h = h.wrapping_mul(0x100000001b3);
                }
            }
            h
        };
        let mut last_hash = snapshot_dir(&st_watch.shared_dir);
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let cur = snapshot_dir(&st_watch.shared_dir);
            if cur != last_hash {
                last_hash = cur;
                st_watch.bump_version("files_updated", json!({ "action": "external" }));
            }
        }
    });

    // Initial background probe + auto-update check
    let st_probe = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(800)).await;
        run_udp_probe(st_probe).await;
    });
    let st_upd = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(4)).await;
        let _ = check_github_update(st_upd).await;
    });

    let app = Router::new()
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/icon-180.png", get(serve_icon_180))
        .route("/apple-touch-icon.png", get(serve_icon_180))
        .route("/icon-512.png", get(serve_icon_512))
        .route("/manifest.json", get(serve_manifest))
        .route("/api/qr.svg", get(serve_qr))
        .route("/api/info", get(api_info))
        .route("/api/settings", post(api_settings))
        .route("/api/transfer/request", post(api_transfer_request))
        .route("/api/transfer/respond", post(api_transfer_respond))
        .route("/api/transfer/status/:id", get(api_transfer_status))
        .route("/api/sync", get(api_sync))
        .route("/api/events", get(api_events))
        .route("/api/files", get(api_list_files))
        .route("/api/files/open", post(api_open_file))
        .route("/api/files/reveal", post(api_reveal_file))
        .route("/api/files/:name", delete(api_delete_file))
        .route("/api/open-folder", post(api_open_folder))
        .route("/api/upload", post(api_upload_single))
        .route("/api/upload/init", post(api_upload_init))
        .route("/api/upload/chunk", post(api_upload_chunk))
        .route("/api/upload/complete", post(api_upload_complete))
        .route("/api/upload/abort", post(api_upload_abort))
        .route("/api/download/:name", get(api_download))
        .route("/api/notes", get(api_list_notes).post(api_add_note))
        .route("/api/notes/:id", delete(api_delete_note))
        .route("/api/devices", get(api_devices))
        .route("/api/devices/scan", post(api_devices_scan))
        .route("/api/devices/rename", post(api_rename_device))
        .route("/api/update/check", post(api_update_check))
        .route("/api/update/install", post(api_update_install))
        .route("/api/shutdown", post(api_shutdown))
        .layer(DefaultBodyLimit::disable())
        .with_state(state.clone());

    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    Ok((port, state))
}
