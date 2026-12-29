const http = require('http');
const dgram = require('dgram');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { URL } = require('url');
const qr = require('./qr');

const DISCOVERY_PORT = 53318;
const INSTANCE_ID = crypto.randomBytes(6).toString('hex');

const ROOT_DIR = __dirname;
const PUBLIC_DIR = path.join(ROOT_DIR, 'public');
const HTML_PATH = path.join(PUBLIC_DIR, 'index.html');

// 8 MB stream buffer for maximum local Wi-Fi throughput
const STREAM_HIGH_WATER_MARK = 8 * 1024 * 1024;

function loadConfig(overrides = {}) {
  const configPath = overrides.configPath || path.join(ROOT_DIR, 'config.json');
  let cfg = { port: 8080, sharedDir: 'shared' };
  if (fs.existsSync(configPath)) {
    try {
      const parsed = JSON.parse(fs.readFileSync(configPath, 'utf8'));
      cfg = { ...cfg, ...parsed };
    } catch (err) {
      console.error('Warning: Failed to parse config.json, using defaults:', err.message);
    }
  }
  if (process.env.PORT) cfg.port = parseInt(process.env.PORT, 10) || cfg.port;
  if (process.env.SHARED_DIR) cfg.sharedDir = process.env.SHARED_DIR;
  return { ...cfg, ...overrides };
}

const config = loadConfig();
const SHARED_DIR = path.isAbsolute(config.sharedDir)
  ? config.sharedDir
  : path.join(ROOT_DIR, config.sharedDir);

fs.mkdirSync(SHARED_DIR, { recursive: true });

// Persistent per-device file metadata + shared settings (stored as hidden dotfile in SHARED_DIR)
const META_PATH = path.join(SHARED_DIR, '.wifidrop-meta.json');
let fileMeta = {};
let sharedStreams = 6;
try {
  if (fs.existsSync(META_PATH)) {
    const parsed = JSON.parse(fs.readFileSync(META_PATH, 'utf8')) || {};
    if (parsed.__settings && typeof parsed.__settings.streams === 'number') {
      sharedStreams = Math.min(8, Math.max(1, parsed.__settings.streams));
    }
    fileMeta = parsed;
  }
} catch (_) {
  fileMeta = {};
}

function saveFileMeta() {
  try {
    fileMeta.__settings = { streams: sharedStreams };
    fs.writeFileSync(META_PATH, JSON.stringify(fileMeta, null, 2), 'utf8');
  } catch (_) {}
}

function recordFileMeta(name, ownerDeviceId, deviceLabel) {
  fileMeta[name] = {
    ownerDeviceId: ownerDeviceId || 'pc',
    deviceLabel: deviceLabel || 'Laptop',
    createdAt: Date.now(),
  };
  saveFileMeta();
}

function deleteFileMeta(name) {
  if (fileMeta[name]) {
    delete fileMeta[name];
    saveFileMeta();
  }
}

function isLocalReq(req) {
  const ip = req.socket.remoteAddress || '';
  return ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
}

function getRequesterScope(req, urlObj) {
  const isHost = isLocalReq(req);
  const deviceId = String(
    req.headers['x-device-id'] ||
      (urlObj && urlObj.searchParams.get('deviceId')) ||
      (isHost ? 'pc' : '')
  ).slice(0, 64);
  const deviceLabel = String(
    req.headers['x-device-label'] || (isHost ? 'Laptop' : parseClientLabel(req.headers['user-agent'] || ''))
  ).slice(0, 64);
  return { isHost, deviceId: deviceId || (isHost ? 'pc' : 'unknown'), deviceLabel };
}

// Cache static assets in memory (auto-reloads index.html if edited)
let cachedHtml = fs.readFileSync(HTML_PATH);
try {
  fs.watch(HTML_PATH, () => {
    try { cachedHtml = fs.readFileSync(HTML_PATH); } catch (_) {}
  });
} catch (_) {}
const cachedStatic = new Map();
function loadStaticFile(filePath, contentType) {
  if (fs.existsSync(filePath)) {
    cachedStatic.set(path.basename(filePath), {
      buf: fs.readFileSync(filePath),
      type: contentType,
    });
  }
}
loadStaticFile(path.join(PUBLIC_DIR, 'manifest.json'), 'application/manifest+json; charset=utf-8');
loadStaticFile(path.join(PUBLIC_DIR, 'icon-180.png'), 'image/png');
loadStaticFile(path.join(PUBLIC_DIR, 'icon-512.png'), 'image/png');

// Monotonic sync version so background polling only fetches when something actually changed
let syncVersion = 1;

// In-memory quick notes/clipboard items
let notes = [];
const MAX_NOTES = 25;

// Active chunked uploads: uploadId -> { fd, tempPath, finalPath, name, size, received, clientId, from, startedAt }
const activeChunkUploads = new Map();

// Active transfers for live progress bars on all connected devices
// transferId -> { id, name, size, received, clientId, from, startedAt }
const activeTransfers = new Map();
let lastTransferBroadcast = 0;

function getTransferList() {
  const now = Date.now();
  const list = [];
  for (const t of activeTransfers.values()) {
    const elapsedSec = Math.max(0.1, (now - t.startedAt) / 1000);
    list.push({
      id: t.id,
      name: t.name,
      size: t.size,
      received: t.received,
      clientId: t.clientId,
      from: t.from,
      speed: Math.round(t.received / elapsedSec),
    });
  }
  return list;
}

function broadcastTransfers(force = false) {
  const now = Date.now();
  if (!force && now - lastTransferBroadcast < 150) return;
  lastTransferBroadcast = now;
  broadcast('transfers_updated', { transfers: getTransferList() });
}

// Connected SSE clients: res -> { id, device: 'phone' | 'laptop', ip, label, connectedAt }
const sseClients = new Map();

// Other PCs running Wi-Fi File Drop discovered via UDP broadcast
// instanceId -> { id, name, ip, port, url, lastSeen }
const discoveredPeers = new Map();

// Scan status for File Drop peers
let scanState = { scanning: false, scannedAt: 0 };
let udpSocket = null;

function parseClientLabel(ua = '') {
  if (/iPhone/i.test(ua)) return 'iPhone';
  if (/iPad/i.test(ua)) return 'iPad';
  if (/Android/i.test(ua)) return 'Android Phone';
  if (/Electron/i.test(ua)) return `${os.hostname()} (Desktop App)`;
  if (/Windows/i.test(ua)) return 'Windows PC';
  if (/Macintosh|Mac OS X/i.test(ua)) return 'Mac';
  if (/Linux/i.test(ua)) return 'Linux PC';
  return 'Browser Device';
}

function cleanIp(ip = '') {
  return String(ip).replace(/^::ffff:/, '');
}

function getConnectedDevices() {
  const byKey = new Map();
  for (const info of sseClients.values()) {
    const key = `${info.ip}|${info.device}|${info.label}`;
    if (!byKey.has(key)) {
      byKey.set(key, {
        ip: info.ip,
        device: info.device,
        label: info.label,
        isLocal: info.ip === '127.0.0.1' || info.ip === '::1',
      });
    }
  }
  return Array.from(byKey.values());
}

function getDiscoveredPeers() {
  const now = Date.now();
  const list = [];
  for (const [id, peer] of discoveredPeers.entries()) {
    if (now - peer.lastSeen > 25000) {
      discoveredPeers.delete(id);
      continue;
    }
    list.push({
      id: peer.id,
      name: peer.name,
      ip: peer.ip,
      port: peer.port,
      url: `http://${peer.ip}:${peer.port}`,
      lastSeen: peer.lastSeen,
    });
  }
  return list;
}

function getDevicesSnapshot() {
  return {
    self: {
      name: os.hostname(),
      port: config.port,
      lanUrls: getLanAddresses().map((a) => `http://${a.address}:${config.port}`),
    },
    connected: getConnectedDevices(),
    peers: getDiscoveredPeers(),
    scan: scanState,
  };
}

function broadcastDevices() {
  broadcast('devices_updated', getDevicesSnapshot());
}

function startUdpDiscovery() {
  try {
    const sock = dgram.createSocket({ type: 'udp4', reuseAddr: true });
    sock.on('error', () => {});
    sock.on('message', (msg, rinfo) => {
      const ip = cleanIp(rinfo.address);
      const localIps = new Set(getLanAddresses().map((a) => a.address));
      if (localIps.has(ip) || ip === '127.0.0.1') return;

      let data = null;
      try { data = JSON.parse(msg.toString('utf8')); } catch (_) { return; }
      if (!data || data.id === INSTANCE_ID) return;

      if (data.type === 'wifidrop-probe') {
        const reply = Buffer.from(
          JSON.stringify({
            type: 'wifidrop-hello',
            id: INSTANCE_ID,
            name: os.hostname(),
            port: config.port,
          })
        );
        sock.send(reply, DISCOVERY_PORT, ip, () => {});
        return;
      }

      if (data.type === 'wifidrop-hello' && data.port) {
        const isNew = !discoveredPeers.has(data.id);
        discoveredPeers.set(data.id, {
          id: data.id,
          name: String(data.name || 'Wi-Fi File Drop PC'),
          ip,
          port: Number(data.port) || 8080,
          lastSeen: Date.now(),
        });
        if (isNew) broadcastDevices();
      }
    });

    sock.bind(DISCOVERY_PORT, () => {
      try { sock.setBroadcast(true); } catch (_) {}
      udpSocket = sock;
      sendDiscoveryHello();
      setInterval(sendDiscoveryHello, 5000).unref();
    });
  } catch (_) {}
}

function sendDiscoveryHello(targetIp = '255.255.255.255') {
  if (!udpSocket) return;
  const payload = Buffer.from(
    JSON.stringify({
      type: 'wifidrop-hello',
      id: INSTANCE_ID,
      name: os.hostname(),
      port: config.port,
    })
  );
  try { udpSocket.send(payload, DISCOVERY_PORT, targetIp, () => {}); } catch (_) {}
}

async function runLanScan() {
  if (scanState.scanning) return getDevicesSnapshot();
  const lanAddresses = getLanAddresses();
  if (lanAddresses.length === 0) {
    scanState = { scanning: false, scannedAt: Date.now() };
    broadcastDevices();
    return getDevicesSnapshot();
  }

  const localIp = lanAddresses[0].address;
  const prefix = localIp.split('.').slice(0, 3).join('.');
  scanState = { ...scanState, scanning: true };
  broadcastDevices();

  try {
    // Fast UDP probe across the subnet so any PC running Wi-Fi File Drop replies immediately
    const probe = Buffer.from(
      JSON.stringify({
        type: 'wifidrop-probe',
        id: INSTANCE_ID,
        name: os.hostname(),
        port: config.port,
      })
    );
    await new Promise((resolve) => {
      const sock = dgram.createSocket('udp4');
      sock.on('error', () => { try { sock.close(); } catch (_) {} resolve(); });
      sock.bind(() => {
        try { sock.setBroadcast(true); } catch (_) {}
        sock.send(probe, DISCOVERY_PORT, '255.255.255.255', () => {});
        for (let i = 1; i <= 254; i++) {
          const ip = `${prefix}.${i}`;
          if (ip === localIp) continue;
          sock.send(probe, DISCOVERY_PORT, ip, () => {});
        }
        setTimeout(() => {
          try { sock.close(); } catch (_) {}
          resolve();
        }, 450);
      });
    });
  } catch (_) {}

  scanState = { scanning: false, scannedAt: Date.now() };
  broadcastDevices();
  return getDevicesSnapshot();
}

function getConnectedCounts() {
  let phones = 0;
  let laptops = 0;
  for (const info of sseClients.values()) {
    if (info.device === 'phone') phones++;
    else laptops++;
  }
  return { phones, laptops };
}

function bumpVersion(event, data = {}) {
  syncVersion++;
  broadcast(event, { ...data, version: syncVersion });
}

function broadcast(event, data = {}) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const res of sseClients.keys()) {
    try {
      res.write(payload);
    } catch (_) {
      sseClients.delete(res);
    }
  }
}

function broadcastPresence() {
  broadcast('presence', getConnectedCounts());
}

function detectDevice(req) {
  const ip = req.socket.remoteAddress || '';
  const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
  if (isLocal) return 'laptop';
  const ua = req.headers['user-agent'] || '';
  if (/Android|iPhone|iPad|iPod|Mobile|Windows Phone/i.test(ua)) {
    return 'phone';
  }
  return 'laptop';
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function readJsonBody(req, maxBytes = 64 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('Payload too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try {
        const raw = Buffer.concat(chunks).toString('utf8');
        resolve(raw ? JSON.parse(raw) : {});
      } catch (_) {
        reject(new Error('Invalid JSON'));
      }
    });
    req.on('error', reject);
  });
}

function readRawBuffer(req, maxBytes = 32 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('Chunk too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function getLanAddresses() {
  const interfaces = os.networkInterfaces();
  const preferred = [];
  const fallback = [];
  for (const [name, list] of Object.entries(interfaces)) {
    if (!list) continue;
    const lower = name.toLowerCase();
    const isVirtual =
      lower.includes('virtual') ||
      lower.includes('vmware') ||
      lower.includes('vbox') ||
      lower.includes('wsl') ||
      lower.includes('docker') ||
      lower.includes('hyper-v') ||
      lower.includes('loopback');
    for (const iface of list) {
      if (iface.family === 'IPv4' && !iface.internal) {
        if (!isVirtual && (lower.includes('wi-fi') || lower.includes('wifi') || lower.includes('wlan') || lower.includes('ethernet'))) {
          preferred.push({ name, address: iface.address });
        } else if (!isVirtual) {
          fallback.push({ name, address: iface.address });
        }
      }
    }
  }
  const all = [...preferred, ...fallback];
  if (all.length === 0) {
    for (const [name, list] of Object.entries(interfaces)) {
      if (!list) continue;
      for (const iface of list) {
        if (iface.family === 'IPv4' && !iface.internal) {
          all.push({ name, address: iface.address });
        }
      }
    }
  }
  return all;
}

function sanitizeFilename(rawName) {
  let base = path.basename(String(rawName || 'file')).trim();
  base = base.replace(/[<>:"/\\|?*\x00-\x1F]/g, '_');
  if (!base || base === '.' || base === '..') {
    base = `file_${Date.now()}`;
  }
  return base;
}

function getUniqueFilePath(filename) {
  const safe = sanitizeFilename(filename);
  const ext = path.extname(safe);
  const stem = safe.slice(0, safe.length - ext.length) || 'file';
  let candidate = safe;
  let counter = 1;
  while (fs.existsSync(path.join(SHARED_DIR, candidate))) {
    candidate = `${stem} (${counter})${ext}`;
    counter++;
  }
  return { name: candidate, fullPath: path.join(SHARED_DIR, candidate) };
}

function resolveSharedFile(name) {
  const safe = path.basename(name);
  if (!safe || safe === '.' || safe === '..') return null;
  const full = path.resolve(SHARED_DIR, safe);
  const root = path.resolve(SHARED_DIR);
  if (!full.startsWith(root + path.sep)) return null;
  return full;
}

function listSharedFiles(scope = { isHost: true, deviceId: 'pc' }) {
  const entries = fs.readdirSync(SHARED_DIR, { withFileTypes: true });
  const files = [];
  for (const entry of entries) {
    if (!entry.isFile()) continue;
    if (entry.name.endsWith('.uploading') || entry.name === '.wifidrop-meta.json') continue;
    const full = path.join(SHARED_DIR, entry.name);
    try {
      const stat = fs.statSync(full);
      const meta = fileMeta[entry.name] || { ownerDeviceId: 'pc', deviceLabel: 'Laptop' };
      // Privacy isolation: phones only see files from the Laptop or from THIS phone
      if (!scope.isHost && meta.ownerDeviceId !== 'pc' && meta.ownerDeviceId !== scope.deviceId) {
        continue;
      }
      files.push({
        name: entry.name,
        size: stat.size,
        modifiedAt: stat.mtimeMs,
        ownerDeviceId: meta.ownerDeviceId,
        deviceLabel: meta.deviceLabel,
      });
    } catch (_) {}
  }
  files.sort((a, b) => b.modifiedAt - a.modifiedAt);
  return files;
}

function listScopedNotes(scope = { isHost: true, deviceId: 'pc' }) {
  if (scope.isHost) return notes;
  return notes.filter((n) => !n.ownerDeviceId || n.ownerDeviceId === 'pc' || n.ownerDeviceId === scope.deviceId);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = url.pathname;

  try {
    // Serve frontend instantly from memory (no-store prevents stale iOS Home Screen PWA cache)
    if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Content-Length': cachedHtml.length,
        'Cache-Control': 'no-store, no-cache, must-revalidate',
      });
      res.end(cachedHtml);
      return;
    }

    // Serve static PWA icons & manifest from memory
    if (req.method === 'GET' && (pathname === '/icon-180.png' || pathname === '/icon-512.png' || pathname === '/manifest.json' || pathname === '/apple-touch-icon.png')) {
      const key = pathname === '/apple-touch-icon.png' ? 'icon-180.png' : pathname.slice(1);
      let asset = cachedStatic.get(key);
      if (!asset) {
        const fp = path.join(PUBLIC_DIR, key);
        if (fs.existsSync(fp)) {
          asset = {
            buf: fs.readFileSync(fp),
            type: key.endsWith('.png') ? 'image/png' : 'application/manifest+json; charset=utf-8',
          };
          cachedStatic.set(key, asset);
        }
      }
      if (asset) {
        res.writeHead(200, {
          'Content-Type': asset.type,
          'Content-Length': asset.buf.length,
          'Cache-Control': 'public, max-age=86400',
        });
        res.end(asset.buf);
        return;
      }
    }

    // Crisp offline SVG QR code for the active LAN URL
    if (req.method === 'GET' && pathname === '/api/qr.svg') {
      const target = url.searchParams.get('url');
      const lanAddresses = getLanAddresses();
      const qrUrl =
        target ||
        (lanAddresses.length > 0
          ? `http://${lanAddresses[0].address}:${config.port}`
          : `http://localhost:${config.port}`);
      const svg = qr.toSvg(qrUrl, 3);
      res.writeHead(200, {
        'Content-Type': 'image/svg+xml; charset=utf-8',
        'Content-Length': Buffer.byteLength(svg),
        'Cache-Control': 'no-store',
      });
      res.end(svg);
      return;
    }

    // Connection & device info
    if (req.method === 'GET' && pathname === '/api/info') {
      const lanUrls = getLanAddresses().map((a) => `http://${a.address}:${config.port}`);
      let appVersion = '1.0.1';
      try { appVersion = require('./package.json').version || appVersion; } catch (_) {}
      sendJson(res, 200, {
        device: detectDevice(req),
        appVersion,
        streams: sharedStreams,
        lanUrls,
        port: config.port,
        sharedDir: SHARED_DIR,
        version: syncVersion,
        presence: getConnectedCounts(),
        devices: getDevicesSnapshot(),
      });
      return;
    }

    // Sync shared settings (uniform stream count across laptop & phone)
    if (req.method === 'POST' && pathname === '/api/settings') {
      const body = await readJsonBody(req);
      const val = parseInt(body.streams, 10);
      if (!Number.isNaN(val) && val >= 1 && val <= 8) {
        sharedStreams = val;
        saveFileMeta();
        broadcast('settings_updated', { streams: sharedStreams });
      }
      sendJson(res, 200, { ok: true, streams: sharedStreams });
      return;
    }

    // List discovered & connected Wi-Fi devices
    if (req.method === 'GET' && pathname === '/api/devices') {
      sendJson(res, 200, getDevicesSnapshot());
      return;
    }

    // Trigger an active Wi-Fi LAN scan (1 second)
    if (req.method === 'POST' && pathname === '/api/devices/scan') {
      const snapshot = await runLanScan();
      sendJson(res, 200, snapshot);
      return;
    }

    // Ultra-lightweight background sync check (only returns lists when version changed)
    if (req.method === 'GET' && pathname === '/api/sync') {
      const scope = getRequesterScope(req, url);
      const clientVersion = parseInt(url.searchParams.get('v') || '0', 10);
      if (clientVersion === syncVersion) {
        sendJson(res, 200, {
          changed: false,
          version: syncVersion,
          streams: sharedStreams,
          presence: getConnectedCounts(),
          transfers: getTransferList(),
        });
        return;
      }
      sendJson(res, 200, {
        changed: true,
        version: syncVersion,
        streams: sharedStreams,
        files: listSharedFiles(scope),
        notes: listScopedNotes(scope),
        presence: getConnectedCounts(),
        transfers: getTransferList(),
      });
      return;
    }

    // Server-Sent Events for instant live updates + device presence
    if (req.method === 'GET' && pathname === '/api/events') {
      const deviceParam = url.searchParams.get('device');
      const device = deviceParam === 'phone' || deviceParam === 'laptop'
        ? deviceParam
        : detectDevice(req);

      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Accel-Buffering': 'no',
      });
      sseClients.set(res, {
        id: crypto.randomBytes(4).toString('hex'),
        device,
        ip: cleanIp(req.socket.remoteAddress || ''),
        label: parseClientLabel(req.headers['user-agent'] || ''),
        connectedAt: Date.now(),
      });
      res.write(`event: connected\ndata: ${JSON.stringify({ version: syncVersion, presence: getConnectedCounts() })}\n\n`);
      broadcastPresence();
      broadcastDevices();

      const keepAlive = setInterval(() => {
        try {
          res.write(': ping\n\n');
        } catch (_) {
          clearInterval(keepAlive);
          sseClients.delete(res);
          broadcastPresence();
          broadcastDevices();
        }
      }, 15000);

      req.on('close', () => {
        clearInterval(keepAlive);
        sseClients.delete(res);
        broadcastPresence();
        broadcastDevices();
      });
      return;
    }

    // List files
    if (req.method === 'GET' && pathname === '/api/files') {
      const scope = getRequesterScope(req, url);
      sendJson(res, 200, { files: listSharedFiles(scope), version: syncVersion });
      return;
    }

    // Fast single-stream upload (best for files < 4 MB)
    if (req.method === 'POST' && pathname === '/api/upload') {
      const encodedName = req.headers['x-file-name'];
      if (!encodedName) {
        sendJson(res, 400, { error: 'Missing X-File-Name header.' });
        return;
      }
      let rawName;
      try {
        rawName = decodeURIComponent(String(encodedName));
      } catch (_) {
        rawName = String(encodedName);
      }

      const scope = getRequesterScope(req, url);
      const { name, fullPath } = getUniqueFilePath(rawName);
      const transferId = crypto.randomBytes(6).toString('hex');
      const totalSize = parseInt(req.headers['content-length'] || '0', 10) || 0;
      const clientId = String(req.headers['x-client-id'] || '');
      const from = String(req.headers['x-device'] || detectDevice(req));
      const transfer = {
        id: transferId,
        name,
        size: totalSize,
        received: 0,
        clientId,
        from,
        startedAt: Date.now(),
      };
      activeTransfers.set(transferId, transfer);
      broadcastTransfers(true);

      const tempPath = `${fullPath}.${crypto.randomBytes(4).toString('hex')}.uploading`;
      const writeStream = fs.createWriteStream(tempPath, {
        highWaterMark: STREAM_HIGH_WATER_MARK,
      });
      let aborted = false;

      req.on('data', (chunk) => {
        transfer.received += chunk.length;
        broadcastTransfers(false);
      });

      const cleanupTemp = () => {
        activeTransfers.delete(transferId);
        broadcastTransfers(true);
        try {
          if (fs.existsSync(tempPath)) fs.unlinkSync(tempPath);
        } catch (_) {}
      };

      req.on('aborted', () => {
        aborted = true;
        writeStream.destroy();
        cleanupTemp();
      });

      writeStream.on('error', (err) => {
        aborted = true;
        cleanupTemp();
        if (!res.headersSent) {
          sendJson(res, 500, { error: 'Failed to save file: ' + err.message });
        }
      });

      writeStream.on('finish', () => {
        if (aborted) {
          cleanupTemp();
          return;
        }
        try {
          activeTransfers.delete(transferId);
          broadcastTransfers(true);
          fs.renameSync(tempPath, fullPath);
          recordFileMeta(name, scope.isHost ? 'pc' : scope.deviceId, scope.deviceLabel);
          const stat = fs.statSync(fullPath);
          bumpVersion('files_updated', { action: 'upload', name });
          sendJson(res, 200, {
            ok: true,
            file: { name, size: stat.size, modifiedAt: stat.mtimeMs },
          });
        } catch (err) {
          cleanupTemp();
          if (!res.headersSent) {
            sendJson(res, 500, { error: 'Failed to finalize upload: ' + err.message });
          }
        }
      });

      req.pipe(writeStream);
      return;
    }

    // Parallel chunked upload: 1) Init
    if (req.method === 'POST' && pathname === '/api/upload/init') {
      const body = await readJsonBody(req);
      const scope = getRequesterScope(req, url);
      const { name, fullPath } = getUniqueFilePath(body.name || 'file');
      const uploadId = crypto.randomBytes(8).toString('hex');
      const tempPath = `${fullPath}.${uploadId}.uploading`;
      const fd = fs.openSync(tempPath, 'w+');
      const totalSize = Number(body.size) || 0;
      if (totalSize > 0) {
        try { fs.ftruncateSync(fd, totalSize); } catch (_) {}
      }
      const clientId = String(req.headers['x-client-id'] || body.clientId || '');
      const from = String(req.headers['x-device'] || body.device || detectDevice(req));
      const startedAt = Date.now();

      const session = {
        fd,
        tempPath,
        finalPath: fullPath,
        name,
        size: totalSize,
        received: 0,
        clientId,
        from,
        ownerDeviceId: scope.isHost ? 'pc' : scope.deviceId,
        deviceLabel: scope.deviceLabel,
        startedAt,
      };
      activeChunkUploads.set(uploadId, session);
      activeTransfers.set(uploadId, {
        id: uploadId,
        name,
        size: totalSize,
        received: 0,
        clientId,
        from,
        startedAt,
      });
      broadcastTransfers(true);
      sendJson(res, 200, { ok: true, uploadId, name });
      return;
    }

    // Parallel chunked upload: 2) Zero-copy stream chunk packets straight to fd at exact byte offset
    if (req.method === 'POST' && pathname === '/api/upload/chunk') {
      const uploadId = String(req.headers['x-upload-id'] || '');
      const startOffset = parseInt(String(req.headers['x-chunk-offset'] || '0'), 10);
      const session = activeChunkUploads.get(uploadId);
      if (!session || Number.isNaN(startOffset) || startOffset < 0) {
        sendJson(res, 400, { error: 'Invalid upload session or offset.' });
        return;
      }
      const transfer = activeTransfers.get(uploadId);
      await new Promise((resolve, reject) => {
        let curOff = startOffset;
        let inflight = 0;
        let ended = false;
        let failed = false;
        let totalBytes = 0;

        const maybeDone = () => {
          if (!failed && ended && inflight === 0) resolve(totalBytes);
        };

        req.on('data', (packet) => {
          if (failed) return;
          const writeOff = curOff;
          curOff += packet.length;
          totalBytes += packet.length;
          inflight++;
          if (transfer) {
            transfer.received += packet.length;
            broadcastTransfers(false);
          }
          fs.write(session.fd, packet, 0, packet.length, writeOff, (err) => {
            inflight--;
            if (err && !failed) {
              failed = true;
              reject(err);
              return;
            }
            maybeDone();
          });
        });

        req.on('end', () => {
          ended = true;
          maybeDone();
        });

        req.on('error', (err) => {
          if (!failed) {
            failed = true;
            reject(err);
          }
        });
      });
      sendJson(res, 200, { ok: true });
      return;
    }

    // Parallel chunked upload: 3) Complete
    if (req.method === 'POST' && pathname === '/api/upload/complete') {
      const body = await readJsonBody(req);
      const uploadId = String(body.uploadId || '');
      const session = activeChunkUploads.get(uploadId);
      if (!session) {
        sendJson(res, 404, { error: 'Upload session not found.' });
        return;
      }
      activeChunkUploads.delete(uploadId);
      activeTransfers.delete(uploadId);
      broadcastTransfers(true);
      fs.closeSync(session.fd);
      fs.renameSync(session.tempPath, session.finalPath);
      recordFileMeta(session.name, session.ownerDeviceId, session.deviceLabel);
      const stat = fs.statSync(session.finalPath);
      bumpVersion('files_updated', { action: 'upload', name: session.name });
      sendJson(res, 200, {
        ok: true,
        file: { name: session.name, size: stat.size, modifiedAt: stat.mtimeMs },
      });
      return;
    }

    // Parallel chunked upload: Abort / Cleanup
    if (req.method === 'POST' && pathname === '/api/upload/abort') {
      const body = await readJsonBody(req);
      const uploadId = String(body.uploadId || '');
      const session = activeChunkUploads.get(uploadId);
      activeTransfers.delete(uploadId);
      broadcastTransfers(true);
      if (session) {
        activeChunkUploads.delete(uploadId);
        try { fs.closeSync(session.fd); } catch (_) {}
        try { if (fs.existsSync(session.tempPath)) fs.unlinkSync(session.tempPath); } catch (_) {}
      }
      sendJson(res, 200, { ok: true });
      return;
    }

    // High-speed streaming download (8 MB read buffer + Range support)
    if (req.method === 'GET' && pathname.startsWith('/api/download/')) {
      const rawName = decodeURIComponent(pathname.slice('/api/download/'.length));
      const fullPath = resolveSharedFile(rawName);
      if (!fullPath || !fs.existsSync(fullPath)) {
        sendJson(res, 404, { error: 'File not found.' });
        return;
      }

      const stat = fs.statSync(fullPath);
      const fileName = path.basename(fullPath);
      const scope = getRequesterScope(req, url);
      const meta = fileMeta[fileName];
      if (!scope.isHost && meta && meta.ownerDeviceId !== 'pc' && meta.ownerDeviceId !== scope.deviceId) {
        sendJson(res, 403, { error: 'Not authorized for this file.' });
        return;
      }
      const encodedFileName = encodeURIComponent(fileName);
      const range = req.headers.range;

      if (range) {
        const match = /bytes=(\d*)-(\d*)/.exec(range);
        if (match) {
          const start = match[1] ? parseInt(match[1], 10) : 0;
          const end = match[2] ? parseInt(match[2], 10) : stat.size - 1;
          if (start >= stat.size || end >= stat.size || start > end) {
            res.writeHead(416, { 'Content-Range': `bytes */${stat.size}` });
            res.end();
            return;
          }
          res.writeHead(206, {
            'Content-Range': `bytes ${start}-${end}/${stat.size}`,
            'Accept-Ranges': 'bytes',
            'Content-Length': end - start + 1,
            'Content-Type': 'application/octet-stream',
            'Content-Disposition': `attachment; filename="${fileName.replace(/"/g, '')}"; filename*=UTF-8''${encodedFileName}`,
          });
          fs.createReadStream(fullPath, {
            start,
            end,
            highWaterMark: STREAM_HIGH_WATER_MARK,
          }).pipe(res);
          return;
        }
      }

      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Length': stat.size,
        'Accept-Ranges': 'bytes',
        'Content-Disposition': `attachment; filename="${fileName.replace(/"/g, '')}"; filename*=UTF-8''${encodedFileName}`,
      });
      const dlStart = Date.now();
      let sentBytes = 0;
      const rs = fs.createReadStream(fullPath, {
        highWaterMark: STREAM_HIGH_WATER_MARK,
      });
      rs.on('data', (chunk) => { sentBytes += chunk.length; });
      res.on('finish', () => {
        const elapsedSec = Math.max(0.001, (Date.now() - dlStart) / 1000);
        broadcast('download_done', {
          name: fileName,
          size: sentBytes || stat.size,
          elapsedSec,
          speed: Math.round((sentBytes || stat.size) / elapsedSec),
          streams: 1,
        });
      });
      rs.pipe(res);
      return;
    }

    // Delete file
    if (req.method === 'DELETE' && pathname.startsWith('/api/files/')) {
      const rawName = decodeURIComponent(pathname.slice('/api/files/'.length));
      const fullPath = resolveSharedFile(rawName);
      if (!fullPath || !fs.existsSync(fullPath)) {
        sendJson(res, 404, { error: 'File not found.' });
        return;
      }
      const fileName = path.basename(fullPath);
      const scope = getRequesterScope(req, url);
      const meta = fileMeta[fileName];
      if (!scope.isHost && meta && meta.ownerDeviceId !== 'pc' && meta.ownerDeviceId !== scope.deviceId) {
        sendJson(res, 403, { error: 'Not authorized to delete this file.' });
        return;
      }
      fs.unlinkSync(fullPath);
      deleteFileMeta(fileName);
      bumpVersion('files_updated', { action: 'delete', name: fileName });
      sendJson(res, 200, { ok: true });
      return;
    }

    // Quick text / clipboard notes
    if (req.method === 'GET' && pathname === '/api/notes') {
      const scope = getRequesterScope(req, url);
      sendJson(res, 200, { notes: listScopedNotes(scope), version: syncVersion });
      return;
    }

    if (req.method === 'POST' && pathname === '/api/notes') {
      const scope = getRequesterScope(req, url);
      const body = await readJsonBody(req);
      const text = String(body.text || '').trim();
      if (!text) {
        sendJson(res, 400, { error: 'Note text cannot be empty.' });
        return;
      }
      const note = {
        id: crypto.randomBytes(6).toString('hex'),
        text: text.slice(0, 10000),
        ownerDeviceId: scope.isHost ? 'pc' : scope.deviceId,
        deviceLabel: scope.deviceLabel,
        createdAt: Date.now(),
      };
      notes.unshift(note);
      if (notes.length > MAX_NOTES) notes = notes.slice(0, MAX_NOTES);
      bumpVersion('notes_updated', { action: 'add' });
      sendJson(res, 200, { ok: true, note });
      return;
    }

    if (req.method === 'DELETE' && pathname.startsWith('/api/notes/')) {
      const id = pathname.slice('/api/notes/'.length);
      notes = notes.filter((n) => n.id !== id);
      bumpVersion('notes_updated', { action: 'delete' });
      sendJson(res, 200, { ok: true });
      return;
    }

    // Open a file or reveal it in Explorer (localhost / laptop only)
    if (req.method === 'POST' && (pathname === '/api/files/open' || pathname === '/api/files/reveal')) {
      const ip = req.socket.remoteAddress || '';
      const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
      if (!isLocal) {
        sendJson(res, 403, { error: 'Local only.' });
        return;
      }
      const body = await readJsonBody(req);
      const fullPath = resolveSharedFile(body.name || '');
      if (!fullPath || !fs.existsSync(fullPath)) {
        sendJson(res, 404, { error: 'File not found.' });
        return;
      }
      if (pathname === '/api/files/reveal') {
        if (typeof server.onRevealFile === 'function') {
          server.onRevealFile(fullPath);
        } else {
          const { spawn } = require('child_process');
          spawn('explorer.exe', ['/select,', fullPath], { detached: true, stdio: 'ignore' }).unref();
        }
      } else {
        if (typeof server.onOpenFile === 'function') {
          server.onOpenFile(fullPath);
        } else {
          const { spawn } = require('child_process');
          spawn('cmd.exe', ['/c', 'start', '""', fullPath], { detached: true, stdio: 'ignore' }).unref();
        }
      }
      sendJson(res, 200, { ok: true });
      return;
    }

    // Trigger Electron manual update check (localhost only)
    if (req.method === 'POST' && pathname === '/api/update/check') {
      const ip = req.socket.remoteAddress || '';
      const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
      if (!isLocal) {
        sendJson(res, 403, { error: 'Local only.' });
        return;
      }
      if (typeof server.onCheckUpdate === 'function') {
        const result = await server.onCheckUpdate();
        sendJson(res, 200, result);
      } else {
        sendJson(res, 200, { status: 'dev' });
      }
      return;
    }

    // Trigger Electron auto-updater install & restart (localhost only)
    if (req.method === 'POST' && pathname === '/api/update/install') {
      const ip = req.socket.remoteAddress || '';
      const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
      if (!isLocal) {
        sendJson(res, 403, { error: 'Local only.' });
        return;
      }
      sendJson(res, 200, { ok: true });
      if (typeof server.onInstallUpdate === 'function') {
        setTimeout(() => server.onInstallUpdate(), 150);
      }
      return;
    }

    // Open shared folder in OS file explorer (localhost / desktop app only)
    if (req.method === 'POST' && pathname === '/api/open-folder') {
      const ip = req.socket.remoteAddress || '';
      const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
      if (!isLocal) {
        sendJson(res, 403, { error: 'Local only.' });
        return;
      }
      if (typeof server.onOpenFolder === 'function') {
        server.onOpenFolder(SHARED_DIR);
      } else {
        const { spawn } = require('child_process');
        spawn('explorer.exe', [SHARED_DIR], { detached: true, stdio: 'ignore' }).unref();
      }
      sendJson(res, 200, { ok: true, sharedDir: SHARED_DIR });
      return;
    }

    // Shutdown server (only allowed from localhost / laptop)
    if (req.method === 'POST' && pathname === '/api/shutdown') {
      const ip = req.socket.remoteAddress || '';
      const isLocal = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
      if (!isLocal) {
        sendJson(res, 403, { error: 'Only the host laptop can stop the server.' });
        return;
      }
      sendJson(res, 200, { ok: true });
      setTimeout(() => {
        if (typeof server.onShutdown === 'function') server.onShutdown();
        else process.exit(0);
      }, 150);
      return;
    }

    sendJson(res, 404, { error: 'Not found.' });
  } catch (err) {
    if (!res.headersSent) {
      sendJson(res, 500, { error: err.message || 'Internal server error' });
    }
  }
});

// Tune TCP & HTTP timeouts for multi-GB high-speed Wi-Fi transfers
server.requestTimeout = 0;
server.headersTimeout = 0;
server.keepAliveTimeout = 120000;
server.on('connection', (socket) => {
  socket.setNoDelay(true);
});

// Watch shared folder for external file drops directly into Explorer on PC
let watchTimer = null;
try {
  fs.watch(SHARED_DIR, () => {
    clearTimeout(watchTimer);
    watchTimer = setTimeout(() => {
      bumpVersion('files_updated', { action: 'external' });
    }, 250);
  });
} catch (_) {}

function startServer(port = config.port) {
  return new Promise((resolve, reject) => {
    const onErr = (err) => reject(err);
    server.once('error', onErr);
    server.listen(port, '0.0.0.0', () => {
      server.removeListener('error', onErr);
      const actualPort = server.address().port;
      config.port = actualPort;
      const lanAddresses = getLanAddresses();
      const primaryPhoneUrl =
        lanAddresses.length > 0 ? `http://${lanAddresses[0].address}:${actualPort}` : null;

      console.log('\n==================================================');
      console.log('  Wi-Fi File Drop is running!');
      console.log('==================================================');
      console.log(`  Laptop Browser: http://localhost:${actualPort}`);
      if (lanAddresses.length > 0) {
        lanAddresses.forEach((iface, i) => {
          const label = i === 0 ? 'Phone Browser ' : 'Alt LAN URL   ';
          console.log(`  ${label}: http://${iface.address}:${actualPort}  (${iface.name})`);
        });
      } else {
        console.log('  Phone Browser : (No active Wi-Fi/LAN IPv4 found)');
      }
      console.log(`  Shared Folder : ${SHARED_DIR}`);
      console.log('==================================================');
      if (primaryPhoneUrl && require.main === module) {
        console.log('  Scan with your phone camera:\n');
        console.log(qr.toTerminal(primaryPhoneUrl));
        console.log('');
      }
      console.log('  Press Ctrl+C to stop.\n');

      // Start UDP peer discovery & initial background Wi-Fi scan
      startUdpDiscovery();
      setTimeout(() => { runLanScan().catch(() => {}); }, 800);

      resolve({ server, port: actualPort, sharedDir: SHARED_DIR, lanAddresses });
    });
  });
}

if (require.main === module) {
  startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
  });
}

module.exports = { startServer, server, SHARED_DIR, getLanAddresses, broadcast };
