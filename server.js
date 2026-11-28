const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

// Load config from server-config.json next to server.js
// Falls back to defaults if file is missing
function loadConfig() {
  try {
    return JSON.parse(fs.readFileSync(path.join(__dirname, 'server-config.json'), 'utf8'));
  } catch {
    return {};
  }
}
const cfg = loadConfig();

const PORT          = cfg.PORT          || 3001;
const RELAY_SECRET  = cfg.RELAY_SECRET  || 'changeme';
const VALIDATE_URL  = cfg.VALIDATE_URL  || 'https://ln9uzv43q5.execute-api.us-east-1.amazonaws.com/prod/validate';
const DEEPGRAM_KEY  = cfg.DEEPGRAM_API_KEY || '';

// ── HTTP server ───────────────────────────────────────────────────────────────

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/' || url === '/view') {
    const file = path.join(__dirname, 'mobile.html');
    fs.readFile(file, (err, data) => {
      if (err) { res.writeHead(404); res.end('Not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
  } else {
    res.writeHead(404); res.end();
  }
});

// ── License validation (on connect only) ──────────────────────────────────────

function validateCode(code) {
  return new Promise((resolve) => {
    const body = JSON.stringify({ code });
    const urlObj = new URL(VALIDATE_URL);
    const options = {
      hostname: urlObj.hostname, path: urlObj.pathname, method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) },
    };
    const req = https.request(options, (res) => {
      let raw = '';
      res.on('data', c => (raw += c));
      res.on('end', () => resolve(res.statusCode === 200));
    });
    req.on('error', () => resolve(true));
    req.write(body); req.end();
  });
}

// ── Deepgram streaming ────────────────────────────────────────────────────────
// Opens one Deepgram WebSocket per audio stream.
// streamLabel: 'mic' | 'system'
// onCaption: ({ source, text, isFinal }) => void

function openDeepgramSocket(streamLabel, onCaption, opts = {}) {
  if (!DEEPGRAM_KEY) {
    console.warn('[deepgram] No API key set — captions disabled');
    return null;
  }

  const base = {
    model: 'nova-3',
    language: 'en',
    punctuate: 'true',
    interim_results: 'true',
    utterance_end_ms: '2000',
    vad_events: 'true',
  };

  // Raw linear16 from Rust WASAPI loopback needs explicit encoding + sample_rate
  // webm/opus from MediaRecorder is auto-detected (no encoding param)
  if (opts.encoding) {
    base.encoding = opts.encoding;
    base.sample_rate = String(opts.sample_rate || 44100);
    base.channels = '1';
  }

  const params = new URLSearchParams(base);

  const dgUrl = `wss://api.deepgram.com/v1/listen?${params}`;
  const dg = new WebSocket(dgUrl, { headers: { Authorization: `Token ${DEEPGRAM_KEY}` } });

  dg.on('open', () => console.log(`[deepgram:${streamLabel}] connected`));

  dg.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // Deepgram transcript event
    if (msg.type === 'Results') {
      const alt = msg?.channel?.alternatives?.[0];
      if (!alt || !alt.transcript) return;
      const source = streamLabel === 'mic' ? 'client' : 'meeting';
      onCaption({ source, text: alt.transcript, isFinal: msg.is_final });
    }
  });

  dg.on('error', e => console.error(`[deepgram:${streamLabel}] error:`, e.message));
  dg.on('close', (code, reason) => console.log(`[deepgram:${streamLabel}] closed ${code} ${reason}`));

  return dg;
}

// ── State ─────────────────────────────────────────────────────────────────────

const wss = new WebSocketServer({ server });

const viewers = new Set();
let publisher = null;
let admin = null;

// Audio publisher state — one per session, two streams each
// sessions: Map<sessionId, { mic: ws|null, system: ws|null, dgMic: ws|null, dgSystem: ws|null }>
const audioSessions = new Map();

let lastSnapshot = null;
let lastAudioStatus = null;

function broadcastViewers(msg) {
  const raw = JSON.stringify(msg);
  for (const ws of viewers) {
    if (ws.readyState === ws.OPEN) ws.send(raw);
  }
}

function sendAdmin(msg) {
  if (admin && admin.readyState === WebSocket.OPEN) admin.send(JSON.stringify(msg));
}

function broadcastAdminViewerCount() {
  sendAdmin({ type: 'viewer-count', count: viewers.size });
}

// ── WebSocket handler ─────────────────────────────────────────────────────────

wss.on('connection', async (ws, req) => {
  const url    = new URL(req.url, 'http://localhost');
  const role   = url.searchParams.get('role');
  const secret = url.searchParams.get('secret');
  const rawToken = (url.searchParams.get('token') || '').trim();

  // Extract license code from plain token or JWT payload
  let code = rawToken.toUpperCase();
  if (rawToken.split('.').length === 3) {
    try {
      const payload = JSON.parse(Buffer.from(rawToken.split('.')[1], 'base64').toString('utf8'));
      if (payload.code) code = payload.code.trim().toUpperCase();
    } catch { /* malformed JWT */ }
  }

  // ── Publisher (Chrome extension) ───────────────────────────────────────────
  if (role === 'publisher') {
    if (secret !== RELAY_SECRET) { ws.close(4001, 'Unauthorized'); return; }
    if (publisher && publisher.readyState === WebSocket.OPEN) publisher.close(4000, 'Replaced');
    publisher = ws;
    console.log('[relay] Publisher connected');
    ws.on('message', (raw) => {
      let msg; try { msg = JSON.parse(raw); } catch { return; }
      sendAdmin(msg);
      if (msg.type === 'stream-start' || msg.type === 'stream-end') broadcastViewers(msg);
    });
    ws.on('close', () => { if (publisher === ws) publisher = null; console.log('[relay] Publisher disconnected'); });
    return;
  }

  // ── Audio publisher (Tauri viewer-app, two streams) ────────────────────────
  if (role === 'audio-publisher') {
    if (secret !== RELAY_SECRET && code.length < 4) {
      // Allow by token (viewer token from Tauri app) OR relay secret
      const valid = await validateCode(code);
      if (!valid && secret !== RELAY_SECRET) { ws.close(4001, 'Unauthorized'); return; }
    }

    const sessionId   = url.searchParams.get('session') || rawToken.slice(0, 12) || 'default';
    const streamLabel = url.searchParams.get('stream') || 'mic'; // 'mic' or 'system'
    const encoding    = url.searchParams.get('encoding') || null;  // 'linear16' for Rust stream
    const sampleRate  = parseInt(url.searchParams.get('sample_rate') || '0', 10) || null;

    // Get or create session
    if (!audioSessions.has(sessionId)) {
      audioSessions.set(sessionId, { mic: null, system: null, dgMic: null, dgSystem: null });
    }
    const session = audioSessions.get(sessionId);

    // Open Deepgram connection for this stream
    const dgOpts = encoding ? { encoding, sample_rate: sampleRate } : {};
    const dgConn = openDeepgramSocket(streamLabel, ({ source, text, isFinal }) => {
      const captionMsg = { type: 'audio-transcript', source, text, isFinal, ts: Date.now() };
      sendAdmin(captionMsg);
    }, dgOpts);

    // Store ws and dg connection in session
    if (streamLabel === 'mic') {
      if (session.mic?.readyState === WebSocket.OPEN) session.mic.close(4000, 'Replaced');
      session.mic = ws;
      if (session.dgMic?.readyState === WebSocket.OPEN) session.dgMic.close();
      session.dgMic = dgConn;
    } else {
      if (session.system?.readyState === WebSocket.OPEN) session.system.close(4000, 'Replaced');
      session.system = ws;
      if (session.dgSystem?.readyState === WebSocket.OPEN) session.dgSystem.close();
      session.dgSystem = dgConn;
    }

    console.log(`[relay] Audio publisher connected session=${sessionId} stream=${streamLabel}`);
    lastAudioStatus = { type: 'audio-status', status: 'connected', session: sessionId };
    sendAdmin(lastAudioStatus);

    // Forward binary audio to Deepgram
    ws.on('message', (data, isBinary) => {
      if (!isBinary) return;
      const dg = streamLabel === 'mic' ? session.dgMic : session.dgSystem;
      if (dg?.readyState === WebSocket.OPEN) dg.send(data);
    });

    ws.on('close', () => {
      console.log(`[relay] Audio publisher disconnected session=${sessionId} stream=${streamLabel}`);
      const dg = streamLabel === 'mic' ? session.dgMic : session.dgSystem;
      if (dg?.readyState === WebSocket.OPEN) {
        // Send KeepAlive close to Deepgram
        try { dg.send(JSON.stringify({ type: 'CloseStream' })); } catch {}
        setTimeout(() => { try { dg.close(); } catch {} }, 500);
      }
      if (streamLabel === 'mic') { session.mic = null; session.dgMic = null; }
      else { session.system = null; session.dgSystem = null; }
      // Clean up session if both streams gone
      if (!session.mic && !session.system) {
        audioSessions.delete(sessionId);
        lastAudioStatus = { type: 'audio-status', status: 'disconnected', session: sessionId };
        sendAdmin(lastAudioStatus);
      }
    });
    return;
  }

  // ── Admin editor ────────────────────────────────────────────────────────────
  if (role === 'admin') {
    if (secret !== RELAY_SECRET) { ws.close(4001, 'Unauthorized'); return; }
    if (admin?.readyState === WebSocket.OPEN) admin.close(4000, 'Replaced');
    admin = ws;
    console.log('[relay] Admin connected');
    if (lastSnapshot) ws.send(JSON.stringify(lastSnapshot));
    ws.send(JSON.stringify({ type: 'viewer-count', count: viewers.size }));
    if (lastAudioStatus) ws.send(JSON.stringify(lastAudioStatus));
    ws.on('message', (raw) => {
      let msg; try { msg = JSON.parse(raw); } catch { return; }
      if (msg.type === 'admin-edit') { lastSnapshot = msg; broadcastViewers(msg); }
      if (msg.type === 'popup')      { broadcastViewers(msg); }
    });
    ws.on('close', () => { if (admin === ws) admin = null; console.log('[relay] Admin disconnected'); });
    return;
  }

  // ── Viewer ──────────────────────────────────────────────────────────────────
  if (!code || code.length < 4) { ws.close(4001, 'No license code'); return; }

  const valid = await validateCode(code);
  if (!valid) {
    ws.close(4003, 'Invalid or revoked license');
    console.log(`[relay] Viewer rejected — invalid code: ${code}`);
    return;
  }

  viewers.add(ws);
  console.log(`[relay] Viewer connected code=${code} (${viewers.size} total)`);
  broadcastAdminViewerCount();
  if (lastSnapshot) ws.send(JSON.stringify(lastSnapshot));

  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    if (msg.type === 'user-note') {
      broadcastViewers(msg); sendAdmin(msg);
      if (publisher?.readyState === publisher?.OPEN) publisher.send(JSON.stringify(msg));
    }
  });

  ws.on('close', () => {
    viewers.delete(ws);
    console.log(`[relay] Viewer disconnected (${viewers.size} remaining)`);
    broadcastAdminViewerCount();
  });
});

server.listen(PORT, () => {
  console.log(`[relay] Server running on port ${PORT}`);
  if (!DEEPGRAM_KEY) console.warn('[relay] WARNING: DEEPGRAM_API_KEY not set — audio captions disabled');
});
