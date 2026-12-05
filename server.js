const http = require('http');
const https = require('https');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

// Track connected clients per mat channel
const channels = {};

// =========================================================================
// CENTRALIZED DISASTER RECOVERY MEMORY LAYER
// Keeps the absolute latest state of each mat cached in server RAM.
// Only replayed to newly-joined clients if it's still fresh (see TTL below) —
// otherwise leftover state from an earlier session/tournament could get
// replayed into a brand-new one just because the relay never restarted.
// =========================================================================
const stateCache = {};
// Which mats have a control panel open right now: mat → Set of control-panel sockets.
// Viewers on a mat's channel get {type:'controller', mat, online} whenever it changes,
// so the public page only shows mats that are actually being run.
const controllers = {};
const CONTROLLER_GRACE_MS = 8000;   // a control-panel refresh doesn't make the mat blink off
function controllerOnline(mat) { return !!(controllers[mat] && controllers[mat].size); }
function notifyController(mat) {
  const ch = 'mat_' + mat;
  if (!channels[ch]) return;
  const payload = JSON.stringify({ type: 'controller', mat: String(mat), online: controllerOnline(mat) });
  channels[ch].forEach(c => { if (c.readyState === 1) c.send(payload); });
}
function setController(ws, mat) {
  mat = String(mat);
  if (ws.controlsMat === mat) return;
  dropController(ws, true);
  ws.controlsMat = mat;
  (controllers[mat] = controllers[mat] || new Set()).add(ws);
  notifyController(mat);
}
function dropController(ws, now) {
  const mat = ws.controlsMat;
  if (!mat || !controllers[mat]) return;
  controllers[mat].delete(ws);
  ws.controlsMat = null;
  if (now) notifyController(mat);
  else setTimeout(() => { if (!controllerOnline(mat)) notifyController(mat); }, CONTROLLER_GRACE_MS);
}
const STATE_CACHE_TTL_MS = 2 * 60 * 1000; // 2 minutes — covers a real refresh/reconnect; anything older is a different session
// A mat with a bout in progress is kept much longer, so a crashed control panel
// can be picked up on another computer (or the same one after a restart).
const LIVE_STATE_TTL_MS = 45 * 60 * 1000;

// ── Crash-proof clock ──────────────────────────────────────────────────────
// The relay remembers WHEN each running clock will hit 0, on its own clock.
// Anyone joining later (a rebooted TV, a replacement control panel) gets the
// time that's actually left — not the time from the last message before a crash.
function cacheState(ch, msg) {
  const now = Date.now();
  const ms = Number(msg.timerMs);
  const running = msg.timerRunning === true || msg.timerRunning === 'true';
  const left = isFinite(ms) ? ms : (Number(msg.timerSeconds) || 0) * 1000;
  const entry = { msg, ts: now, endsAt: running ? now + Math.max(0, left) : null };
  const sm = Number(msg.stallMs);
  entry.stallEndsAt = msg.stallSide && isFinite(sm) ? now + Math.max(0, sm) : null;
  stateCache[ch] = entry;
}
function liveState(entry) {
  const now = Date.now();
  const m = Object.assign({}, entry.msg);
  if (entry.endsAt) {
    const left = Math.max(0, entry.endsAt - now);
    m.timerMs = left;
    m.timerSeconds = Math.ceil(left / 1000);
    if (left <= 0) m.timerRunning = false;
  }
  if (entry.stallEndsAt) m.stallMs = Math.max(0, entry.stallEndsAt - now);
  return m;
}
function inProgress(msg) {
  return !!(msg && msg.boutNum) && (msg.timerRunning === true || msg.timerRunning === 'true' ||
    Number(msg.pts1) > 0 || Number(msg.pts2) > 0 || (Array.isArray(msg.matchResults) && msg.matchResults.length > 0) ||
    Number(msg.timerSeconds) < 300);
}

// =========================================================================
// BOUT HISTORY — built entirely from real-time 'state' traffic already
// flowing through this relay. No external API calls of any kind: nothing is
// fetched from Apps Script, Sheets, or anywhere else. When a mat's state
// transitions to a new bout (or its matchResults gets cleared for the next
// bout), whatever completed matches were in the outgoing state get archived
// here in memory and broadcast to anyone subscribed to the 'history' channel.
//
// Trade-off vs. an Apps Script–backed version: this only remembers bouts
// completed since the relay process last started — a relay restart clears
// it. In exchange, there is zero ongoing API/network cost of any kind.
// =========================================================================
// Latest bracket payload — a flat array of every bout across every division,
// exactly as the control panel already broadcasts on the 'bracket' channel.
// Same idea as stateCache above: replayed to newly-joined 'bracket' clients so
// a status page opened mid-tournament isn't blank until the next push.
let bracketCache = null;
// Latest public roster list (team → athletes), sent by the control panel on the
// same 'bracket' channel and replayed to newly-joined status pages.
let rosterCache = null;

const archivedBouts = [];       // most-recent-first array of completed bouts
const HISTORY_MAX_ENTRIES = 50; // safety cap so memory can't grow unbounded over a long event
const HISTORY_MAX_AGE_MS = 24 * 60 * 60 * 1000; // drop entries older than a day

function pruneHistory() {
  const cutoff = Date.now() - HISTORY_MAX_AGE_MS;
  while (archivedBouts.length && archivedBouts[archivedBouts.length - 1].archivedAt < cutoff) {
    archivedBouts.pop();
  }
  if (archivedBouts.length > HISTORY_MAX_ENTRIES) {
    archivedBouts.length = HISTORY_MAX_ENTRIES;
  }
}

function broadcastHistory() {
  const ch = 'history';
  if (!channels[ch]) return;
  const payload = JSON.stringify({ type: 'history_update', bouts: archivedBouts });
  channels[ch].forEach(client => {
    if (client.readyState === 1) client.send(payload);
  });
}

// Broadcasts the current count of sockets connected to the 'presence'
// channel to everyone on it — used for the "X watching" indicator on the
// public status page. No external API involved; purely a socket count.
function broadcastPresence() {
  const ch = 'presence';
  const count = channels[ch] ? channels[ch].size : 0;
  if (!channels[ch]) return;
  const payload = JSON.stringify({ type: 'presence_count', count });
  channels[ch].forEach(client => {
    if (client.readyState === 1) client.send(payload);
  });
}


function boutKey(state) {
  return (state.boutNum || '') + '::' + (state.school1 || '') + '::' + (state.school2 || '');
}

// Upserts the live/completed entry for whatever bout this state belongs to.
// Only touches history (and only broadcasts) when the submitted matches for
// that bout actually changed, so a plain timer tick doesn't cause a rebroadcast
// (which would otherwise slam every viewer's open match-history dropdown shut).
function upsertBoutHistory(state) {
  if (!state || !Array.isArray(state.matchResults) || state.matchResults.length === 0) return;

  const key = boutKey(state);
  const idx = archivedBouts.findIndex(b => b.key === key);
  const existing = idx !== -1 ? archivedBouts[idx] : null;

  const matchesChanged = !existing || JSON.stringify(existing.matches) !== JSON.stringify(state.matchResults);
  const teamPtsChanged = !existing || existing.teamPts1 !== (state.teamPts1 ?? '') || existing.teamPts2 !== (state.teamPts2 ?? '');
  if (!matchesChanged && !teamPtsChanged) return;

  const entry = {
    key,
    boutNum: state.boutNum || '',
    school1: state.school1 || '',
    school2: state.school2 || '',
    color1: state.color1 || '',
    color2: state.color2 || '',
    mode: state.mode || '',
    teamPts1: state.teamPts1 ?? '',
    teamPts2: state.teamPts2 ?? '',
    matches: state.matchResults,
    archivedAt: Date.now()
  };

  if (idx !== -1) archivedBouts.splice(idx, 1);
  archivedBouts.unshift(entry);

  pruneHistory();
  broadcastHistory();
}


const server = http.createServer((req, res) => {
  // CORS preflight for the control panel's POST.
  if (req.method === 'OPTIONS') {
    res.writeHead(204, { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'POST, GET, OPTIONS' });
    res.end();
    return;
  }
  if (req.url === '/clear-history') {
    // POST only, so a link preview / crawler / stray browser visit can't wipe it.
    if (req.method !== 'POST') {
      res.writeHead(405, { 'Content-Type': 'text/plain', 'Allow': 'POST' });
      res.end('Use POST');
      return;
    }
    archivedBouts.length = 0;
    // New tournament: forget the old bracket too, so status pages don't show
    // last event's bracket until the first control panel connects.
    bracketCache = null;
    rosterCache = null;
    broadcastHistory();
    console.log('Match history and cached bracket cleared via /clear-history (new tournament started).');
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
    res.end('History cleared');
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('CJL Relay OK');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let joinedChannel = null;

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      const ch = msg.channel || ('mat_' + msg.mat);
      // A control panel switching mats re-joins: leave the old channel first.
      if (joinedChannel && joinedChannel !== ch && channels[joinedChannel]) channels[joinedChannel].delete(ws);
      joinedChannel = ch;
      if (!channels[ch]) channels[ch] = new Set();
      channels[ch].add(ws);

      ws.send(JSON.stringify({ type: 'joined', channel: ch }));

      // =========================================================================
      // PUSH CACHED STATE TO NEWLY CONNECTED COMPUTER — ONLY IF STILL FRESH
      // If a second control panel or scoreboard opens, immediately feed it the
      // truth — but only if that cached truth is recent. Stale entries are
      // dropped instead of replayed.
      // =========================================================================
      const cached = stateCache[ch];
      const matOfCh = ch.indexOf('mat_') === 0 ? ch.slice(4) : null;
      if (cached) {
        const age = Date.now() - cached.ts;
        if (age <= STATE_CACHE_TTL_MS || (matOfCh && controllerOnline(matOfCh)) ||
            (age <= LIVE_STATE_TTL_MS && inProgress(cached.msg))) {
          ws.send(JSON.stringify({ type: 'sync_state', state: liveState(cached), controllerOnline: !!(matOfCh && controllerOnline(matOfCh)), ageMs: age }));
        } else {
          delete stateCache[ch];
        }
      }

      if (matOfCh) ws.send(JSON.stringify({ type: 'controller', mat: matOfCh, online: controllerOnline(matOfCh) }));

      // Newly joined 'history' subscribers get whatever's been archived so far.
      if (ch === 'history') {
        pruneHistory();
        ws.send(JSON.stringify({ type: 'history_update', bouts: archivedBouts }));
      }

      // 'presence' is a lightweight viewer-count channel — anyone connected
      // to it is counted as a current page viewer. No external API involved;
      // this is purely a count of open sockets on this one channel.
      if (ch === 'presence') {
        broadcastPresence();
      }

      // Newly joined 'bracket' subscribers get whatever was last pushed.
      if (ch === 'bracket' && bracketCache) {
        ws.send(JSON.stringify({ type: 'bracket', data: bracketCache }));
      }
      if (ch === 'bracket' && rosterCache) {
        ws.send(JSON.stringify({ type: 'rosters', data: rosterCache }));
      }

    } else if (msg.type === 'controller') {
      // A control panel announcing which mat it runs.
      if (msg.mat !== undefined && msg.mat !== null) setController(ws, msg.mat);

    } else if (msg.type === 'state') {
      const ch = 'mat_' + msg.mat;
      setController(ws, msg.mat);   // whoever sends a mat's state is running that mat

      // Keep the bout's history entry current with whatever matches have
      // been submitted so far — fires on every submitted match, not just
      // once when the bout ends.
      upsertBoutHistory(msg);

      // Save the state to server memory, tagged with when it arrived
      cacheState(ch, msg);

      if (!channels[ch]) return;
      const payload = JSON.stringify(msg);
      channels[ch].forEach(client => {
        if (client !== ws && client.readyState === 1) {
          client.send(payload);
        }
      });

    } else if (msg.type === 'bracket') {
      const ch = 'bracket';
      if (msg.data) bracketCache = msg.data;
      if (!channels[ch]) return;
      const payload = JSON.stringify(msg);
      channels[ch].forEach(client => {
        if (client !== ws && client.readyState === 1) {
          client.send(payload);
        }
      });

    } else if (msg.type === 'rosters') {
      if (Array.isArray(msg.data)) rosterCache = msg.data;
      const ch = 'bracket';
      if (!channels[ch]) return;
      const payload = JSON.stringify({ type: 'rosters', data: rosterCache });
      channels[ch].forEach(client => { if (client !== ws && client.readyState === 1) client.send(payload); });

    } else if (msg.type === 'get_state') {
      // "Recover this mat": send back the live cached state for a mat, if any.
      const ch = 'mat_' + msg.mat, cached = stateCache[ch];
      const m = String(msg.mat);
      if (cached && Date.now() - cached.ts <= LIVE_STATE_TTL_MS) {
        ws.send(JSON.stringify({ type: 'sync_state', state: liveState(cached), controllerOnline: controllerOnline(m), ageMs: Date.now() - cached.ts, requested: true }));
      } else {
        ws.send(JSON.stringify({ type: 'sync_state', state: null, requested: true, mat: m }));
      }

    } else if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
    }
  });

  ws.on('close', () => {
    dropController(ws, false);
    if (joinedChannel && channels[joinedChannel]) {
      channels[joinedChannel].delete(ws);
      if (joinedChannel === 'presence') broadcastPresence();
    }
  });

  ws.on('error', () => {
    dropController(ws, false);
    if (joinedChannel && channels[joinedChannel]) {
      channels[joinedChannel].delete(ws);
      if (joinedChannel === 'presence') broadcastPresence();
    }
  });
});

const heartbeat = setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

wss.on('close', () => {
  clearInterval(heartbeat);
});

server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
