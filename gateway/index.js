const http = require('http');
const express = require('express');
const axios = require('axios');
const WebSocket = require('ws');
const path = require('path');

const port = Number(process.env.PORT || 8080);
const replicaUrls = (process.env.REPLICA_URLS || 'http://replica1:3001,http://replica2:3002,http://replica3:3003')
  .split(',')
  .map((u) => u.trim())
  .filter(Boolean);

const app = express();
app.use(express.json());
const frontendDir = path.join(__dirname, '../frontend');
app.use(express.static(frontendDir));
app.get('/', (req, res) => {
  res.sendFile(path.join(frontendDir, 'index.html'));
});
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

let currentLeaderUrl = null;
let currentLeaderId = null;
let leaderTerm = 0;
const clients = new Set();
const pendingStrokes = [];

function logInfo(msg) {
  console.log(`[GATEWAY] ${msg}`);
}

/**
 * Poll replicas for current leader by term/state and update cached leader.
 */
async function pollLeader() {
  const results = await Promise.all(
    replicaUrls.map(async (url) => {
      try {
        const res = await axios.get(`${url}/status`, { timeout: 400 });
        return { url, ...res.data };
      } catch (err) {
        return null;
      }
    })
  );
  const leaders = results.filter((r) => r && r.state === 'leader');
  if (leaders.length) {
    leaders.sort((a, b) => (b.term || 0) - (a.term || 0));
    const leader = leaders[0];
    if (leader.url !== currentLeaderUrl || leader.term !== leaderTerm) {
      currentLeaderUrl = leader.url;
      currentLeaderId = leader.nodeId;
      leaderTerm = leader.term;
      logInfo(`Leader changed to ${leader.nodeId} (${leader.url}) term ${leader.term}`);
    }
  } else {
    currentLeaderUrl = null;
  }
}

setInterval(pollLeader, 500);

/**
 * Send a stroke to the known leader; queue if leader is absent/unreachable.
 * @param {object} stroke
 */
async function sendStrokeToLeader(stroke) {
  if (!currentLeaderUrl) {
    enqueueStroke(stroke);
    return;
  }
  try {
    await axios.post(`${currentLeaderUrl}/append-entries`, { data: stroke });
  } catch (err) {
    enqueueStroke(stroke);
  }
}

/**
 * Buffer stroke with timestamp for retry.
 * @param {object} stroke
 */
function enqueueStroke(stroke) {
  pendingStrokes.push({ stroke, ts: Date.now() });
}

/**
 * Retry queued strokes when a leader exists, dropping anything older than 2s.
 */
function flushQueue() {
  if (!currentLeaderUrl) return;
  const now = Date.now();
  const ready = pendingStrokes.splice(0, pendingStrokes.length);
  ready.forEach(({ stroke, ts }) => {
    if (now - ts <= 2000) {
      sendStrokeToLeader(stroke);
    }
  });
}
setInterval(flushQueue, 200);

/**
 * Broadcast a message to all connected websocket clients.
 * @param {object} message
 */
function broadcast(message, exclude = null) {
  const payload = JSON.stringify(message);
  clients.forEach((ws) => {
    if (ws === exclude) return;
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(payload);
    }
  });
}

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'stroke') {
        sendStrokeToLeader(msg);
        broadcast(msg, ws); // optimistic fan-out so other tabs see it immediately
      }
    } catch (err) {
      // ignore malformed
    }
  });
  ws.send(JSON.stringify({ type: 'status', leader: currentLeaderId, connected: true }));
});

app.post('/notify', (req, res) => {
  const { entry, leaderId, term } = req.body || {};
  if (term && term > leaderTerm) {
    leaderTerm = term;
    currentLeaderId = leaderId;
  }
  if (entry) {
    broadcast({ type: 'stroke', ...entry.data });
  }
  res.json({ ok: true });
});

app.get('/health', (req, res) => res.json({ ok: true, leader: currentLeaderId }));

server.listen(port, () => {
  logInfo(`WebSocket gateway listening on ${port}`);
});
