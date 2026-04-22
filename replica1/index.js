const express = require('express');
const axios = require('axios');

// --- Configuration ---
const nodeId = process.env.REPLICA_ID || 'replica-unknown';
const port = Number(process.env.REPLICA_PORT || 3001);
const peers = (process.env.PEERS || '')
  .split(',')
  .map((p) => p.trim())
  .filter(Boolean);
const gatewayUrl = process.env.GATEWAY_URL || 'http://gateway:8080';
const app = express();
app.use(express.json());

// --- RAFT State ---
let state = 'follower'; // follower | candidate | leader
let currentTerm = 0;
let votedFor = null;
let log = [];
let commitIndex = -1;
let leaderId = null;

let electionTimer = null;
let heartbeatTimer = null;

const voteRecord = new Map();
const nextIndex = new Map();
const matchIndex = new Map();

// --- Helpers ---
const majority = Math.floor((peers.length + 1) / 2) + 1;

/**
 * Structured logger.
 * @param {string} msg
 */
function logInfo(msg) {
  console.log(`[${nodeId}] [term=${currentTerm}] ${msg}`);
}

/**
 * Randomized election timeout in milliseconds.
 * @returns {number}
 */
function randomElectionTimeout() {
  return 500 + Math.floor(Math.random() * 300);
}

/**
 * Clear election and heartbeat timers.
 */
function clearTimers() {
  if (electionTimer) {
    clearTimeout(electionTimer);
    electionTimer = null;
  }
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
}

/**
 * Restart election timer unless we are the leader.
 */
function resetElectionTimer() {
  if (state === 'leader') return;
  if (electionTimer) clearTimeout(electionTimer);
  electionTimer = setTimeout(startElection, randomElectionTimeout());
}

/**
 * Begin periodic heartbeats while leader.
 */
function startHeartbeat() {
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  heartbeatTimer = setInterval(sendHeartbeats, 150);
}

/**
 * Downgrade to follower on higher term or leadership loss.
 * @param {number} newTerm
 * @param {string|null} newLeaderId
 */
function stepDown(newTerm, newLeaderId = null) {
  if (newTerm > currentTerm) {
    currentTerm = newTerm;
    votedFor = null;
  }
  if (state !== 'follower') {
    logInfo('Stepping down - received higher term ' + currentTerm);
  }
  state = 'follower';
  leaderId = newLeaderId;
  clearInterval(heartbeatTimer);
  resetElectionTimer();
}

/**
 * Broadcast heartbeat (empty AppendEntries) to all peers.
 */
async function sendHeartbeats() {
  if (state !== 'leader') return;
  await Promise.all(
    peers.map(async (peer) => {
      const prevIndex = (nextIndex.get(peer) || log.length) - 1;
      const prevTerm = prevIndex >= 0 ? log[prevIndex].term : -1;
      try {
        const res = await axios.post(`${peer}/append-entries`, {
          term: currentTerm,
          leaderId: nodeId,
          prevLogIndex: prevIndex,
          prevLogTerm: prevTerm,
          entries: [],
          commitIndex,
        });
        if (res.data && res.data.term > currentTerm) {
          stepDown(res.data.term, res.data.leaderId || null);
        }
      } catch (err) {
        // Heartbeat failure is tolerated; election timers will trigger followers.
      }
    })
  );
}

/**
 * @returns {{index:number, term:number}}
 */
function lastLogInfo() {
  if (!log.length) return { index: -1, term: -1 };
  const last = log[log.length - 1];
  return { index: last.index, term: last.term };
}

/**
 * Check if candidate log is at least as up-to-date as local log.
 * @param {number} candidateLastIndex
 * @param {number} candidateLastTerm
 */
function isLogUpToDate(candidateLastIndex, candidateLastTerm) {
  const { index: localLastIndex, term: localLastTerm } = lastLogInfo();
  if (candidateLastTerm !== localLastTerm) {
    return candidateLastTerm > localLastTerm;
  }
  return candidateLastIndex >= localLastIndex;
}

/**
 * Candidate election start: bump term, vote self, request votes.
 */
async function startElection() {
  state = 'candidate';
  currentTerm += 1;
  votedFor = nodeId;
  leaderId = null;
  voteRecord.clear();
  voteRecord.set(nodeId, true);
  logInfo('Election timeout - starting election');
  resetElectionTimer();

  const { index, term } = lastLogInfo();
  const requests = peers.map(async (peer) => {
    try {
      const res = await axios.post(`${peer}/request-vote`, {
        term: currentTerm,
        candidateId: nodeId,
        lastLogIndex: index,
        lastLogTerm: term,
      });
      const data = res.data || {};
      if (data.term > currentTerm) {
        stepDown(data.term, data.leaderId || null);
        return;
      }
      if (state === 'candidate' && data.voteGranted) {
        voteRecord.set(peer, true);
      }
    } catch (err) {
      // peer unreachable — ignore
    }
  });

  await Promise.all(requests);
  if (state !== 'candidate') return;

  if (voteRecord.size >= majority) {
    becomeLeader();
  } else {
    resetElectionTimer();
  }
}

/**
 * Transition to leader and initialize replication indices.
 */
function becomeLeader() {
  state = 'leader';
  leaderId = nodeId;
  peers.forEach((peer) => {
    nextIndex.set(peer, log.length);
    matchIndex.set(peer, -1);
  });
  logInfo('Received majority - became LEADER');
  clearTimeout(electionTimer);
  startHeartbeat();
  // Immediately send empty AppendEntries as heartbeat.
  sendHeartbeats();
}

/**
 * Advance commit index and notify gateway for committed entries.
 * @param {number} newCommitIndex
 */
function applyCommit(newCommitIndex) {
  for (let i = commitIndex + 1; i <= newCommitIndex && i < log.length; i += 1) {
    commitIndex = i;
    const entry = log[i];
    logInfo(`Committed entry index=${entry.index}, data=${JSON.stringify(entry.data)}`);
    notifyGateway(entry).catch(() => {});
  }
}

/**
 * Best-effort notification to gateway when an entry is committed.
 * @param {{index:number, term:number, data:any}} entry
 */
async function notifyGateway(entry) {
  try {
    await axios.post(`${gatewayUrl}/notify`, { entry, leaderId: nodeId, term: currentTerm });
  } catch (err) {
    // Gateway may be unavailable; best-effort.
  }
}

/**
 * Leader-side ingestion of client stroke payload.
 * @param {any} payload
 */
async function handleClientEntry(payload) {
  if (state !== 'leader') {
    return { accepted: false, leaderId, term: currentTerm };
  }
  const entry = { term: currentTerm, index: log.length, data: payload };
  log.push(entry);
  logInfo(`Appended entry index=${entry.index}, data=${JSON.stringify(payload)}`);
  await replicateLog();
  return { accepted: true, leaderId, term: currentTerm, index: entry.index };
}

/**
 * Attempt replication of latest log entries to all peers.
 */
async function replicateLog() {
  if (state !== 'leader') return;
  const replicationPromises = peers.map((peer) => replicateToPeer(peer));
  await Promise.all(replicationPromises);
  updateCommitIndex();
}

/**
 * Push log entries to a specific follower, backing off on conflict.
 * @param {string} peer
 */
async function replicateToPeer(peer) {
  let nextIdx = nextIndex.get(peer) ?? log.length;
  // Retry until append succeeds or term changes
  while (state === 'leader') {
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = prevLogIndex >= 0 ? log[prevLogIndex].term : -1;
    const entries = log.slice(nextIdx);
    try {
      const res = await axios.post(`${peer}/append-entries`, {
        term: currentTerm,
        leaderId: nodeId,
        prevLogIndex,
        prevLogTerm,
        entries,
        commitIndex,
      });
      const data = res.data || {};
      if (data.term > currentTerm) {
        stepDown(data.term, data.leaderId || null);
        return;
      }
      if (data.success) {
        const match = prevLogIndex + entries.length;
        matchIndex.set(peer, match);
        nextIndex.set(peer, match + 1);
        return;
      }
      nextIdx = Math.max(0, nextIdx - 1);
      nextIndex.set(peer, nextIdx);
    } catch (err) {
      return; // peer unreachable; try later
    }
  }
}

/**
 * Compute majority-backed commit index and apply new commits.
 */
function updateCommitIndex() {
  if (state !== 'leader') return;
  const indices = [commitIndex];
  log.forEach((entry, idx) => {
    const replicated = 1 + peers.filter((peer) => (matchIndex.get(peer) ?? -1) >= idx).length;
    if (replicated >= majority && entry.term === currentTerm) {
      indices.push(idx);
    }
  });
  const newCommit = Math.max(...indices);
  if (newCommit > commitIndex) {
    applyCommit(newCommit);
  }
}

// --- RPC Handlers ---
app.post('/request-vote', async (req, res) => {
  const { term, candidateId, lastLogIndex, lastLogTerm } = req.body || {};
  if (term > currentTerm) {
    stepDown(term, null);
  }
  let voteGranted = false;
  if (term === currentTerm && (!votedFor || votedFor === candidateId)) {
    if (isLogUpToDate(lastLogIndex ?? -1, lastLogTerm ?? -1)) {
      voteGranted = true;
      votedFor = candidateId;
      resetElectionTimer();
    }
  }
  res.json({ term: currentTerm, voteGranted, leaderId });
  if (voteGranted) {
    logInfo(`Voted for ${candidateId}`);
  }
});

app.post('/append-entries', async (req, res) => {
  // Client-originated append when we are leader
  if (!req.body.term && state === 'leader') {
    const result = await handleClientEntry(req.body.data ?? req.body.entry ?? req.body);
    return res.json(result);
  }

  const { term, leaderId: incomingLeaderId, prevLogIndex, prevLogTerm, entries = [], commitIndex: leaderCommit } = req.body || {};
  if (term < currentTerm) {
    return res.json({ success: false, term: currentTerm, logLength: log.length });
  }

  if (term > currentTerm) {
    stepDown(term, incomingLeaderId || null);
  }

  leaderId = incomingLeaderId || leaderId;
  state = 'follower';
  resetElectionTimer();

  if (prevLogIndex !== -1) {
    const localTerm = log[prevLogIndex]?.term;
    if (localTerm !== prevLogTerm) {
      return res.json({ success: false, term: currentTerm, logLength: log.length });
    }
  }

  // Truncate conflicting entries
  entries.forEach((entry, idx) => {
    const targetIndex = (prevLogIndex ?? -1) + 1 + idx;
    if (log[targetIndex] && log[targetIndex].term !== entry.term) {
      log = log.slice(0, targetIndex);
    }
    if (!log[targetIndex]) {
      log[targetIndex] = { ...entry, index: targetIndex };
      logInfo(`Appended entry index=${targetIndex}, data=${JSON.stringify(entry.data)}`);
    }
  });

  if (leaderCommit > commitIndex) {
    const newCommit = Math.min(leaderCommit, log.length - 1);
    applyCommit(newCommit);
  }

  res.json({ success: true, term: currentTerm, logLength: log.length });
});

app.post('/heartbeat', (req, res) => {
  const { term, leaderId: incomingLeaderId, commitIndex: leaderCommit } = req.body || {};
  if (term < currentTerm) {
    return res.json({ term: currentTerm, success: false });
  }
  if (term > currentTerm || state !== 'follower') {
    stepDown(term, incomingLeaderId || null);
  }
  leaderId = incomingLeaderId || leaderId;
  resetElectionTimer();
  if (leaderCommit > commitIndex) {
    const newCommit = Math.min(leaderCommit, log.length - 1);
    applyCommit(newCommit);
  }
  res.json({ term: currentTerm, success: true });
});

app.get('/sync-log', (req, res) => {
  const from = Number(req.query.from || 0);
  const entries = log.slice(from, commitIndex + 1);
  res.json({ entries, term: currentTerm, commitIndex });
});

app.get('/status', (req, res) => {
  res.json({
    nodeId,
    state,
    term: currentTerm,
    logLength: log.length,
    commitIndex,
    leaderId,
    peers,
  });
});

// --- Startup ---
app.listen(port, () => {
  logInfo('Became FOLLOWER');
  resetElectionTimer();
  logInfo(`Listening on port ${port} with peers ${peers.join(',') || 'none'}`);
});
