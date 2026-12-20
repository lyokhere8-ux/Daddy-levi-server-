const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const pino = require('pino');
const baileys = require('baileys');

const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  delay,
  fetchLatestBaileysVersion,
  Browsers,
  makeCacheableSignalKeyStore
} = baileys;

const normalizeJid =
  typeof baileys.jidNormalizedUser === 'function'
    ? baileys.jidNormalizedUser
    : (jid) => {
        const raw = String(jid || '').trim();
        if (!raw) return '';
        const [userPart, domainPart] = raw.split('@');
        const cleanUser = String(userPart || '').split(':')[0];
        return domainPart ? `${cleanUser}@${domainPart}` : cleanUser;
      };

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const PANEL_BRAND = 'LEVI SŌKYOKU';
const PANEL_USER = process.env.PANEL_USER || '@leviakagun.com';
const PANEL_PASS = process.env.PANEL_PASS || 'LEVISVR09';

const SESSION_DIR = process.env.SESSION_DIR || 'auth';
const STATE_FILE = process.env.STATE_FILE || 'loop_state.json';
const MIN_CUSTOM_DELAY = 500;

if (!fs.existsSync(SESSION_DIR)) {
  fs.mkdirSync(SESSION_DIR, { recursive: true });
}

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

const authTokens = new Set();

function extractToken(req) {
  const h = req.headers.authorization || '';
  return h.startsWith('Bearer ') ? h.slice(7).trim() : '';
}

function requireAuth(req, res, next) {
  const token = extractToken(req);
  if (!token || !authTokens.has(token)) {
    return res.status(401).json({ ok: false, error: 'Unauthorized' });
  }
  next();
}

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/health', (req, res) => {
  const anyOnline = [...sessions.values()].some((s) => s.status === 'Online');
  res.status(200).json({ ok: true, status: anyOnline ? 'Online' : 'Offline' });
});

app.post('/api/login', (req, res) => {
  const user = String(req.body?.user || '').trim();
  const pass = String(req.body?.pass || '').trim();
  if (user !== PANEL_USER || pass !== PANEL_PASS) {
    return res.status(401).json({ ok: false, error: 'Invalid credentials' });
  }
  const token = crypto.randomBytes(24).toString('hex');
  authTokens.add(token);
  res.json({ ok: true, token });
});

app.post('/api/logout', requireAuth, (req, res) => {
  authTokens.delete(extractToken(req));
  res.json({ ok: true });
});

const normalizeNum = (v) => String(v || '').replace(/\D/g, '');
const jidKey = (jid) => String(jid || '').split('@')[0].split(':')[0];

function parseQuoteList(raw) {
  return String(raw || '')
    .split(/[\r\n,]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function parseCustomDelayMs(rawDelay, fallbackMs = 5000) {
  const num = Number(rawDelay);
  if (!Number.isFinite(num) || num <= 0) return fallbackMs;
  const ms = num <= 120 ? Math.round(num * 1000) : Math.round(num);
  return Math.max(MIN_CUSTOM_DELAY, ms);
}

function formatCountStyle(style, countVal) {
  const tpl = String(style || '(count)').trim() || '(count)';
  if (/count/i.test(tpl)) {
    return tpl.replace(/count/gi, String(countVal));
  }
  return `${tpl} ${countVal}`;
}

/**
 * Sandwich Top Name layout:
 * - Top Name ON:  TopName -> Tags -> TopName -> Line -> Count
 * - Top Name OFF: Tags -> Line -> Count
 */
function formatOutgoingText({ tagText, topNameEnabled, topName, lineText, countEnabled, countStyle, countVal }) {
  const cleanName = String(topName || '').trim();
  const cleanTags = String(tagText || '').trim();
  const cleanLine = String(lineText || '').trim();

  const blocks = [];
  if (topNameEnabled && cleanName) {
    blocks.push(cleanName);
    if (cleanTags) blocks.push(cleanTags);
    blocks.push(cleanName);
  } else if (cleanTags) {
    blocks.push(cleanTags);
  }

  if (cleanLine) blocks.push(cleanLine);

  let body = blocks.join('\n');
  if (countEnabled) {
    const countLine = formatCountStyle(countStyle, countVal);
    body = body ? `${body}\n\n${countLine}` : countLine;
  }
  return body;
}

function logEvent(type, msg) {
  const time = new Date().toLocaleTimeString('en-GB', { hour12: false });
  const line = `[${time}] ${msg}`;
  console.log(line);
  io.emit('log', { type, msg: line });
}

function loadSavedState() {
  try {
    if (!fs.existsSync(STATE_FILE)) return null;
    return JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
  } catch {
    return null;
  }
}

const persisted = loadSavedState();
let savedLines = Array.isArray(persisted?.lines) ? persisted.lines : [];
let pairedNumbers = Array.isArray(persisted?.pairedNumbers)
  ? persisted.pairedNumbers.map(normalizeNum).filter(Boolean)
  : [];

let msgCounter = Number(persisted?.msgCounter || 0);
let countEnabled = Boolean(persisted?.countEnabled ?? true);
let countStyle = String(persisted?.countStyle || '(count)');

const sessions = new Map();

function getSessionEntry(phone) {
  const clean = normalizeNum(phone);
  if (!sessions.has(clean)) {
    sessions.set(clean, {
      phone: clean,
      sock: null,
      status: 'Offline',
      connectedNumber: clean,
      isConnecting: false,
      pendingPhone: clean
    });
  }
  return sessions.get(clean);
}

function getActiveSock(preferredPhone = null) {
  if (preferredPhone) {
    const entry = sessions.get(normalizeNum(preferredPhone));
    if (entry && entry.status === 'Online' && entry.sock) return entry;
  }
  for (const entry of sessions.values()) {
    if (entry.status === 'Online' && entry.sock) return entry;
  }
  return null;
}

let gcJob = persisted?.gcJob?.active
  ? {
      active: true,
      senderPhone: normalizeNum(persisted.gcJob.senderPhone || ''),
      rawTarget: persisted.gcJob.rawTarget || '',
      groupJid: persisted.gcJob.groupJid || null,
      tagNumbers: Array.isArray(persisted.gcJob.tagNumbers) ? persisted.gcJob.tagNumbers : [],
      targetName: String(persisted.gcJob.targetName || '').trim(),
      topNameEnabled: Boolean(persisted.gcJob.topNameEnabled),
      delayMs: parseCustomDelayMs(persisted.gcJob.delayMs, 5000),
      lineIndex: persisted.gcJob.lineIndex || 0,
      timer: null,
      busy: false
    }
  : null;

let dmJob = persisted?.dmJob?.active
  ? {
      active: true,
      senderPhone: normalizeNum(persisted.dmJob.senderPhone || ''),
      dmJids: Array.isArray(persisted.dmJob.dmJids) ? persisted.dmJob.dmJids : [],
      targetName: String(persisted.dmJob.targetName || '').trim(),
      topNameEnabled: Boolean(persisted.dmJob.topNameEnabled),
      delayMs: parseCustomDelayMs(persisted.dmJob.delayMs, 5000),
      lineIndex: persisted.dmJob.lineIndex || 0,
      targetIndex: persisted.dmJob.targetIndex || 0,
      timer: null,
      busy: false
    }
  : null;

function saveStateToDisk() {
  try {
    const payload = {
      lines: savedLines,
      pairedNumbers,
      msgCounter,
      countEnabled,
      countStyle,
      gcJob: gcJob
        ? {
            active: gcJob.active,
            senderPhone: gcJob.senderPhone || '',
            rawTarget: gcJob.rawTarget,
            groupJid: gcJob.groupJid,
            tagNumbers: gcJob.tagNumbers,
            targetName: gcJob.targetName || '',
            topNameEnabled: Boolean(gcJob.topNameEnabled),
            delayMs: gcJob.delayMs,
            lineIndex: gcJob.lineIndex
          }
        : null,
      dmJob: dmJob
        ? {
            active: dmJob.active,
            senderPhone: dmJob.senderPhone || '',
            dmJids: dmJob.dmJids,
            targetName: dmJob.targetName || '',
            topNameEnabled: Boolean(dmJob.topNameEnabled),
            delayMs: dmJob.delayMs,
            lineIndex: dmJob.lineIndex,
            targetIndex: dmJob.targetIndex
          }
        : null
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(payload, null, 2));
  } catch {}
}

function recordPairedNumber(num) {
  const clean = normalizeNum(num);
  if (!clean) return;
  if (!pairedNumbers.includes(clean)) {
    pairedNumbers.push(clean);
    saveStateToDisk();
  }
}

let appState = {
  brand: PANEL_BRAND,
  status: 'Offline',
  connectedNumber: 'Not Connected',
  accounts: [],
  pairedNumbers,
  onlineCount: 0,
  offlineCount: pairedNumbers.length,
  lineCount: savedLines.length,
  msgCounter,
  countEnabled,
  countStyle,
  gcRunning: Boolean(gcJob?.active),
  dmRunning: Boolean(dmJob?.active),
  dmTargetCount: dmJob?.dmJids?.length || 0,
  gcDelayMs: gcJob?.delayMs || 5000,
  dmDelayMs: dmJob?.delayMs || 5000,
  gcTargetName: gcJob?.targetName || '',
  gcTopNameEnabled: Boolean(gcJob?.topNameEnabled),
  dmTargetName: dmJob?.targetName || '',
  dmTopNameEnabled: Boolean(dmJob?.topNameEnabled)
};

function broadcastState() {
  const uniqueNums = new Set(pairedNumbers.map(normalizeNum).filter(Boolean));
  for (const [k, s] of sessions.entries()) {
    if (k) uniqueNums.add(k);
    if (s.status === 'Online' && s.connectedNumber) {
      uniqueNums.add(normalizeNum(s.connectedNumber));
    }
  }
  pairedNumbers = [...uniqueNums];

  const accounts = pairedNumbers.map((phone) => {
    const entry = sessions.get(phone);
    const isOnline = entry?.status === 'Online';
    return {
      phone,
      status: isOnline ? 'Online' : 'Offline',
      connectedNumber: entry?.connectedNumber || phone
    };
  });

  const onlineAccounts = accounts.filter((a) => a.status === 'Online');
  const onlineCount = onlineAccounts.length;
  const offlineCount = Math.max(0, accounts.length - onlineCount);

  appState.accounts = accounts;
  appState.pairedNumbers = pairedNumbers;
  appState.onlineCount = onlineCount;
  appState.offlineCount = offlineCount;
  appState.status = onlineCount > 0 ? 'Online' : 'Offline';
  appState.connectedNumber = onlineAccounts[0]?.connectedNumber || 'Not Connected';
  appState.lineCount = savedLines.length;
  appState.msgCounter = msgCounter;
  appState.countEnabled = countEnabled;
  appState.countStyle = countStyle;
  appState.gcRunning = Boolean(gcJob?.active);
  appState.dmRunning = Boolean(dmJob?.active);
  appState.dmTargetCount = dmJob?.dmJids?.length || 0;
  appState.gcDelayMs = gcJob?.delayMs || appState.gcDelayMs || 5000;
  appState.dmDelayMs = dmJob?.delayMs || appState.dmDelayMs || 5000;
  appState.gcTargetName = gcJob?.targetName || appState.gcTargetName || '';
  appState.dmTargetName = dmJob?.targetName || appState.dmTargetName || '';

  io.emit('status_update', appState);
}

async function resolveGroupJid(rawTarget, senderSock) {
  const input = String(rawTarget || '').trim();
  if (!input) return null;

  const jidMatch = input.match(/(\d{6,}-?\d*@g\.us)/);
  if (jidMatch) return jidMatch[1];
  if (input.endsWith('@g.us')) return input;

  const inviteMatch = input.match(
    /(?:https?:\/\/)?(?:chat\.whatsapp\.com|whatsapp\.com\/invite)\/([A-Za-z0-9_-]{6,})/
  );
  if (inviteMatch && senderSock) {
    const code = inviteMatch[1];
    try {
      const info = await senderSock.groupGetInviteInfo(code);
      if (info?.id) return info.id;
    } catch {}
    try {
      const joinedId = await senderSock.groupAcceptInvite(code);
      if (joinedId) return joinedId;
    } catch {}
    try {
      const groups = await senderSock.groupFetchAllParticipating();
      const matched = Object.values(groups || {}).find(
        (g) => String(g?.subject || '').toLowerCase() === input.toLowerCase()
      );
      if (matched?.id) return matched.id;
    } catch {}
  }

  return null;
}

async function buildGroupMentions(groupJid, rawTagInputs, senderSock) {
  const cleanNums = (Array.isArray(rawTagInputs) ? rawTagInputs : [])
    .map(normalizeNum)
    .filter((n) => n.length >= 7);

  if (!cleanNums.length) return { tagText: '', mentions: [], matchedCount: 0, details: [] };

  let participants = [];
  try {
    const meta = await senderSock.groupMetadata(groupJid);
    participants = Array.isArray(meta?.participants) ? meta.participants : [];
  } catch (err) {
    logEvent('error', `[GROUP META ERR] ${err.message}`);
  }

  const mentions = [];
  const tagLabels = [];
  const details = [];
  let matchedCount = 0;

  for (const num of cleanNums) {
    let matchedParticipant = null;
    for (const p of participants) {
      const candidates = [p?.jid, p?.id, p?.lid, p?.phoneNumber].filter(Boolean);
      const hit = candidates.some((c) => {
        const key = jidKey(c);
        return key === num || (key.length >= 7 && num.endsWith(key)) || (num.length >= 7 && key.endsWith(num));
      });
      if (hit) {
        matchedParticipant = p;
        break;
      }
    }

    if (matchedParticipant) {
      matchedCount += 1;
      const exactJid = matchedParticipant?.lid || matchedParticipant?.jid || matchedParticipant?.id;
      const mentionTarget = exactJid.endsWith('@lid') ? exactJid : normalizeJid(exactJid);
      const handleText = `@${jidKey(mentionTarget)}`;
      if (!mentions.includes(mentionTarget)) mentions.push(mentionTarget);
      tagLabels.push(handleText);
      details.push(`${num}->${handleText}`);
    } else {
      const fallbackJid = `${num}@s.whatsapp.net`;
      const handleText = `@${num}`;
      if (!mentions.includes(fallbackJid)) mentions.push(fallbackJid);
      tagLabels.push(handleText);
      details.push(`${num}->UNMATCHED`);
    }
  }

  return { tagText: tagLabels.join(' '), mentions, matchedCount, details };
}

async function sendLineWithCustomGap(senderEntry, targetJid, text, mentions = [], customDelayMs = 5000) {
  if (!senderEntry?.sock || senderEntry.status !== 'Online') return false;
  try {
    const typingWait = Math.min(1800, Math.max(250, Math.floor(customDelayMs * 0.35)));
    await senderEntry.sock.sendPresenceUpdate('composing', targetJid).catch(() => {});
    await delay(typingWait);
    await senderEntry.sock.sendPresenceUpdate('paused', targetJid).catch(() => {});
    await senderEntry.sock.sendMessage(targetJid, mentions.length ? { text, mentions } : { text });
    return true;
  } catch (err) {
    logEvent('error', `[SEND ERROR +${senderEntry.phone}] ${err.message}`);
    return false;
  }
}

function runGcInterval() {
  if (!gcJob || !gcJob.active) return;
  if (gcJob.timer) clearInterval(gcJob.timer);

  gcJob.timer = setInterval(async () => {
    if (!gcJob || !gcJob.active || gcJob.busy) return;
    const sender = getActiveSock(gcJob.senderPhone);
    if (!sender || !savedLines.length) return;

    gcJob.busy = true;
    try {
      if (!gcJob.groupJid && gcJob.rawTarget) {
        gcJob.groupJid = await resolveGroupJid(gcJob.rawTarget, sender.sock);
        saveStateToDisk();
      }
      if (!gcJob.groupJid) {
        logEvent('error', '[GC] Invalid Group Link or JID.');
        return;
      }

      const line = savedLines[gcJob.lineIndex % savedLines.length];
      const currentLineNum = (gcJob.lineIndex % savedLines.length) + 1;
      gcJob.lineIndex = (gcJob.lineIndex + 1) % savedLines.length;

      msgCounter += 1;
      saveStateToDisk();

      const { tagText, mentions, details } = await buildGroupMentions(
        gcJob.groupJid,
        gcJob.tagNumbers,
        sender.sock
      );

      const finalMsg = formatOutgoingText({
        tagText,
        topNameEnabled: gcJob.topNameEnabled,
        topName: gcJob.targetName,
        lineText: line,
        countEnabled,
        countStyle,
        countVal: msgCounter
      });

      const sent = await sendLineWithCustomGap(sender, gcJob.groupJid, finalMsg, mentions, gcJob.delayMs);
      if (sent) {
        broadcastState();
        const tagInfo = details.length ? ` | ${details.join(', ')}` : '';
        logEvent('success', `[GC #${msgCounter} +${sender.phone}] Line #${currentLineNum}${tagInfo}`);
      }
    } finally {
      gcJob.busy = false;
    }
  }, gcJob.delayMs);
}

function runDmInterval() {
  if (!dmJob || !dmJob.active) return;
  if (dmJob.timer) clearInterval(dmJob.timer);

  dmJob.timer = setInterval(async () => {
    if (!dmJob || !dmJob.active || dmJob.busy) return;
    const sender = getActiveSock(dmJob.senderPhone);
    if (!sender || !savedLines.length || !dmJob.dmJids.length) return;

    dmJob.busy = true;
    try {
      const targetJid = dmJob.dmJids[dmJob.targetIndex % dmJob.dmJids.length];
      dmJob.targetIndex = (dmJob.targetIndex + 1) % dmJob.dmJids.length;

      const line = savedLines[dmJob.lineIndex % savedLines.length];
      const currentLineNum = (dmJob.lineIndex % savedLines.length) + 1;
      dmJob.lineIndex = (dmJob.lineIndex + 1) % savedLines.length;

      msgCounter += 1;
      saveStateToDisk();

      const finalMsg = formatOutgoingText({
        tagText: '',
        topNameEnabled: dmJob.topNameEnabled,
        topName: dmJob.targetName,
        lineText: line,
        countEnabled,
        countStyle,
        countVal: msgCounter
      });

      const sent = await sendLineWithCustomGap(sender, targetJid, finalMsg, [], dmJob.delayMs);
      if (sent) {
        broadcastState();
        logEvent('success', `[DM #${msgCounter} +${sender.phone}] Line #${currentLineNum} -> ${jidKey(targetJid)}`);
      }
    } finally {
      dmJob.busy = false;
    }
  }, dmJob.delayMs);
}

async function connectWhatsAppForPhone(phone, requestPair = false) {
  const clean = normalizeNum(phone);
  if (!clean || clean.length < 10) return;

  recordPairedNumber(clean);
  const entry = getSessionEntry(clean);
  if (requestPair) entry.pendingPhone = clean;
  if (entry.isConnecting) return;
  entry.isConnecting = true;

  const authPath = path.join(SESSION_DIR, clean);
  fs.mkdirSync(authPath, { recursive: true });

  try {
    const { state, saveCreds } = await useMultiFileAuthState(authPath);
    const { version } = await fetchLatestBaileysVersion();

    const sock = makeWASocket({
      version,
      logger: pino({ level: 'silent' }),
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, pino({ level: 'silent' }))
      },
      browser: Browsers.ubuntu('Chrome'),
      printQRInTerminal: false,
      markOnlineOnConnect: false,
      syncFullHistory: false,
      keepAliveIntervalMs: 25000
    });

    entry.sock = sock;
    sock.ev.on('creds.update', saveCreds);
    let pairAsked = false;

    sock.ev.on('connection.update', async ({ connection, lastDisconnect }) => {
      if (
        !state.creds.registered &&
        !pairAsked &&
        entry.pendingPhone &&
        (connection === 'connecting' || connection === 'open' || !connection)
      ) {
        pairAsked = true;
        try {
          await delay(3000);
          let code = await sock.requestPairingCode(entry.pendingPhone);
          code = code?.match(/.{1,4}/g)?.join('-') || code;
          logEvent('success', `[PAIRING +${entry.pendingPhone}] Code ready.`);
          io.emit('pairing_code', { phone: entry.pendingPhone, code });
        } catch (err) {
          pairAsked = false;
          logEvent('error', `[PAIRING FAILED +${entry.pendingPhone}] ${err.message}`);
        }
      }

      if (connection === 'open') {
        entry.isConnecting = false;
        entry.pendingPhone = null;
        const num = sock.user?.id ? jidKey(sock.user.id) : clean;
        entry.connectedNumber = num;
        entry.status = 'Online';
        recordPairedNumber(num);
        broadcastState();
        logEvent('success', `[ONLINE] +${num} connected.`);

        if (gcJob?.active) runGcInterval();
        if (dmJob?.active) runDmInterval();
      }

      if (connection === 'close') {
        entry.isConnecting = false;
        pairAsked = false;
        entry.sock = null;
        const code = lastDisconnect?.error?.output?.statusCode;
        entry.status = 'Offline';
        broadcastState();
        logEvent('error', `[OFFLINE +${clean}] Closed (${code || 'N/A'}).`);

        if (code !== DisconnectReason.loggedOut) {
          setTimeout(() => connectWhatsAppForPhone(clean, false), 7000);
        } else {
          entry.pendingPhone = null;
          if (fs.existsSync(authPath)) fs.rmSync(authPath, { recursive: true, force: true });
          logEvent('info', `[SESSION +${clean}] Logged out.`);
        }
      }
    });
  } catch (err) {
    entry.isConnecting = false;
    logEvent('error', `[SOCKET ERROR +${clean}] ${err.message}`);
    setTimeout(() => connectWhatsAppForPhone(clean, false), 7000);
  }
}

function restorePersistedSessions() {
  if (!fs.existsSync(SESSION_DIR)) return;
  const entries = fs.readdirSync(SESSION_DIR, { withFileTypes: true });
  for (const d of entries) {
    if (!d.isDirectory()) continue;
    const phone = normalizeNum(d.name);
    if (!phone) continue;
    if (fs.existsSync(path.join(SESSION_DIR, d.name, 'creds.json'))) {
      recordPairedNumber(phone);
      connectWhatsAppForPhone(phone, false);
    }
  }
}

io.use((socket, next) => {
  const token = socket.handshake.auth?.token;
  if (!token || !authTokens.has(token)) {
    return next(new Error('Unauthorized'));
  }
  next();
});

io.on('connection', (socket) => {
  broadcastState();

  socket.on('pair_bot', async ({ phone }) => {
    const clean = normalizeNum(phone);
    if (!clean || clean.length < 10) {
      return logEvent('error', '[ERROR] Enter valid number.');
    }
    recordPairedNumber(clean);
    broadcastState();
    logEvent('info', `[PAIRING] Generating code for +${clean}...`);
    await connectWhatsAppForPhone(clean, true);
  });

  socket.on('logout_bot', async ({ phone } = {}) => {
    const target = normalizeNum(phone) || [...sessions.keys()][0] || '';
    if (!target) return;

    const entry = sessions.get(target);
    if (entry?.sock) {
      try { await entry.sock.logout(); } catch {}
    }
    const authPath = path.join(SESSION_DIR, target);
    if (fs.existsSync(authPath)) fs.rmSync(authPath, { recursive: true, force: true });
    sessions.delete(target);
    pairedNumbers = pairedNumbers.filter((n) => n !== target);
    saveStateToDisk();

    if (![...sessions.values()].some((s) => s.status === 'Online')) {
      if (gcJob?.timer) clearInterval(gcJob.timer);
      if (dmJob?.timer) clearInterval(dmJob.timer);
      gcJob = null;
      dmJob = null;
      saveStateToDisk();
    }

    broadcastState();
    logEvent('info', `[LOGOUT] +${target} unlinked.`);
  });

  socket.on('upload_lines', ({ lines }) => {
    if (!Array.isArray(lines) || !lines.length) {
      return logEvent('error', '[ERROR] File is empty.');
    }
    savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    saveStateToDisk();
    broadcastState();
    logEvent('success', `[LINES] ${savedLines.length} lines loaded.`);
  });

  socket.on('update_count_config', ({ enabled, style, reset }) => {
    if (typeof enabled === 'boolean') countEnabled = enabled;
    if (typeof style === 'string' && style.trim()) countStyle = style.trim();
    if (reset) msgCounter = 0;
    saveStateToDisk();
    broadcastState();
    logEvent('info', `[COUNT] ${countEnabled ? 'ON' : 'OFF'} | Style: ${countStyle} | Value: ${msgCounter}`);
  });

  socket.on('start_gc_loop', async ({ senderPhone, gcTarget, tagNumbers, targetName, topNameEnabled, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) return logEvent('error', '[ERROR] Upload .txt file first.');
    const sender = getActiveSock(senderPhone);
    if (!sender) return logEvent('error', '[ERROR] Pair WhatsApp first.');

    const rawTarget = String(gcTarget || '').trim();
    const resolvedJid = await resolveGroupJid(rawTarget, sender.sock);
    if (!resolvedJid) return logEvent('error', '[ERROR] Invalid target.');

    const parsedTags = Array.isArray(tagNumbers) ? tagNumbers : parseQuoteList(tagNumbers);
    const cleanTags = parsedTags.map(normalizeNum).filter((n) => n.length >= 7);
    const cleanTargetName = String(targetName || '').trim();

    if (gcJob?.timer) clearInterval(gcJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    gcJob = {
      active: true,
      senderPhone: sender.phone,
      rawTarget,
      groupJid: resolvedJid,
      tagNumbers: cleanTags,
      targetName: cleanTargetName,
      topNameEnabled: Boolean(topNameEnabled),
      delayMs: customMs,
      lineIndex: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runGcInterval();
    logEvent('success', `[GC START +${sender.phone}] ${resolvedJid} | Delay: ${customMs}ms`);
  });

  socket.on('update_gc_target_name', ({ targetName, topNameEnabled }) => {
    const cleanName = String(targetName || '').trim();
    appState.gcTargetName = cleanName;
    if (typeof topNameEnabled === 'boolean') appState.gcTopNameEnabled = topNameEnabled;
    if (gcJob && gcJob.active) {
      gcJob.targetName = cleanName;
      if (typeof topNameEnabled === 'boolean') gcJob.topNameEnabled = topNameEnabled;
      saveStateToDisk();
    }
    broadcastState();
    logEvent('info', `[GC NAME] "${cleanName || 'None'}"`);
  });

  socket.on('update_gc_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.gcDelayMs = customMs;
    if (gcJob && gcJob.active) {
      gcJob.delayMs = customMs;
      saveStateToDisk();
      runGcInterval();
    }
    broadcastState();
    logEvent('info', `[GC DELAY] ${customMs}ms`);
  });

  socket.on('stop_gc_loop', () => {
    if (gcJob?.timer) clearInterval(gcJob.timer);
    gcJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '[GC STOP] Stopped.');
  });

  socket.on('start_dm_loop', ({ senderPhone, dmNumbers, targetName, topNameEnabled, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) return logEvent('error', '[ERROR] Upload .txt file first.');
    const sender = getActiveSock(senderPhone);
    if (!sender) return logEvent('error', '[ERROR] Pair WhatsApp first.');

    const parsedNums = Array.isArray(dmNumbers) ? dmNumbers : parseQuoteList(dmNumbers);
    const cleanNumbers = parsedNums.map(normalizeNum).filter((n) => n.length >= 7);
    if (!cleanNumbers.length) return logEvent('error', '[ERROR] Enter number.');

    const dmJids = cleanNumbers.map((n) => `${n}@s.whatsapp.net`);
    const cleanTargetName = String(targetName || '').trim();
    if (dmJob?.timer) clearInterval(dmJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    dmJob = {
      active: true,
      senderPhone: sender.phone,
      dmJids,
      targetName: cleanTargetName,
      topNameEnabled: Boolean(topNameEnabled),
      delayMs: customMs,
      lineIndex: 0,
      targetIndex: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runDmInterval();
    logEvent('success', `[DM START +${sender.phone}] ${dmJids.length} target(s) | Delay: ${customMs}ms`);
  });

  socket.on('update_dm_target_name', ({ targetName, topNameEnabled }) => {
    const cleanName = String(targetName || '').trim();
    appState.dmTargetName = cleanName;
    if (typeof topNameEnabled === 'boolean') appState.dmTopNameEnabled = topNameEnabled;
    if (dmJob && dmJob.active) {
      dmJob.targetName = cleanName;
      if (typeof topNameEnabled === 'boolean') dmJob.topNameEnabled = topNameEnabled;
      saveStateToDisk();
    }
    broadcastState();
    logEvent('info', `[DM NAME] "${cleanName || 'None'}"`);
  });

  socket.on('update_dm_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.dmDelayMs = customMs;
    if (dmJob && dmJob.active) {
      dmJob.delayMs = customMs;
      saveStateToDisk();
      runDmInterval();
    }
    broadcastState();
    logEvent('info', `[DM DELAY] ${customMs}ms`);
  });

  socket.on('stop_dm_loop', () => {
    if (dmJob?.timer) clearInterval(dmJob.timer);
    dmJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '[DM STOP] Stopped.');
  });
});

restorePersistedSessions();

setInterval(() => {
  const url = process.env.RENDER_EXTERNAL_URL || `http://127.0.0.1:${PORT}`;
  fetch(`${url}/health`).catch(() => {});
}, 5 * 60 * 1000);

server.listen(PORT, () => {
  console.log(`${PANEL_BRAND} running on port ${PORT}`);
});
