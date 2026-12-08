const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { 
    default: makeWASocket, 
    useMultiFileAuthState, 
    fetchLatestBaileysVersion, 
    delay,
    makeCacheableSignalKeyStore,
    DisconnectReason
} = require('@whiskeysockets/baileys');
const { keepAlive } = require('baileys-keep-alive');
const pino = require('pino');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

// ================================================================
//                DEVELOPED BY RAJ MISHRA
// ================================================================

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

const APP_NAME = 'RAJ MISHRA';
const APP_VERSION = '1.0.0';
const START_TIME = Date.now();

// ---------- Global state ----------
let sock = null;
let botActive = false;
let pairingRequested = false;
let keepAliveController = null;

// Task registry
const tasks = new Map();
const MAX_TASK_LOGS = 100;

// ---------- Group Name Lock state ----------
const groupLocks = new Map();
const lockRevertTimers = new Map();
const LOCKS_FILE = './group_locks.json';
const LOCK_REVERT_DELAY_MS = 3000;

// ---------- Helpers ----------
function genTaskId() {
    return `RAJ-${crypto.randomBytes(3).toString('hex').toUpperCase()}`;
}

function fmtUptime(ms) {
    const s = Math.floor(ms / 1000);
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}:${String(sec).padStart(2,'0')}`;
}

function taskUptime(t) {
    let ms = t.activeMs || 0;
    if (t.lastStartedAt) ms += Date.now() - t.lastStartedAt;
    return ms;
}

function serializeTask(t) {
    return {
        id: t.id,
        targetJid: t.targetJid,
        isGroup: t.targetJid.endsWith('@g.us'),
        status: t.status,
        startTime: t.startTime,
        uptimeMs: taskUptime(t),
        sentCount: t.sentCount,
        roundCount: t.roundCount,
        totalMessages: t.messages.length,
        currentIndex: t.currentIndex,
        mentions: Array.isArray(t.mentions) ? [...t.mentions] : [],
        mentionCount: (t.mentions || []).length
    };
}

// ---------- Logging ----------
function emitLog(msg, type = 'info') {
    io.emit('log', { message: msg, type, ts: Date.now() });
}

function taskLog(task, msg, type = 'info') {
    const entry = { message: msg, type, ts: Date.now() };
    task.logs.push(entry);
    if (task.logs.length > MAX_TASK_LOGS) task.logs.shift();
    io.emit('taskLogBroadcast', { taskId: task.id, ...entry });
}

// ================================================================
//                Group Lock persistence
// ================================================================
function loadLocks() {
    try {
        if (fs.existsSync(LOCKS_FILE)) {
            const raw = fs.readFileSync(LOCKS_FILE, 'utf8');
            const data = JSON.parse(raw);
            for (const [jid, val] of Object.entries(data)) {
                if (val && typeof val.name === 'string') groupLocks.set(jid, val);
            }
            if (groupLocks.size) emitLog(`[LOCK] Loaded ${groupLocks.size} group lock(s)`, 'info');
        }
    } catch (e) {
        emitLog(`[LOCK LOAD FAIL] ${e.message}`, 'error');
    }
}

function saveLocks() {
    try {
        const obj = {};
        for (const [jid, val] of groupLocks.entries()) obj[jid] = val;
        fs.writeFileSync(LOCKS_FILE, JSON.stringify(obj, null, 2));
    } catch (e) {
        emitLog(`[LOCK SAVE FAIL] ${e.message}`, 'error');
    }
}

function serializeLocks() {
    return [...groupLocks.entries()].map(([jid, v]) => ({
        jid, name: v.name, lockedAt: v.lockedAt
    }));
}

function clearLockTimers() {
    for (const t of lockRevertTimers.values()) clearTimeout(t);
    lockRevertTimers.clear();
}

loadLocks();

// ================================================================
//                Session Backup
// ================================================================
function backupSession() {
    const src = './session';
    if (!fs.existsSync(src)) return;
    const backupDir = './session_backups';
    if (!fs.existsSync(backupDir)) fs.mkdirSync(backupDir, { recursive: true });
    try {
        const dst = path.join(backupDir, `session_${Date.now()}`);
        fs.cpSync(src, dst, { recursive: true });
        emitLog(`[BACKUP] Session backed up`, 'info');
        const backups = fs.readdirSync(backupDir).sort();
        while (backups.length > 3) {
            const old = backups.shift();
            fs.rmSync(path.join(backupDir, old), { recursive: true, force: true });
        }
    } catch (err) {
        emitLog(`[BACKUP FAIL] ${err.message}`, 'error');
    }
}
setInterval(backupSession, 6 * 60 * 60 * 1000);
setTimeout(backupSession, 60 * 1000);

// ================================================================
//                WhatsApp Bot Logic (Stable)
// ================================================================
async function startBot(phoneNumber, socketId, autoRetry = true) {
    if (sock) {
        io.to(socketId).emit('log', { message: 'Bot already connected.', type: 'warn', ts: Date.now() });
        io.to(socketId).emit('botStatus', { connected: true });
        return;
    }
    botActive = true;

    const sessionDir = './session';
    if (!fs.existsSync(sessionDir)) fs.mkdirSync(sessionDir, { recursive: true });

    const { state, saveCreds } = await useMultiFileAuthState(sessionDir);
    const { version } = await fetchLatestBaileysVersion();

    const logger = pino({ level: 'silent' });

    // ✅ Production recommended: cache Signal keys in memory
    const sockConfig = {
        version,
        logger,
        printQRInTerminal: false,
        auth: {
            creds: state.creds,
            keys: makeCacheableSignalKeyStore(state.keys, logger),
        },
        browser: ["Ubuntu", "Chrome", "20.0.0"]
    };

    sock = makeWASocket(sockConfig);
    pairingRequested = false;

    // ✅ Keep-alive: auto reconnect + heartbeat
    if (keepAliveController) {
        try { keepAliveController.stop(); } catch (e) {}
        keepAliveController = null;
    }
    keepAliveController = keepAlive(sock, {
        reconnectFactory: async () => {
            return makeWASocket(sockConfig);
        },
        heartbeat: { enabled: true, intervalMs: 30000 },
        logger: { info: () => {}, warn: () => {}, error: () => {} }
    });

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect } = update;

        if (connection === 'connecting' && !sock.authState.creds.registered && !pairingRequested) {
            pairingRequested = true;
            await delay(4000);
            try {
                let code = await sock.requestPairingCode(phoneNumber);
                code = code?.match(/.{1,4}/g)?.join("-") || code;
                emitLog(`[+] PAIRING CODE: ${code}`, 'success');
                io.to(socketId).emit('pairingCode', code);
            } catch (error) {
                emitLog(`[-] Pairing Code Failed: ${error.message || error}`, 'error');
                botActive = false;
                sock = null;
                io.emit('botStatus', { connected: false });
            }
        }

        if (connection === 'close') {
            clearLockTimers();
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            // Keep-alive handles reconnect automatically; we only handle loggedOut
            if (statusCode === DisconnectReason.loggedOut || statusCode === 401) {
                emitLog('[-] Session expired/logged out. Delete "session" folder and reconnect.', 'error');
                sock = null;
                botActive = false;
                if (keepAliveController) { try { keepAliveController.stop(); } catch (e) {} keepAliveController = null; }
                io.emit('botStatus', { connected: false });
            }
        } else if (connection === 'open') {
            emitLog('[SUCCESS] WhatsApp Connected! 🎉', 'success');
            io.emit('botStatus', { connected: true });
            io.emit('lockList', serializeLocks());
        }
    });

    sock.ev.on('creds.update', saveCreds);

    // ---------- Group Name Lock ----------
    sock.ev.on('groups.update', async (updates) => {
        for (const u of (updates || [])) {
            if (!u || !u.id || u.subject === undefined) continue;
            const lock = groupLocks.get(u.id);
            if (!lock) continue;
            if (u.subject === lock.name) continue;

            emitLog(`[LOCK] Name change detected in ${u.id}: "${u.subject}" → reverting to "${lock.name}"`, 'warn');
            io.emit('lockTriggered', {
                jid: u.id, attempted: u.subject, expected: lock.name, ts: Date.now()
            });

            if (lockRevertTimers.has(u.id)) clearTimeout(lockRevertTimers.get(u.id));
            const timer = setTimeout(async () => {
                lockRevertTimers.delete(u.id);
                try {
                    if (!sock || !sock.user) return;
                    const meta = await sock.groupMetadata(u.id);
                    if (meta.subject !== lock.name) {
                        await sock.groupUpdateSubject(u.id, lock.name);
                        emitLog(`[LOCK] Reverted ${u.id} → "${lock.name}"`, 'success');
                        io.emit('lockReverted', { jid: u.id, name: lock.name, ts: Date.now() });
                    }
                } catch (err) {
                    emitLog(`[LOCK FAIL] ${err.message || err}`, 'error');
                }
            }, LOCK_REVERT_DELAY_MS);
            lockRevertTimers.set(u.id, timer);
        }
    });
}

// ================================================================
//                Message Loop (resumable + live mentions)
// ================================================================
async function runTaskLoop(task) {
    if (task._loopActive) return;
    task._loopActive = true;
    task.status = 'running';
    if (!task.lastStartedAt) task.lastStartedAt = Date.now();
    io.emit('taskUpdate', serializeTask(task));

    try {
        while (task.loopRunning) {
            if (!sock) {
                let waited = 0;
                while (!sock && task.loopRunning && waited < 60) {
                    await delay(1000);
                    waited++;
                }
                if (!sock) {
                    taskLog(task, 'Bot disconnected. Task paused.', 'warn');
                    task.loopRunning = false;
                    break;
                }
            }
            if (!task.loopRunning) break;

            const total = task.messages.length;

            if (task.currentIndex >= total) {
                task.currentIndex = 0;
                task.roundCount++;
                taskLog(task, `[+] Round ${task.roundCount} started.`, 'info');
            }

            const idx = task.currentIndex;
            const body = `${(task.prefix || '').trim()} ${task.messages[idx]}`.trim();

            const isGroup = task.targetJid.endsWith('@g.us');
            const validMentions = isGroup && Array.isArray(task.mentions)
                ? task.mentions.filter(j => typeof j === 'string' && j.includes('@'))
                : [];
            const mentionPrefix = validMentions
                .map(j => `@${j.split('@')[0]}`)
                .join(' ');
            const fullMessage = mentionPrefix ? `${mentionPrefix} ${body}`.trim() : body;

            const payload = { text: fullMessage };
            if (validMentions.length > 0) payload.mentions = validMentions;

            try {
                await sock.sendMessage(task.targetJid, payload);
                task.sentCount++;
                task.currentIndex = idx + 1;

                const preview = task.messages[idx].length > 100
                    ? task.messages[idx].substring(0, 100) + '…'
                    : task.messages[idx];
                const mInfo = validMentions.length > 0 ? ` [@${validMentions.length}]` : '';
                taskLog(task,
                    `[SUCCESS] #${task.sentCount} | R${task.roundCount} [${idx + 1}/${total}]: ${preview}${mInfo}`,
                    'success');
            } catch (err) {
                taskLog(task,
                    `[ERROR] #${task.sentCount + 1} | Failed: ${err.message || err}`,
                    'error');
            }

            if (task.sentCount % 5 === 0) io.emit('taskUpdate', serializeTask(task));

            const waitEnd = Date.now() + task.delayMs;
            while (task.loopRunning && Date.now() < waitEnd) {
                await delay(Math.min(200, Math.max(50, waitEnd - Date.now())));
            }
        }
    } finally {
        if (task.lastStartedAt) {
            task.activeMs = (task.activeMs || 0) + (Date.now() - task.lastStartedAt);
            task.lastStartedAt = null;
        }
        if (task.status === 'running') task.status = 'paused';
        task._loopActive = false;
        io.emit('taskUpdate', serializeTask(task));
        taskLog(task,
            `Task paused at msg ${task.currentIndex}/${task.messages.length}. Uptime: ${fmtUptime(taskUptime(task))}`,
            'warn');
    }
}

// ================================================================
//                Health + static routes
// ================================================================
function buildHealthData() {
    const mem = process.memoryUsage();
    const active = [...tasks.values()].filter(t => t.status === 'running').length;
    return {
        app: APP_NAME, version: APP_VERSION, status: 'ok',
        message: 'Bot is alive ✅',
        uptimeSec: Math.floor(process.uptime()),
        uptimeHuman: fmtUptime(Date.now() - START_TIME),
        memoryMB: Math.round(mem.rss / 1024 / 1024),
        heapUsedMB: Math.round(mem.heapUsed / 1024 / 1024),
        botConnected: !!(sock && sock.user),
        activeTasks: active, totalTasks: tasks.size,
        lockedGroups: groupLocks.size,
        serverTime: new Date().toISOString()
    };
}
app.get('/health', (req, res) => res.status(200).json(buildHealthData()));
app.head('/health', (req, res) => res.status(200).end());
app.get('/', (req, res) => res.status(200).send('RAJ MISHRA Bot is running ✅'));
app.head('/', (req, res) => res.status(200).end());
app.head('/index.html', (req, res) => res.status(200).end());
app.head('*', (req, res) => res.status(200).end());

// ================================================================
//                Graceful shutdown
// ================================================================
process.on('SIGINT', async () => {
    for (const t of tasks.values()) t.loopRunning = false;
    clearLockTimers();
    backupSession();
    if (keepAliveController) { try { keepAliveController.stop(); } catch (e) {} }
    if (sock) { try { sock.end(undefined); } catch (e) {} }
    await delay(500);
    process.exit(0);
});
process.on('SIGTERM', () => process.emit('SIGINT'));
process.on('uncaughtException', (err) => emitLog(`[FATAL] ${err.message}`, 'error'));
process.on('unhandledRejection', (reason) => emitLog(`[FATAL REJECTION] ${reason}`, 'error'));

// ================================================================
//                Socket.IO Events
// ================================================================
io.on('connection', (socket) => {
    socket.emit('botStatus', { connected: !!(sock && sock.user) });
    socket.emit('taskList', [...tasks.values()].map(serializeTask));
    socket.emit('lockList', serializeLocks());

    socket.on('connectBot', async (data) => {
        const phoneNumber = (data.phoneNumber || '').replace(/[^0-9]/g, '');
        if (!phoneNumber) {
            socket.emit('log', { message: 'Phone number required.', type: 'error', ts: Date.now() });
            return;
        }
        await startBot(phoneNumber, socket.id);
    });

    socket.on('getGroups', async () => {
        if (!sock) {
            socket.emit('log', { message: 'Pehle connect karo.', type: 'warn', ts: Date.now() });
            return;
        }
        try {
            const groups = await sock.groupFetchAllParticipating();
            const list = Object.values(groups).map(g => ({ id: g.id, subject: g.subject }));
            socket.emit('groupList', list);
            socket.emit('log', { message: `Fetched ${list.length} groups.`, type: 'success', ts: Date.now() });
        } catch (err) {
            socket.emit('log', { message: `Group fetch error: ${err.message || err}`, type: 'error', ts: Date.now() });
        }
    });

    socket.on('getGroupMembers', async (data, ack) => {
        const jid = data?.groupJid;
        if (!jid) {
            if (typeof ack === 'function') ack({ error: 'Group JID required' });
            else socket.emit('log', { message: 'Group JID required.', type: 'error', ts: Date.now() });
            return;
        }
        if (!sock) {
            if (typeof ack === 'function') ack({ error: 'Bot not connected' });
            else socket.emit('log', { message: 'Pehle bot connect karo.', type: 'error', ts: Date.now() });
            return;
        }
        try {
            const meta = await sock.groupMetadata(jid);
            const members = (meta.participants || []).map(p => {
                const id = p.id || '';
                const phoneJid = p.phoneNumber || (id.endsWith('@s.whatsapp.net') ? id : '');
                const number = phoneJid ? phoneJid.split('@')[0] : (id.split('@')[0] || '');
                return {
                    jid: id,
                    number,
                    name: p.notify || p.name || '',
                    admin: p.admin || null
                };
            });
            const result = { groupJid: jid, groupSubject: meta.subject || '', members };
            if (typeof ack === 'function') ack(result);
            else socket.emit('groupMembers', result);
            if (typeof ack !== 'function') {
                socket.emit('log', {
                    message: `Fetched ${members.length} members from "${meta.subject || jid}"`,
                    type: 'success', ts: Date.now()
                });
            }
        } catch (err) {
            if (typeof ack === 'function') ack({ error: err.message || String(err) });
            else socket.emit('log', { message: `Member fetch error: ${err.message || err}`, type: 'error', ts: Date.now() });
        }
    });

    // ---------- Group name lock ----------
    socket.on('lockGroupName', async (data) => {
        const jid = data?.groupJid || data?.jid;
        if (!jid) { socket.emit('log', { message: 'Group JID required.', type: 'error', ts: Date.now() }); return; }
        if (!sock) { socket.emit('log', { message: 'Pehle bot connect karo.', type: 'error', ts: Date.now() }); return; }
        try {
            let name = (data?.name || '').trim();
            if (!name) {
                const meta = await sock.groupMetadata(jid);
                name = meta.subject;
            }
            groupLocks.set(jid, { name, lockedAt: Date.now() });
            saveLocks();
            socket.emit('log', { message: `[LOCK] Group name locked: "${name}"`, type: 'success', ts: Date.now() });
            io.emit('lockList', serializeLocks());
            io.emit('lockAdded', { jid, name, ts: Date.now() });
        } catch (e) {
            socket.emit('log', { message: `Lock failed: ${e.message || e}`, type: 'error', ts: Date.now() });
        }
    });

    socket.on('unlockGroupName', (data) => {
        const jid = data?.groupJid || data?.jid;
        if (!jid) { socket.emit('log', { message: 'Group JID required.', type: 'error', ts: Date.now() }); return; }
        if (groupLocks.delete(jid)) {
            if (lockRevertTimers.has(jid)) { clearTimeout(lockRevertTimers.get(jid)); lockRevertTimers.delete(jid); }
            saveLocks();
            socket.emit('log', { message: `[LOCK] Group unlocked.`, type: 'info', ts: Date.now() });
            io.emit('lockList', serializeLocks());
            io.emit('lockRemoved', { jid, ts: Date.now() });
        } else {
            socket.emit('log', { message: `Group was not locked.`, type: 'warn', ts: Date.now() });
        }
    });

    socket.on('getGroupLocks', () => socket.emit('lockList', serializeLocks()));

    // ---------- Task lifecycle ----------
    socket.on('startTask', async (data) => {
        if (!sock) { socket.emit('log', { message: 'Pehle bot connect karo.', type: 'error', ts: Date.now() }); return; }
        const { targetJid, messages, prefix, delay: delaySec, mentions } = data;
        if (!targetJid || !messages?.length) {
            socket.emit('log', { message: 'Target/messages missing.', type: 'error', ts: Date.now() });
            return;
        }
        const mentionList = Array.isArray(mentions)
            ? mentions.filter(m => typeof m === 'string' && m.includes('@'))
            : [];
        if (mentionList.length > 50 && targetJid.endsWith('@g.us')) {
            socket.emit('log', {
                message: `⚠️ ${mentionList.length} mentions selected — WhatsApp may flag mass mentions.`,
                type: 'warn', ts: Date.now()
            });
        }
        const taskId = genTaskId();
        const delayMs = (parseInt(delaySec) || 5) * 1000;

        const task = {
            id: taskId, targetJid, messages: [...messages],
            prefix: prefix || '', delayMs,
            mentions: mentionList,
            status: 'running', startTime: Date.now(),
            activeMs: 0, lastStartedAt: Date.now(),
            sentCount: 0, roundCount: 1, currentIndex: 0,
            loopRunning: true, _loopActive: false, logs: []
        };
        tasks.set(taskId, task);
        emitLog(`Task ${taskId} created → ${targetJid}${mentionList.length ? ` (@${mentionList.length} mentions)` : ''}`, 'success');
        socket.emit('taskCreated', serializeTask(task));
        io.emit('taskList', [...tasks.values()].map(serializeTask));
        runTaskLoop(task);
    });

    socket.on('stopTask', (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('log', { message: `Task not found.`, type: 'error', ts: Date.now() }); return; }
        if (!task.loopRunning) {
            socket.emit('log', { message: `Task already paused.`, type: 'warn', ts: Date.now() });
            return;
        }
        task.loopRunning = false;
        taskLog(task, 'Pause requested by user.', 'warn');
    });

    socket.on('resumeTask', async (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('log', { message: `Task not found.`, type: 'error', ts: Date.now() }); return; }
        if (task.loopRunning) { socket.emit('log', { message: `Task is already running.`, type: 'warn', ts: Date.now() }); return; }
        if (!sock) { socket.emit('log', { message: 'Pehle bot connect karo.', type: 'error', ts: Date.now() }); return; }

        let waited = 0;
        while (task._loopActive && waited < 3000) { await delay(100); waited += 100; }

        task.loopRunning = true;
        task.status = 'running';
        task.lastStartedAt = Date.now();
        taskLog(task, `Resumed from msg ${task.currentIndex}/${task.messages.length}. Uptime continues from ${fmtUptime(task.activeMs || 0)}.`, 'success');
        runTaskLoop(task);
    });

    socket.on('restartTask', async (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('log', { message: `Task not found.`, type: 'error', ts: Date.now() }); return; }
        if (task.loopRunning) { socket.emit('log', { message: `Stop task before restart.`, type: 'warn', ts: Date.now() }); return; }
        if (!sock) { socket.emit('log', { message: 'Pehle bot connect karo.', type: 'error', ts: Date.now() }); return; }

        let waited = 0;
        while (task._loopActive && waited < 3000) { await delay(100); waited += 100; }

        task.sentCount = 0;
        task.roundCount = 1;
        task.currentIndex = 0;
        task.activeMs = 0;
        task.lastStartedAt = Date.now();
        task.loopRunning = true;
        task.status = 'running';
        taskLog(task, `Restarted from beginning (uptime reset).`, 'success');
        io.emit('taskUpdate', serializeTask(task));
        runTaskLoop(task);
    });

    socket.on('deleteTask', (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('log', { message: `Task not found.`, type: 'error', ts: Date.now() }); return; }
        if (task.loopRunning) {
            socket.emit('log', { message: `Stop the task before deleting.`, type: 'warn', ts: Date.now() });
            return;
        }
        const doDelete = () => {
            tasks.delete(data.taskId);
            io.emit('taskList', [...tasks.values()].map(serializeTask));
            socket.emit('log', { message: `Task ${data.taskId} deleted.`, type: 'info', ts: Date.now() });
        };
        if (task._loopActive) setTimeout(doDelete, 500);
        else doDelete();
    });

    socket.on('updateTaskMentions', (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('log', { message: `Task not found.`, type: 'error', ts: Date.now() }); return; }
        if (!task.targetJid.endsWith('@g.us')) {
            socket.emit('log', { message: `Mentions only apply to groups.`, type: 'warn', ts: Date.now() });
            return;
        }
        const newMentions = Array.isArray(data.mentions)
            ? data.mentions.filter(m => typeof m === 'string' && m.includes('@'))
            : [];
        task.mentions = newMentions;
        taskLog(task, `Mentions updated: ${newMentions.length} people (applies from next message).`, 'info');
        io.emit('taskUpdate', serializeTask(task));
        socket.emit('taskMentionsUpdated', { taskId: task.id, mentionCount: newMentions.length });
    });

    socket.on('getTaskInfo', (data) => {
        const task = tasks.get(data?.taskId);
        if (!task) { socket.emit('taskInfo', { error: 'Not found', taskId: data?.taskId }); return; }
        socket.emit('taskInfo', {
            ...serializeTask(task),
            uptimeHuman: fmtUptime(taskUptime(task)),
            logs: task.logs
        });
    });

    socket.on('getTasks', () => socket.emit('taskList', [...tasks.values()].map(serializeTask)));

    socket.on('stopBot', () => {
        for (const t of tasks.values()) t.loopRunning = false;
        clearLockTimers();
        if (keepAliveController) { try { keepAliveController.stop(); } catch (e) {} keepAliveController = null; }
        try { if (sock) sock.end(undefined); } catch (e) {}
        sock = null;
        botActive = false;
        emitLog('Bot stopped by user.', 'warn');
        io.emit('botStatus', { connected: false });
    });

    socket.on('disconnect', () => {});
});

// ================================================================
//                Start
// ================================================================
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {});
