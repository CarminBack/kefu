const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const fs = require('fs');
const https = require('https');
const crypto = require('crypto');
const TelegramBot = require('node-telegram-bot-api');
let webpushModule = null;

async function getWebPush() {
    if (!webpushModule) {
        const mod = await import('web-push');
        webpushModule = mod.default || mod;
    }
    return webpushModule;
}

// --- Configuration ---
const TELEGRAM_TOKEN = process.env.TELEGRAM_TOKEN;
const ADMIN_CHAT_ID = process.env.ADMIN_CHAT_ID;
const DISABLE_TELEGRAM = process.env.DISABLE_TELEGRAM === '1';
const DISABLE_WEBPUSH = process.env.DISABLE_WEBPUSH === '1';
const TG_MOCK_LOG = process.env.TG_MOCK_LOG || '';
const PUSH_MOCK_LOG = process.env.PUSH_MOCK_LOG || '';
const VAPID_SUBJECT = process.env.VAPID_SUBJECT || 'mailto:support@kefu.mewinyou.shop';
const TG_ALERT_DELAY_MS = Math.max(100, Number(process.env.TG_ALERT_DELAY_MS || 180000));
const ADMIN_PUSH_GRACE_MS = Math.max(100, Number(process.env.ADMIN_PUSH_GRACE_MS || 5000));
const ADMIN_ACTIVE_IDLE_MS = Math.max(5000, Number(process.env.ADMIN_ACTIVE_IDLE_MS || 180000));
const DEFAULT_PUBLIC_BASE_URL = process.env.PUBLIC_BASE_URL || 'https://kefu.mewinyou.shop';
const PORT = Number(process.env.PORT || 19999);
let vapidPublicKey = '';
let vapidPrivateKey = '';

if (!DISABLE_TELEGRAM && (!TELEGRAM_TOKEN || !ADMIN_CHAT_ID)) {
    throw new Error('TELEGRAM_TOKEN and ADMIN_CHAT_ID environment variables are required.');
}

const ADMIN_USERNAME = process.env.ADMIN_USERNAME;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD;

if (!ADMIN_USERNAME || !ADMIN_PASSWORD) {
    throw new Error('ADMIN_USERNAME and ADMIN_PASSWORD environment variables are required.');
}

const bot = DISABLE_TELEGRAM
    ? null
    : new TelegramBot(TELEGRAM_TOKEN, { polling: true });

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UPLOAD_DIR = path.join(DATA_DIR, 'uploads');
const MAX_IMAGE_BYTES = 8 * 1024 * 1024;
const IMAGE_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
const IMAGE_TYPES = {
    'image/jpeg': 'jpg',
    'image/png': 'png',
    'image/gif': 'gif',
    'image/webp': 'webp'
};
const VALID_STATUSES = ['open', 'pending', 'resolved', 'closed'];
const ADMIN_COOKIE = 'support_admin_session';
const ADMIN_SESSION_TTL_MS = 1000 * 60 * 60 * 24 * 30;
const adminSessions = new Map();

fs.mkdirSync(UPLOAD_DIR, { recursive: true });
cleanupExpiredUploads();
setInterval(cleanupExpiredUploads, 6 * 60 * 60 * 1000);

// --- Error Logging Setup ---
const originalConsoleError = console.error.bind(console);
console.error = (...args) => {
    originalConsoleError(...args);
    try {
        const line = `${new Date().toISOString()}: ${args.map(a => (a instanceof Error ? a.stack || a.message : String(a))).join(' ')}\n`;
        fs.appendFileSync(path.join(DATA_DIR, 'error.log'), line);
    } catch {}
};

// --- SQLite Helpers ---
const dbPath = path.join(DATA_DIR, 'chat.db');
const db = new sqlite3.Database(dbPath, (err) => {
    if (err) console.error('Error opening database:', err);
});

function dbRun(sql, params = []) {
    return new Promise((resolve, reject) => {
        db.run(sql, params, function (err) {
            if (err) return reject(err);
            resolve({ lastID: this.lastID, changes: this.changes });
        });
    });
}

function dbGet(sql, params = []) {
    return new Promise((resolve, reject) => {
        db.get(sql, params, (err, row) => {
            if (err) return reject(err);
            resolve(row || null);
        });
    });
}

function dbAll(sql, params = []) {
    return new Promise((resolve, reject) => {
        db.all(sql, params, (err, rows) => {
            if (err) return reject(err);
            resolve(rows || []);
        });
    });
}

// Serialize student number / migration mutations to avoid duplicate numbers under concurrency.
let studentNumberQueue = Promise.resolve();
function withStudentLock(task) {
    const run = studentNumberQueue.then(task, task);
    studentNumberQueue = run.catch(() => {});
    return run;
}

function parseStudentNumberFromName(name) {
    const match = /^学员(\d+)$/.exec(String(name || '').trim());
    return match ? Number(match[1]) : null;
}

function formatStudentName(num) {
    return `学员${num}`;
}

function toIsoTimestamp(value) {
    if (!value) return null;
    if (value instanceof Date) return isNaN(value.getTime()) ? null : value.toISOString();
    const str = String(value).trim();
    if (!str) return null;
    if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$/.test(str)) {
        return `${str.replace(' ', 'T')}Z`;
    }
    const date = new Date(str);
    return isNaN(date.getTime()) ? str : date.toISOString();
}

function parseTags(raw) {
    if (Array.isArray(raw)) {
        return [...new Set(raw.map(t => String(t || '').trim()).filter(Boolean))].slice(0, 20);
    }
    try {
        const parsed = JSON.parse(raw || '[]');
        if (Array.isArray(parsed)) {
            return [...new Set(parsed.map(t => String(t || '').trim()).filter(Boolean))].slice(0, 20);
        }
    } catch {}
    return [];
}

async function getTableColumns(tableName) {
    const rows = await dbAll(`PRAGMA table_info(${tableName})`);
    return new Set(rows.map(r => r.name));
}

async function migrateDatabase() {
    await dbRun(`PRAGMA busy_timeout = 5000`);

    await dbRun(`CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        email TEXT NOT NULL,
        sender TEXT NOT NULL,
        content TEXT NOT NULL,
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
        tg_message_id TEXT,
        is_read INTEGER DEFAULT 0,
        tg_alert_sent INTEGER DEFAULT 0
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS conversation_keys (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        secret TEXT NOT NULL UNIQUE,
        conversation_id TEXT NOT NULL UNIQUE,
        student_number INTEGER,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        used_at DATETIME,
        revoked INTEGER DEFAULT 0
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS conversation_meta (
        email TEXT PRIMARY KEY,
        student_number INTEGER,
        display_name TEXT,
        status TEXT NOT NULL DEFAULT 'open',
        tags TEXT NOT NULL DEFAULT '[]',
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS sequences (
        name TEXT PRIMARY KEY,
        value INTEGER NOT NULL
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS app_settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS push_subscriptions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        role TEXT NOT NULL,
        email TEXT,
        endpoint TEXT NOT NULL UNIQUE,
        p256dh TEXT NOT NULL,
        auth TEXT NOT NULL,
        user_agent TEXT,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )`);

    await dbRun(`CREATE TABLE IF NOT EXISTS admin_sessions (
        token TEXT PRIMARY KEY,
        username TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )`);

    // 1. Safe column additions for existing tables
    const msgCols = await getTableColumns('messages');
    let addedTgAlertSent = false;
    if (!msgCols.has('tg_alert_sent')) {
        await dbRun(`ALTER TABLE messages ADD COLUMN tg_alert_sent INTEGER DEFAULT 0`);
        addedTgAlertSent = true;
    }
    if (addedTgAlertSent) {
        // Prevent historical unread messages from flooding Telegram on first boot after migration.
        await dbRun(`UPDATE messages SET tg_alert_sent = 1 WHERE IFNULL(tg_alert_sent, 0) = 0`);
    }

    const keyCols = await getTableColumns('conversation_keys');
    if (!keyCols.has('student_number')) {
        await dbRun(`ALTER TABLE conversation_keys ADD COLUMN student_number INTEGER`);
    }

    const metaCols = await getTableColumns('conversation_meta');
    if (!metaCols.has('student_number')) {
        await dbRun(`ALTER TABLE conversation_meta ADD COLUMN student_number INTEGER`);
    }
    if (!metaCols.has('display_name')) {
        await dbRun(`ALTER TABLE conversation_meta ADD COLUMN display_name TEXT`);
    }
    if (!metaCols.has('remark')) {
        await dbRun(`ALTER TABLE conversation_meta ADD COLUMN remark TEXT DEFAULT ''`);
    }
    if (!metaCols.has('created_at')) {
        await dbRun(`ALTER TABLE conversation_meta ADD COLUMN created_at DATETIME`);
        await dbRun(`UPDATE conversation_meta SET created_at = COALESCE(updated_at, CURRENT_TIMESTAMP) WHERE created_at IS NULL`);
    }
    if (!metaCols.has('updated_at')) {
        await dbRun(`ALTER TABLE conversation_meta ADD COLUMN updated_at DATETIME`);
        await dbRun(`UPDATE conversation_meta SET updated_at = COALESCE(created_at, CURRENT_TIMESTAMP) WHERE updated_at IS NULL`);
    }

    // 2. Backfill existing conversation_meta rows that might have display_name without student_number
    const existingMetaRows = await dbAll(`SELECT email, student_number, display_name, created_at, updated_at FROM conversation_meta`);
    for (const row of existingMetaRows) {
        let num = Number(row.student_number) || parseStudentNumberFromName(row.display_name);
        if (num && (!row.student_number || !row.display_name)) {
            await dbRun(
                `UPDATE conversation_meta SET student_number = ?, display_name = ? WHERE email = ?`,
                [num, formatStudentName(num), row.email]
            );
            await dbRun(
                `UPDATE conversation_keys SET student_number = COALESCE(student_number, ?) WHERE conversation_id = ?`,
                [num, row.email]
            );
        }
    }

    // 3. Determine current max student_number across sequences, conversation_keys, conversation_meta
    const seqRow = await dbGet(`SELECT value FROM sequences WHERE name = 'student_number'`);
    const maxKeyRow = await dbGet(`SELECT MAX(student_number) AS max_num FROM conversation_keys`);
    const maxMetaRow = await dbGet(`SELECT MAX(student_number) AS max_num FROM conversation_meta`);
    let maxNum = Math.max(
        Number(seqRow?.value || 0),
        Number(maxKeyRow?.max_num || 0),
        Number(maxMetaRow?.max_num || 0)
    );

    // 4. Backfill any active conversations (those with existing messages) missing from conversation_meta
    const orphanConversations = await dbAll(`
        SELECT
            m.email,
            MIN(m.timestamp) AS first_ts,
            MAX(m.timestamp) AS last_ts,
            ck.id AS key_id,
            ck.student_number AS key_student_number,
            ck.created_at AS key_created_at
        FROM messages m
        LEFT JOIN conversation_meta cm ON cm.email = m.email
        LEFT JOIN conversation_keys ck ON ck.conversation_id = m.email
        WHERE cm.email IS NULL
        GROUP BY m.email
        ORDER BY COALESCE(ck.id, 999999999) ASC, MIN(m.id) ASC
    `);

    for (const conv of orphanConversations) {
        let studentNum = Number(conv.key_student_number || 0);
        if (!studentNum) {
            maxNum += 1;
            studentNum = maxNum;
            if (conv.key_id) {
                await dbRun(
                    `UPDATE conversation_keys SET student_number = ? WHERE id = ?`,
                    [studentNum, conv.key_id]
                );
            }
        }
        const createdAt = conv.key_created_at || conv.first_ts || new Date().toISOString().replace('T', ' ').slice(0, 19);
        const updatedAt = conv.last_ts || createdAt;
        await dbRun(
            `INSERT OR IGNORE INTO conversation_meta (email, student_number, display_name, status, tags, created_at, updated_at)
             VALUES (?, ?, ?, 'open', '[]', ?, ?)`,
            [conv.email, studentNum, formatStudentName(studentNum), createdAt, updatedAt]
        );
    }

    // 5. Ensure every conversation_meta row has a student_number and display_name
    const unnamedMeta = await dbAll(`
        SELECT cm.email, ck.id AS key_id, ck.student_number AS key_student_number
        FROM conversation_meta cm
        LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email
        WHERE cm.student_number IS NULL OR cm.display_name IS NULL OR cm.display_name = ''
        ORDER BY COALESCE(ck.id, 999999999) ASC, cm.rowid ASC
    `);
    for (const row of unnamedMeta) {
        let studentNum = Number(row.key_student_number || 0);
        if (!studentNum) {
            maxNum += 1;
            studentNum = maxNum;
            if (row.key_id) {
                await dbRun(`UPDATE conversation_keys SET student_number = ? WHERE id = ?`, [studentNum, row.key_id]);
            }
        }
        await dbRun(
            `UPDATE conversation_meta SET student_number = ?, display_name = ? WHERE email = ?`,
            [studentNum, formatStudentName(studentNum), row.email]
        );
    }

    // 6. Sync conversation_keys.student_number from conversation_meta where missing
    await dbRun(`
        UPDATE conversation_keys
        SET student_number = (
            SELECT cm.student_number FROM conversation_meta cm
            WHERE cm.email = conversation_keys.conversation_id
        )
        WHERE student_number IS NULL
          AND EXISTS (SELECT 1 FROM conversation_meta cm WHERE cm.email = conversation_keys.conversation_id AND cm.student_number IS NOT NULL)
    `);

    // 7. Persist monotonic sequence value
    await dbRun(
        `INSERT INTO sequences (name, value) VALUES ('student_number', ?)
         ON CONFLICT(name) DO UPDATE SET value = MAX(sequences.value, excluded.value)`,
        [maxNum]
    );

    // 8. Indexes for integrity & performance
    await dbRun(`CREATE UNIQUE INDEX IF NOT EXISTS idx_conversation_keys_student_number ON conversation_keys(student_number) WHERE student_number IS NOT NULL`);
    await dbRun(`CREATE UNIQUE INDEX IF NOT EXISTS idx_conversation_meta_student_number ON conversation_meta(student_number) WHERE student_number IS NOT NULL`);
    await dbRun(`CREATE INDEX IF NOT EXISTS idx_messages_email_id ON messages(email, id)`);
    await dbRun(`CREATE INDEX IF NOT EXISTS idx_messages_unread_alert ON messages(sender, is_read, tg_alert_sent)`);
    await dbRun(`CREATE INDEX IF NOT EXISTS idx_push_subscriptions_role_email ON push_subscriptions(role, email)`);

    // 9. Initialize or load persistent VAPID keys for Web Push
    await initVapidKeys();

    // 10. Restore persisted admin sessions so restarts/pushes never force re-login
    await loadPersistedAdminSessions();
}

async function loadPersistedAdminSessions() {
    const now = Date.now();
    await dbRun(`DELETE FROM admin_sessions WHERE expires_at <= ?`, [now]);
    const rows = await dbAll(`SELECT token, username, expires_at FROM admin_sessions WHERE expires_at > ?`, [now]);
    adminSessions.clear();
    for (const row of rows) {
        adminSessions.set(row.token, { username: row.username, expiresAt: Number(row.expires_at) });
    }
}

async function initVapidKeys() {
    const webpush = await getWebPush();
    let pub = process.env.VAPID_PUBLIC_KEY || '';
    let priv = process.env.VAPID_PRIVATE_KEY || '';
    if (!pub || !priv) {
        const pubRow = await dbGet(`SELECT value FROM app_settings WHERE key = 'vapid_public_key'`);
        const privRow = await dbGet(`SELECT value FROM app_settings WHERE key = 'vapid_private_key'`);
        if (pubRow?.value && privRow?.value) {
            pub = pubRow.value;
            priv = privRow.value;
        } else {
            const generated = webpush.generateVAPIDKeys();
            pub = generated.publicKey;
            priv = generated.privateKey;
            await dbRun(`INSERT INTO app_settings (key, value) VALUES ('vapid_public_key', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, [pub]);
            await dbRun(`INSERT INTO app_settings (key, value) VALUES ('vapid_private_key', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, [priv]);
        }
    }
    vapidPublicKey = pub;
    vapidPrivateKey = priv;
    webpush.setVapidDetails(VAPID_SUBJECT, vapidPublicKey, vapidPrivateKey);
}

function isValidPushSubscription(sub) {
    return Boolean(
        sub &&
        typeof sub.endpoint === 'string' &&
        sub.endpoint.startsWith('https://') &&
        sub.keys &&
        typeof sub.keys.p256dh === 'string' &&
        sub.keys.p256dh.length > 10 &&
        typeof sub.keys.auth === 'string' &&
        sub.keys.auth.length > 6
    );
}

async function savePushSubscription({ role, email = null, subscription, userAgent = '' }) {
    await dbRun(
        `INSERT INTO push_subscriptions (role, email, endpoint, p256dh, auth, user_agent, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
         ON CONFLICT(endpoint) DO UPDATE SET
            role = excluded.role,
            email = excluded.email,
            p256dh = excluded.p256dh,
            auth = excluded.auth,
            user_agent = excluded.user_agent,
            updated_at = CURRENT_TIMESTAMP`,
        [role, email, subscription.endpoint, subscription.keys.p256dh, subscription.keys.auth, String(userAgent || '').slice(0, 240)]
    );
}

async function sendWebPushToTargets(role, email, payload) {
    try {
        const rows = role === 'admin'
            ? await dbAll(`SELECT id, endpoint, p256dh, auth FROM push_subscriptions WHERE role = 'admin'`)
            : await dbAll(`SELECT id, endpoint, p256dh, auth FROM push_subscriptions WHERE role = 'user' AND email = ?`, [email]);

        if (!rows.length) return { sent: 0, total: 0 };

        const body = JSON.stringify(payload);
        let sent = 0;

        await Promise.all(rows.map(async (row) => {
            if (DISABLE_WEBPUSH) {
                sent += 1;
                if (PUSH_MOCK_LOG) {
                    fs.appendFileSync(PUSH_MOCK_LOG, JSON.stringify({
                        role,
                        email,
                        endpoint: row.endpoint,
                        payload,
                        sentAt: new Date().toISOString()
                    }) + '\n');
                }
                return;
            }
            const subscription = {
                endpoint: row.endpoint,
                keys: { p256dh: row.p256dh, auth: row.auth }
            };
            try {
                const webpush = await getWebPush();
                await webpush.sendNotification(subscription, body, { TTL: 86400, urgency: 'high' });
                sent += 1;
            } catch (err) {
                const status = err && (err.statusCode || err.status);
                if (status === 404 || status === 410 || status === 403) {
                    await dbRun(`DELETE FROM push_subscriptions WHERE id = ?`, [row.id]).catch(() => {});
                } else {
                    console.error('Web Push send error:', status || '', err?.message || err);
                }
            }
        }));

        return { sent, total: rows.length };
    } catch (err) {
        console.error('Error dispatching Web Push:', err);
        return { sent: 0, total: 0 };
    }
}

async function notifyAdminPushForMessage(email, userName, content) {
    const preview = summarizeContent(content).slice(0, 120) || '[新消息]';
    await sendWebPushToTargets('admin', null, {
        title: String(userName || email),
        body: preview,
        url: `/carmin?chat=${encodeURIComponent(email)}`,
        tag: `kefu-admin-${email}`,
        role: 'admin',
        email
    });
}

async function notifyUserPushForReply(email, content) {
    const keyRow = await dbGet(`SELECT secret FROM conversation_keys WHERE conversation_id = ?`, [email]);
    const preview = summarizeContent(content).slice(0, 120) || '[新消息]';
    const url = keyRow?.secret ? `/?key=${encodeURIComponent(keyRow.secret)}` : '/';
    await sendWebPushToTargets('user', email, {
        title: '专属客服',
        body: preview,
        url,
        tag: `kefu-user-${email}`,
        role: 'user',
        email
    });
}

async function allocateNextStudentNumberLocked() {
    const seqRow = await dbGet(`SELECT value FROM sequences WHERE name = 'student_number'`);
    const maxKeyRow = await dbGet(`SELECT MAX(student_number) AS max_num FROM conversation_keys`);
    const maxMetaRow = await dbGet(`SELECT MAX(student_number) AS max_num FROM conversation_meta`);
    const nextNum = Math.max(
        Number(seqRow?.value || 0),
        Number(maxKeyRow?.max_num || 0),
        Number(maxMetaRow?.max_num || 0)
    ) + 1;

    await dbRun(
        `INSERT INTO sequences (name, value) VALUES ('student_number', ?)
         ON CONFLICT(name) DO UPDATE SET value = excluded.value`,
        [nextNum]
    );
    return nextNum;
}

// Recreates conversation_meta when a previously deleted user sends a message via their old link,
// restoring their exact original student_number without creating duplicates.
async function ensureConversationMetaForUser(email) {
    const existing = await dbGet(
        `SELECT cm.*, ck.secret FROM conversation_meta cm LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email WHERE cm.email = ?`,
        [email]
    );
    if (existing) {
        return { meta: existing, recreated: false };
    }

    return withStudentLock(async () => {
        const again = await dbGet(
            `SELECT cm.*, ck.secret FROM conversation_meta cm LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email WHERE cm.email = ?`,
            [email]
        );
        if (again) {
            return { meta: again, recreated: false };
        }

        const keyRow = await dbGet(
            `SELECT id, secret, conversation_id, student_number FROM conversation_keys WHERE conversation_id = ?`,
            [email]
        );

        let studentNum = Number(keyRow?.student_number || 0);
        if (!studentNum) {
            studentNum = await allocateNextStudentNumberLocked();
            if (keyRow) {
                await dbRun(`UPDATE conversation_keys SET student_number = ? WHERE id = ?`, [studentNum, keyRow.id]);
            }
        }

        const displayName = formatStudentName(studentNum);
        await dbRun(
            `INSERT INTO conversation_meta (email, student_number, display_name, status, tags, created_at, updated_at)
             VALUES (?, ?, ?, 'open', '[]', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`,
            [email, studentNum, displayName]
        );

        const created = await dbGet(
            `SELECT cm.*, ck.secret FROM conversation_meta cm LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email WHERE cm.email = ?`,
            [email]
        );
        return { meta: created, recreated: true };
    });
}

// --- Connected WebSockets ---
const clients = new Map(); // email -> Set<WebSocket>
const activeConnections = new Set();
const admins = new Set();
const adminPresence = new Map(); // ws -> { activeEmail, visible, focused, lastActiveAt }
const sendingTgAlerts = new Set();

function getAdminViewState(targetEmail) {
    const now = Date.now();
    let anyVisibleApp = false;
    for (const adminWs of admins) {
        if (adminWs.readyState !== WebSocket.OPEN) continue;
        const state = adminPresence.get(adminWs);
        if (!state || !state.visible) continue;
        const idleMs = now - (state.lastActiveAt || 0);
        if (idleMs > ADMIN_ACTIVE_IDLE_MS) continue;
        if (state.activeEmail && state.activeEmail === targetEmail) {
            return 'viewing_chat';
        }
        anyVisibleApp = true;
    }
    return anyVisibleApp ? 'viewing_app' : 'away';
}

function scheduleAdminPushForMessage(messageId, targetEmail, pushTitle, content) {
    const viewState = getAdminViewState(targetEmail);
    if (viewState === 'viewing_chat') {
        // Admin is actively viewing this exact conversation on web; suppress mobile push.
        return;
    }
    if (viewState === 'viewing_app') {
        // Admin has the web dashboard visible (e.g., list or another chat); wait briefly before pushing.
        const timer = setTimeout(async () => {
            try {
                if (getAdminViewState(targetEmail) === 'viewing_chat') return;
                const row = await dbGet(`SELECT is_read FROM messages WHERE id = ?`, [messageId]);
                if (!row || row.is_read) return;
                await notifyAdminPushForMessage(targetEmail, pushTitle, content);
            } catch (err) {
                console.error('Error in delayed admin push:', err);
            }
        }, ADMIN_PUSH_GRACE_MS);
        if (typeof timer.unref === 'function') timer.unref();
        return;
    }
    // No active admin web view -> push immediately to subscribed devices.
    notifyAdminPushForMessage(targetEmail, pushTitle, content);
}

function broadcastToAdmins(payload) {
    const text = typeof payload === 'string' ? payload : JSON.stringify(payload);
    admins.forEach(adminWs => {
        if (adminWs.readyState === WebSocket.OPEN) {
            adminWs.send(text);
        }
    });
}

// --- Express Middleware & Routes ---
function createPcmWavBuffer(tones, sampleRate = 44100) {
    const totalDuration = tones.reduce((max, t) => Math.max(max, t.start + t.dur), 0) + 0.05;
    const numSamples = Math.floor(sampleRate * totalDuration);
    const buf = Buffer.alloc(44 + numSamples * 2);
    buf.write('RIFF', 0);
    buf.writeUInt32LE(36 + numSamples * 2, 4);
    buf.write('WAVE', 8);
    buf.write('fmt ', 12);
    buf.writeUInt32LE(16, 16);
    buf.writeUInt16LE(1, 20);
    buf.writeUInt16LE(1, 22);
    buf.writeUInt32LE(sampleRate, 24);
    buf.writeUInt32LE(sampleRate * 2, 28);
    buf.writeUInt16LE(2, 32);
    buf.writeUInt16LE(16, 34);
    buf.write('data', 36);
    buf.writeUInt32LE(numSamples * 2, 40);

    for (let i = 0; i < numSamples; i++) {
        const t = i / sampleRate;
        let sample = 0;
        for (const tone of tones) {
            if (t >= tone.start && t <= tone.start + tone.dur) {
                const localT = t - tone.start;
                const attack = Math.min(1, localT / 0.008);
                const env = attack * Math.exp(-localT * (tone.decay || 11));
                const harmonic = tone.overtone ? Math.sin(2 * Math.PI * tone.freq * 2 * localT) * tone.overtone : 0;
                sample += (Math.sin(2 * Math.PI * tone.freq * localT) + harmonic) * tone.amp * env;
            }
        }
        const clamped = Math.max(-1, Math.min(1, sample));
        buf.writeInt16LE(Math.round(clamped * 32767), 44 + i * 2);
    }
    return buf;
}

const SOUND_BUFFERS = {
    incoming: createPcmWavBuffer([
        { freq: 880, start: 0, dur: 0.16, amp: 0.52, decay: 10, overtone: 0.25 },
        { freq: 1318.5, start: 0.11, dur: 0.25, amp: 0.55, decay: 8.5, overtone: 0.22 }
    ]),
    outgoing: createPcmWavBuffer([
        { freq: 784, start: 0, dur: 0.095, amp: 0.34, decay: 20, overtone: 0.18 }
    ])
};

app.get('/sounds/:name.wav', (req, res) => {
    const buf = SOUND_BUFFERS[req.params.name];
    if (!buf) return res.status(404).end();
    res.setHeader('Content-Type', 'audio/wav');
    res.setHeader('Content-Length', buf.length);
    res.setHeader('Accept-Ranges', 'bytes');
    res.setHeader('Cache-Control', 'public, max-age=86400');
    res.end(buf);
});

app.get('/favicon.ico', (req, res) => {
    res.type('image/svg+xml');
    res.sendFile(path.join(__dirname, 'public', 'favicon.svg'));
});

function sendHtmlNoCache(res, fileName) {
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.setHeader('Pragma', 'no-cache');
    res.setHeader('Expires', '0');
    res.sendFile(path.join(__dirname, 'public', fileName));
}

app.get('/sw.js', (req, res) => {
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.setHeader('Service-Worker-Allowed', '/');
    res.type('application/javascript');
    res.sendFile(path.join(__dirname, 'public', 'sw.js'));
});

app.get('/', (req, res) => sendHtmlNoCache(res, 'index.html'));
app.get('/index.html', (req, res) => sendHtmlNoCache(res, 'index.html'));
app.get('/admin.html', (req, res) => sendHtmlNoCache(res, 'admin.html'));
// Stable, non-obvious admin URL; keep the legacy page working for old bookmarks.
app.get('/carmin', (req, res) => sendHtmlNoCache(res, 'admin.html'));
app.get('/carmin/', (req, res) => sendHtmlNoCache(res, 'admin.html'));
app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (req, res) => res.json({ ok: true }));

app.use('/uploads', express.static(UPLOAD_DIR));
app.use('/support/uploads', express.static(UPLOAD_DIR));
app.use(express.json());
app.use('/api/upload', express.raw({ type: Object.keys(IMAGE_TYPES), limit: `${MAX_IMAGE_BYTES}b` }));
app.use('/support/api/upload', express.raw({ type: Object.keys(IMAGE_TYPES), limit: `${MAX_IMAGE_BYTES}b` }));
app.use('/api/admin/upload', express.raw({ type: Object.keys(IMAGE_TYPES), limit: `${MAX_IMAGE_BYTES}b` }));
app.use('/support/api/admin/upload', express.raw({ type: Object.keys(IMAGE_TYPES), limit: `${MAX_IMAGE_BYTES}b` }));

function parseCookies(req) {
    return String(req.headers.cookie || '')
        .split(';')
        .map(item => item.trim())
        .filter(Boolean)
        .reduce((cookies, item) => {
            const index = item.indexOf('=');
            if (index === -1) return cookies;
            cookies[decodeURIComponent(item.slice(0, index))] = decodeURIComponent(item.slice(index + 1));
            return cookies;
        }, {});
}

function secureCookieSuffix(req) {
    return req.headers['x-forwarded-proto'] === 'https' || req.socket.encrypted ? '; Secure' : '';
}

function adminCookie(req, token) {
    return `${ADMIN_COOKIE}=${encodeURIComponent(token)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${Math.floor(ADMIN_SESSION_TTL_MS / 1000)}${secureCookieSuffix(req)}`;
}

function clearAdminCookie(req) {
    return `${ADMIN_COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0${secureCookieSuffix(req)}`;
}

function cleanupAdminSessions() {
    const now = Date.now();
    for (const [token, session] of adminSessions.entries()) {
        if (!session || session.expiresAt <= now) {
            adminSessions.delete(token);
            dbRun(`DELETE FROM admin_sessions WHERE token = ?`, [token]).catch(() => {});
        }
    }
}

function getAdminSession(req) {
    cleanupAdminSessions();
    const token = parseCookies(req)[ADMIN_COOKIE];
    if (!token) return null;
    const session = adminSessions.get(token);
    if (!session || session.expiresAt <= Date.now()) {
        adminSessions.delete(token);
        return null;
    }
    return { token, session };
}

function requireAdmin(req, res) {
    if (getAdminSession(req)) return true;
    res.status(401).json({ error: '请先登录客服后台' });
    return false;
}

function safeEqual(left, right) {
    const leftBuffer = Buffer.from(String(left));
    const rightBuffer = Buffer.from(String(right));
    return leftBuffer.length === rightBuffer.length && crypto.timingSafeEqual(leftBuffer, rightBuffer);
}

function normalizeSecret(secret = '') {
    return String(secret).trim().replace(/\s+/g, '').toUpperCase();
}

function createConversationSecret() {
    return crypto.randomBytes(9).toString('base64url').toUpperCase();
}

function createConversationId() {
    return `会话-${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`;
}

function getRequestBaseUrl(req) {
    if (!req) return DEFAULT_PUBLIC_BASE_URL;
    const proto = req.headers['x-forwarded-proto'] || (req.socket && req.socket.encrypted ? 'https' : 'http');
    const host = req.headers.host || 'kefu.mewinyou.shop';
    return `${proto}://${host}`;
}

function buildConversationUrl(baseUrl, secret) {
    if (!secret) return '';
    return `${baseUrl}/?key=${encodeURIComponent(secret)}`;
}

async function validateConversationKey(secret) {
    const normalized = normalizeSecret(secret);
    if (!normalized) return null;
    const row = await dbGet(
        `SELECT id, secret, conversation_id, student_number FROM conversation_keys WHERE secret = ? AND revoked = 0`,
        [normalized]
    );
    if (!row) return null;
    await dbRun(`UPDATE conversation_keys SET used_at = COALESCE(used_at, CURRENT_TIMESTAMP) WHERE secret = ?`, [normalized]);
    return row;
}

function formatUserSummary(row, baseUrl) {
    const studentNumber = Number(row.student_number || 0) || parseStudentNumberFromName(row.display_name) || 0;
    const displayName = row.display_name || (studentNumber ? formatStudentName(studentNumber) : row.email);
    const remark = String(row.remark || '').trim();
    const createdAt = toIsoTimestamp(row.created_at);
    const updatedAt = toIsoTimestamp(row.updated_at);
    const lastMessageAt = toIsoTimestamp(row.last_message_at);
    const lastActive = toIsoTimestamp(row.last_active) || lastMessageAt || createdAt || updatedAt || new Date().toISOString();
    return {
        email: row.email,
        student_number: studentNumber,
        display_name: displayName,
        remark,
        status: VALID_STATUSES.includes(row.status) ? row.status : 'open',
        tags: parseTags(row.tags),
        secret: row.secret || null,
        url: row.secret ? buildConversationUrl(baseUrl, row.secret) : null,
        created_at: createdAt,
        updated_at: updatedAt,
        last_message_at: lastMessageAt,
        last_active: lastActive,
        message_count: Number(row.message_count || 0),
        latest_content: row.latest_content || null,
        latest_sender: row.latest_sender || null,
        unread_count: Number(row.unread_count || 0),
        customer_read: row.customer_read === null || row.customer_read === undefined ? null : Boolean(row.customer_read)
    };
}

function formatLabelWithRemark(displayName, remark, fallback) {
    const cleanRemark = String(remark || '').trim();
    const cleanName = String(displayName || fallback || '').trim();
    if (cleanRemark && cleanName && cleanRemark !== cleanName) {
        return `${cleanRemark} (${cleanName})`;
    }
    return cleanRemark || cleanName || fallback;
}

// --- Auth Endpoints ---
app.post(['/api/admin/login', '/support/api/admin/login'], async (req, res) => {
    const { username = '', password = '' } = req.body || {};
    if (!safeEqual(username, ADMIN_USERNAME) || !safeEqual(password, ADMIN_PASSWORD)) {
        return res.status(401).json({ error: '用户名或密码错误' });
    }

    const token = crypto.randomBytes(32).toString('base64url');
    const expiresAt = Date.now() + ADMIN_SESSION_TTL_MS;
    adminSessions.set(token, { username: ADMIN_USERNAME, expiresAt });
    try {
        await dbRun(
            `INSERT OR REPLACE INTO admin_sessions (token, username, expires_at) VALUES (?, ?, ?)`,
            [token, ADMIN_USERNAME, expiresAt]
        );
    } catch (err) {
        console.error('Failed to persist admin session:', err);
    }
    res.setHeader('Set-Cookie', adminCookie(req, token));
    res.json({ ok: true, username: ADMIN_USERNAME });
});

app.post(['/api/admin/logout', '/support/api/admin/logout'], async (req, res) => {
    const session = getAdminSession(req);
    if (session) {
        adminSessions.delete(session.token);
        await dbRun(`DELETE FROM admin_sessions WHERE token = ?`, [session.token]).catch(() => {});
    }
    res.setHeader('Set-Cookie', clearAdminCookie(req));
    res.json({ ok: true });
});

app.get(['/api/admin/me', '/support/api/admin/me'], (req, res) => {
    const session = getAdminSession(req);
    if (!session) return res.status(401).json({ error: '请先登录客服后台' });
    res.json({ ok: true, username: session.session.username });
});

// --- Conversation Key Generation ---
app.post(['/api/admin/conversation-key', '/support/api/admin/conversation-key'], async (req, res) => {
    if (!requireAdmin(req, res)) return;

    try {
        const baseUrl = getRequestBaseUrl(req);
        const created = await withStudentLock(async () => {
            const secret = createConversationSecret();
            const conversationId = createConversationId();
            const studentNumber = await allocateNextStudentNumberLocked();
            const displayName = formatStudentName(studentNumber);

            await dbRun(
                `INSERT INTO conversation_keys (secret, conversation_id, student_number) VALUES (?, ?, ?)`,
                [secret, conversationId, studentNumber]
            );
            await dbRun(
                `INSERT INTO conversation_meta (email, student_number, display_name, status, tags, created_at, updated_at)
                 VALUES (?, ?, ?, 'open', '[]', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`,
                [conversationId, studentNumber, displayName]
            );

            const row = await dbGet(
                `SELECT cm.*, ck.secret, cm.created_at AS last_active, NULL AS last_message_at, 0 AS message_count,
                        NULL AS latest_content, NULL AS latest_sender, 0 AS unread_count, NULL AS customer_read
                 FROM conversation_meta cm
                 LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email
                 WHERE cm.email = ?`,
                [conversationId]
            );
            return {
                secret,
                conversationId,
                studentNumber,
                displayName,
                url: buildConversationUrl(baseUrl, secret),
                user: formatUserSummary(row, baseUrl)
            };
        });

        broadcastToAdmins({
            type: 'conversation_created',
            user: created.user
        });

        res.json({
            ok: true,
            secret: created.secret,
            conversation_id: created.conversationId,
            student_number: created.studentNumber,
            display_name: created.displayName,
            url: created.url,
            user: created.user
        });
    } catch (err) {
        console.error('Error generating conversation key:', err);
        res.status(500).json({ error: err.message });
    }
});

app.post(['/api/conversation-key/verify', '/support/api/conversation-key/verify'], async (req, res) => {
    try {
        const row = await validateConversationKey(req.body && req.body.secret);
        if (!row) return res.status(401).json({ error: '对话秘钥无效' });
        res.json({
            ok: true,
            conversation_id: row.conversation_id,
            secret: row.secret,
            student_number: row.student_number || null,
            display_name: row.student_number ? formatStudentName(row.student_number) : null
        });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// --- History Endpoints ---
async function historyHandler(req, res, options = {}) {
    try {
        const { email } = req.query;
        if (!email) return res.status(400).json({ error: 'Email required' });

        if (options.requireKey) {
            const row = await validateConversationKey(req.query.key);
            if (!row || row.conversation_id !== email) {
                return res.status(401).json({ error: '对话秘钥无效' });
            }
        }

        const rows = await dbAll(
            `SELECT id, sender, content, timestamp FROM messages WHERE email = ? ORDER BY id ASC`,
            [email]
        );

        if (options.markUserMessagesRead) {
            await dbRun(`UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'user' AND IFNULL(is_read, 0) = 0`, [email]);
        }
        if (options.markAdminMessagesRead) {
            const updated = await dbRun(`UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'admin' AND IFNULL(is_read, 0) = 0`, [email]);
            if (updated.changes > 0) {
                broadcastToAdmins({ type: 'customer_read', email });
            }
        }

        res.json(rows.map(r => ({
            id: r.id,
            sender: r.sender,
            content: r.content,
            timestamp: toIsoTimestamp(r.timestamp)
        })));
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
}

app.get('/api/history', (req, res) => historyHandler(req, res, { requireKey: true, markAdminMessagesRead: true }));
app.get('/support/api/history', (req, res) => historyHandler(req, res, { requireKey: true, markAdminMessagesRead: true }));

app.get(['/api/admin/history', '/support/api/admin/history'], (req, res) => {
    if (!requireAdmin(req, res)) return;
    historyHandler(req, res, { markUserMessagesRead: true });
});

// --- Users / Contacts List ---
async function usersHandler(req, res) {
    try {
        const baseUrl = getRequestBaseUrl(req);
        const rows = await dbAll(`
            SELECT
                cm.email,
                cm.student_number,
                cm.display_name,
                cm.remark,
                cm.status,
                cm.tags,
                cm.created_at,
                cm.updated_at,
                ck.secret,
                COALESCE(MAX(m.timestamp), cm.created_at, cm.updated_at) AS last_active,
                MAX(m.timestamp) AS last_message_at,
                COUNT(m.id) AS message_count,
                (
                    SELECT m2.content FROM messages m2
                    WHERE m2.email = cm.email
                    ORDER BY m2.id DESC
                    LIMIT 1
                ) AS latest_content,
                (
                    SELECT m2.sender FROM messages m2
                    WHERE m2.email = cm.email
                    ORDER BY m2.id DESC
                    LIMIT 1
                ) AS latest_sender,
                (
                    SELECT COUNT(*) FROM messages unread
                    WHERE unread.email = cm.email AND unread.sender = 'user' AND IFNULL(unread.is_read, 0) = 0
                ) AS unread_count,
                (
                    SELECT admin_msg.is_read FROM messages admin_msg
                    WHERE admin_msg.email = cm.email AND admin_msg.sender = 'admin'
                    ORDER BY admin_msg.id DESC
                    LIMIT 1
                ) AS customer_read
            FROM conversation_meta cm
            LEFT JOIN conversation_keys ck ON ck.conversation_id = cm.email
            LEFT JOIN messages m ON m.email = cm.email
            GROUP BY cm.email
            ORDER BY last_active DESC, cm.student_number DESC
        `);

        res.json(rows.map(row => formatUserSummary(row, baseUrl)));
    } catch (err) {
        console.error('Error fetching users:', err);
        res.status(500).json({ error: err.message });
    }
}

app.get(['/api/users', '/support/api/users', '/api/admin/users', '/support/api/admin/users'], (req, res) => {
    if (!requireAdmin(req, res)) return;
    usersHandler(req, res);
});

app.post(['/api/admin/conversation/read', '/support/api/admin/conversation/read'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const { email } = req.query;
    if (!email) return res.status(400).json({ error: 'Email required' });

    try {
        const result = await dbRun(
            `UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'user' AND IFNULL(is_read, 0) = 0`,
            [email]
        );
        broadcastToAdmins({ type: 'conversation_read', email });
        res.json({ ok: true, updated: result.changes || 0 });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.put(['/api/admin/conversation/meta', '/support/api/admin/conversation/meta'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const email = String(req.body?.email || '').trim();
    if (!email) return res.status(400).json({ error: 'Email required' });

    try {
        const existing = await dbGet(`SELECT email, student_number, display_name, remark, status, tags FROM conversation_meta WHERE email = ?`, [email]);
        if (!existing) {
            return res.status(404).json({ error: '会话不存在' });
        }

        const status = req.body.status !== undefined
            ? (VALID_STATUSES.includes(req.body.status) ? req.body.status : existing.status)
            : existing.status;
        const tags = req.body.tags !== undefined
            ? parseTags(req.body.tags)
            : parseTags(existing.tags);
        const remark = req.body.remark !== undefined
            ? String(req.body.remark || '').trim().slice(0, 60)
            : String(existing.remark || '').trim();

        await dbRun(
            `UPDATE conversation_meta SET status = ?, tags = ?, remark = ?, updated_at = CURRENT_TIMESTAMP WHERE email = ?`,
            [status, JSON.stringify(tags), remark, email]
        );

        broadcastToAdmins({ type: 'meta_updated', email, status, tags, remark });
        res.json({ ok: true, email, status, tags, remark });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.delete(['/api/admin/conversation', '/support/api/admin/conversation'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const { email } = req.query;
    if (!email) return res.status(400).json({ error: 'Email required' });

    try {
        // Delete all messages, unread state, status, tags, and user metadata.
        // Keep conversation_keys intact (including student_number and revoked=0) so old links stay valid
        // and restore the original student_number when the user messages again.
        const msgResult = await dbRun(`DELETE FROM messages WHERE email = ?`, [email]);
        const metaResult = await dbRun(`DELETE FROM conversation_meta WHERE email = ?`, [email]);
        await dbRun(`DELETE FROM push_subscriptions WHERE role = 'user' AND email = ?`, [email]);

        broadcastToAdmins({ type: 'conversation_deleted', email });
        res.json({
            ok: true,
            deleted: msgResult.changes || 0,
            metaDeleted: metaResult.changes || 0
        });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// --- Web Push Subscription Endpoints ---
app.get(['/api/push/public-key', '/support/api/push/public-key'], (req, res) => {
    res.json({ ok: true, publicKey: vapidPublicKey });
});

app.post(['/api/admin/push/subscribe', '/support/api/admin/push/subscribe'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const subscription = req.body?.subscription || req.body;
    if (!isValidPushSubscription(subscription)) {
        return res.status(400).json({ error: '无效的推送订阅数据' });
    }
    try {
        await savePushSubscription({
            role: 'admin',
            email: null,
            subscription,
            userAgent: req.headers['user-agent'] || ''
        });
        res.json({ ok: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post(['/api/admin/push/unsubscribe', '/support/api/admin/push/unsubscribe'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const endpoint = String(req.body?.endpoint || '').trim();
    if (!endpoint) return res.status(400).json({ error: 'Endpoint required' });
    try {
        await dbRun(`DELETE FROM push_subscriptions WHERE role = 'admin' AND endpoint = ?`, [endpoint]);
        res.json({ ok: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post(['/api/admin/push/test', '/support/api/admin/push/test'], async (req, res) => {
    if (!requireAdmin(req, res)) return;
    const result = await sendWebPushToTargets('admin', null, {
        title: '客服工作台离线推送已就绪',
        body: '即使切到后台或关闭浏览器，有新消息时也会在这里提醒你。',
        url: '/carmin',
        tag: 'kefu-admin-test',
        role: 'admin',
        forceShow: true
    });
    res.json({ ok: true, ...result });
});

app.post(['/api/push/subscribe', '/support/api/push/subscribe'], async (req, res) => {
    try {
        const secret = req.body?.secret || req.headers['x-conversation-secret'];
        const keyRow = await validateConversationKey(secret);
        if (!keyRow) return res.status(401).json({ error: '对话秘钥无效' });

        const subscription = req.body?.subscription || req.body;
        if (!isValidPushSubscription(subscription)) {
            return res.status(400).json({ error: '无效的推送订阅数据' });
        }

        await savePushSubscription({
            role: 'user',
            email: keyRow.conversation_id,
            subscription,
            userAgent: req.headers['user-agent'] || ''
        });
        res.json({ ok: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post(['/api/push/unsubscribe', '/support/api/push/unsubscribe'], async (req, res) => {
    const endpoint = String(req.body?.endpoint || '').trim();
    if (!endpoint) return res.status(400).json({ error: 'Endpoint required' });
    try {
        await dbRun(`DELETE FROM push_subscriptions WHERE role = 'user' AND endpoint = ?`, [endpoint]);
        res.json({ ok: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// --- Image Upload ---
function uploadHandler(req, res) {
    const mimeType = String(req.headers['content-type'] || '').split(';')[0].toLowerCase();
    const ext = IMAGE_TYPES[mimeType];

    if (!ext) return res.status(415).json({ error: 'Only jpg, png, gif, and webp images are supported.' });
    if (!Buffer.isBuffer(req.body) || req.body.length === 0) return res.status(400).json({ error: 'Image data required.' });

    const fileName = `${Date.now()}-${Math.random().toString(16).slice(2)}.${ext}`;
    const filePath = path.join(UPLOAD_DIR, fileName);

    fs.writeFile(filePath, req.body, (err) => {
        if (err) return res.status(500).json({ error: err.message });
        cleanupExpiredUploads();
        let decodedName = 'image';
        try {
            decodedName = decodeURIComponent(String(req.headers['x-file-name'] || 'image')).slice(0, 120);
        } catch {
            decodedName = String(req.headers['x-file-name'] || 'image').slice(0, 120);
        }
        res.json({
            type: 'image',
            url: `/uploads/${fileName}`,
            name: decodedName,
            mimeType,
            size: req.body.length
        });
    });
}

async function customerUploadHandler(req, res) {
    try {
        const secret = req.headers['x-conversation-secret'] || req.query.key;
        const row = await validateConversationKey(secret);
        if (!row) return res.status(401).json({ error: '对话秘钥无效' });
        uploadHandler(req, res);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
}

app.post(['/api/upload', '/support/api/upload'], customerUploadHandler);
app.post(['/api/admin/upload', '/support/api/admin/upload'], (req, res) => {
    if (!requireAdmin(req, res)) return;
    uploadHandler(req, res);
});

// --- Message Content Helpers ---
function parseMessageContent(content) {
    try {
        const parsed = JSON.parse(content);
        if (parsed && typeof parsed === 'object') {
            if (parsed.type === 'image' && typeof parsed.url === 'string') {
                return {
                    type: 'image',
                    url: parsed.url,
                    name: parsed.name || '图片',
                    replyTo: parsed.replyTo || null
                };
            }
            if (parsed.type === 'text' && typeof parsed.text === 'string') {
                return {
                    type: 'text',
                    text: parsed.text,
                    replyTo: parsed.replyTo || null
                };
            }
        }
    } catch {}
    return { type: 'text', text: String(content || ''), replyTo: null };
}

function summarizeContent(content) {
    const parsed = parseMessageContent(content);
    if (parsed.type === 'image') return '[图片]';
    return parsed.text || '';
}

function formatTelegramText(displayName, email, parsed) {
    const header = displayName && displayName !== email
        ? `✉️ ${displayName} (${email})`
        : `✉️ User: ${email}`;
    const quotePart = parsed.replyTo && parsed.replyTo.preview
        ? `\n> 引用：${parsed.replyTo.preview}`
        : '';
    if (parsed.type === 'image') {
        return `${header}${quotePart}`;
    }
    return `${header}${quotePart}\n\n${parsed.text || ''}`;
}

function downloadTelegramPhoto(fileUrl) {
    return new Promise((resolve, reject) => {
        https.get(fileUrl, (response) => {
            if (response.statusCode !== 200) {
                response.resume();
                reject(new Error(`Telegram file download failed: ${response.statusCode}`));
                return;
            }

            const contentType = String(response.headers['content-type'] || '').split(';')[0].toLowerCase();
            const ext = IMAGE_TYPES[contentType] || 'jpg';
            const chunks = [];
            let total = 0;

            response.on('data', (chunk) => {
                total += chunk.length;
                if (total > MAX_IMAGE_BYTES) {
                    response.destroy(new Error('Telegram image is too large.'));
                    return;
                }
                chunks.push(chunk);
            });

            response.on('end', () => {
                const fileName = `${Date.now()}-${Math.random().toString(16).slice(2)}.${ext}`;
                fs.writeFile(path.join(UPLOAD_DIR, fileName), Buffer.concat(chunks), (err) => {
                    if (err) return reject(err);
                    cleanupExpiredUploads();
                    resolve(`/uploads/${fileName}`);
                });
            });
        }).on('error', reject);
    });
}

function cleanupExpiredUploads() {
    fs.readdir(UPLOAD_DIR, (err, files) => {
        if (err) return;
        const now = Date.now();
        files.forEach(fileName => {
            const filePath = path.join(UPLOAD_DIR, fileName);
            fs.stat(filePath, (statErr, stat) => {
                if (statErr || !stat.isFile()) return;
                if (now - stat.mtimeMs > IMAGE_RETENTION_MS) {
                    fs.unlink(filePath, () => {});
                }
            });
        });
    });
}

// --- Delayed Telegram Alerting (3 minutes unread threshold) ---
async function sendTelegramAlertForMessage(messageId, baseUrl) {
    if (sendingTgAlerts.has(messageId)) return;
    sendingTgAlerts.add(messageId);
    try {
        const row = await dbGet(
            `SELECT m.id, m.email, m.sender, m.content, m.is_read, m.tg_alert_sent, cm.display_name, cm.remark
             FROM messages m
             LEFT JOIN conversation_meta cm ON cm.email = m.email
             WHERE m.id = ?`,
            [messageId]
        );
        if (!row || row.sender !== 'user' || row.is_read || row.tg_alert_sent) {
            return;
        }

        // Atomic claim so a message is never notified twice.
        const claim = await dbRun(
            `UPDATE messages SET tg_alert_sent = 1 WHERE id = ? AND IFNULL(is_read, 0) = 0 AND IFNULL(tg_alert_sent, 0) = 0`,
            [messageId]
        );
        if (!claim.changes) return;

        const parsed = parseMessageContent(row.content);
        const label = formatLabelWithRemark(row.display_name, row.remark, row.email);
        const text = formatTelegramText(label, row.email, parsed);

        if (DISABLE_TELEGRAM) {
            if (TG_MOCK_LOG) {
                fs.appendFileSync(TG_MOCK_LOG, JSON.stringify({
                    messageId: row.id,
                    email: row.email,
                    displayName: row.display_name,
                    text,
                    type: parsed.type,
                    sentAt: new Date().toISOString()
                }) + '\n');
            }
            return;
        }

        const effectiveBase = baseUrl || DEFAULT_PUBLIC_BASE_URL;
        const sentMsg = parsed.type === 'image'
            ? await bot.sendPhoto(ADMIN_CHAT_ID, `${effectiveBase}${parsed.url}`, { caption: text })
            : await bot.sendMessage(ADMIN_CHAT_ID, text);

        if (sentMsg && sentMsg.message_id) {
            await dbRun(`UPDATE messages SET tg_message_id = ? WHERE id = ?`, [String(sentMsg.message_id), messageId]);
        }
    } catch (err) {
        console.error('Error sending delayed Telegram alert:', err);
    } finally {
        sendingTgAlerts.delete(messageId);
    }
}

function scheduleDelayedTelegramAlert(messageId, baseUrl) {
    const timer = setTimeout(() => {
        sendTelegramAlertForMessage(messageId, baseUrl);
    }, TG_ALERT_DELAY_MS);
    if (typeof timer.unref === 'function') timer.unref();
}

async function sweepPendingTelegramAlerts() {
    try {
        const delaySeconds = Math.max(1, Math.floor(TG_ALERT_DELAY_MS / 1000));
        const rows = await dbAll(
            `SELECT id FROM messages
             WHERE sender = 'user'
               AND IFNULL(is_read, 0) = 0
               AND IFNULL(tg_alert_sent, 0) = 0
               AND datetime(timestamp) <= datetime('now', '-' || ? || ' seconds')
             ORDER BY id ASC
             LIMIT 20`,
            [delaySeconds]
        );
        for (const row of rows) {
            await sendTelegramAlertForMessage(row.id, DEFAULT_PUBLIC_BASE_URL);
        }
    } catch (err) {
        console.error('Error sweeping delayed Telegram alerts:', err);
    }
}

// --- Broadcast to Web Users & Admins ---
function broadcastMessage({ id, email, sender, content, timestamp, userMeta = null, recreated = false }) {
    const userPayload = JSON.stringify({
        type: 'message',
        id,
        email,
        sender,
        content,
        timestamp
    });

    if (clients.has(email)) {
        clients.get(email).forEach(clientWs => {
            if (clientWs.readyState === WebSocket.OPEN) {
                clientWs.send(userPayload);
            }
        });
    }

    const adminPayload = JSON.stringify({
        type: 'message',
        id,
        email,
        sender,
        content,
        timestamp,
        userMeta,
        recreated
    });

    broadcastToAdmins(adminPayload);
}

// --- WebSocket Logic ---
wss.on('connection', (ws, req) => {
    let currentEmail = null;
    let isAdmin = false;
    const baseUrl = getRequestBaseUrl(req);
    activeConnections.add(ws);

    ws.on('message', async (rawMessage) => {
        let data;
        try {
            data = JSON.parse(rawMessage);
        } catch {
            return;
        }
        if (!data || typeof data !== 'object') return;
        if (data.type === 'ping') return;

        if (data.type === 'auth') {
            if (data.role === 'admin') {
                if (!getAdminSession(req)) {
                    ws.send(JSON.stringify({ type: 'auth_error', message: '请先登录客服后台' }));
                    ws.close();
                    return;
                }
                isAdmin = true;
                admins.add(ws);
                adminPresence.set(ws, {
                    activeEmail: null,
                    visible: true,
                    focused: true,
                    lastActiveAt: Date.now()
                });
                ws.send(JSON.stringify({ type: 'auth_ok', role: 'admin' }));
            } else if (data.role === 'user') {
                try {
                    const keyRow = await validateConversationKey(data.secret);
                    if (!keyRow) {
                        ws.send(JSON.stringify({ type: 'auth_error', message: '对话秘钥无效' }));
                        ws.close();
                        return;
                    }
                    currentEmail = keyRow.conversation_id;
                    ws.send(JSON.stringify({ type: 'auth_ok', email: currentEmail }));
                    if (!clients.has(currentEmail)) {
                        clients.set(currentEmail, new Set());
                    }
                    clients.get(currentEmail).add(ws);
                } catch (err) {
                    console.error('WS user auth error:', err);
                    ws.send(JSON.stringify({ type: 'auth_error', message: '验证失败' }));
                    ws.close();
                }
            }
        } else if (data.type === 'message') {
            const content = typeof data.content === 'string' ? data.content : '';
            const targetEmail = isAdmin ? data.targetEmail : currentEmail;
            const sender = isAdmin ? 'admin' : 'user';

            if (!targetEmail || !content.trim()) return;

            try {
                if (sender === 'user') {
                    // Auto-recreate deleted user with their original student_number when they message via old link.
                    const { meta, recreated } = await ensureConversationMetaForUser(targetEmail);
                    const readUpdated = await dbRun(
                        `UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'admin' AND IFNULL(is_read, 0) = 0`,
                        [targetEmail]
                    );
                    if (readUpdated.changes > 0) {
                        broadcastToAdmins({ type: 'customer_read', email: targetEmail });
                    }
                    const inserted = await dbRun(
                        `INSERT INTO messages (email, sender, content, is_read, tg_alert_sent) VALUES (?, 'user', ?, 0, 0)`,
                        [targetEmail, content]
                    );
                    await dbRun(`UPDATE conversation_meta SET updated_at = CURRENT_TIMESTAMP WHERE email = ?`, [targetEmail]);
                    const savedRow = await dbGet(`SELECT id, timestamp FROM messages WHERE id = ?`, [inserted.lastID]);
                    const isoTs = toIsoTimestamp(savedRow?.timestamp) || new Date().toISOString();

                    const userMeta = meta ? formatUserSummary({
                        ...meta,
                        last_active: isoTs,
                        last_message_at: isoTs,
                        latest_content: content,
                        latest_sender: 'user'
                    }, baseUrl) : null;

                    broadcastMessage({
                        id: inserted.lastID,
                        email: targetEmail,
                        sender: 'user',
                        content,
                        timestamp: isoTs,
                        userMeta,
                        recreated
                    });

                    // Smart Web Push: suppress if admin is actively viewing this chat on web,
                    // wait brief grace window if web dashboard is visible, or push immediately if away.
                    const pushTitle = (userMeta?.remark || userMeta?.display_name || targetEmail).trim();
                    scheduleAdminPushForMessage(inserted.lastID, targetEmail, pushTitle, content);

                    // Notify Telegram only if unseen for 3 full minutes.
                    scheduleDelayedTelegramAlert(inserted.lastID, baseUrl);
                } else {
                    // Admin reply: ensure conversation exists, mark customer messages read, save & broadcast.
                    await ensureConversationMetaForUser(targetEmail);
                    await dbRun(`UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'user' AND IFNULL(is_read, 0) = 0`, [targetEmail]);
                    const inserted = await dbRun(
                        `INSERT INTO messages (email, sender, content, is_read, tg_alert_sent) VALUES (?, 'admin', ?, 0, 1)`,
                        [targetEmail, content]
                    );
                    await dbRun(`UPDATE conversation_meta SET updated_at = CURRENT_TIMESTAMP WHERE email = ?`, [targetEmail]);
                    const savedRow = await dbGet(`SELECT id, timestamp FROM messages WHERE id = ?`, [inserted.lastID]);
                    const isoTs = toIsoTimestamp(savedRow?.timestamp) || new Date().toISOString();

                    broadcastMessage({
                        id: inserted.lastID,
                        email: targetEmail,
                        sender: 'admin',
                        content,
                        timestamp: isoTs
                    });

                    // Send immediate Web Push to subscribed customer devices.
                    notifyUserPushForReply(targetEmail, content);
                }
            } catch (err) {
                console.error('WS message handling error:', err);
            }
        } else if (data.type === 'admin_presence') {
            if (isAdmin) {
                const idleMs = Math.max(0, Number(data.idleMs || 0));
                adminPresence.set(ws, {
                    activeEmail: data.activeEmail ? String(data.activeEmail) : null,
                    visible: Boolean(data.visible),
                    focused: Boolean(data.focused),
                    lastActiveAt: Date.now() - idleMs
                });
            }
        } else if (data.type === 'read_receipt') {
            if (currentEmail) {
                try {
                    await dbRun(`UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'admin' AND IFNULL(is_read, 0) = 0`, [currentEmail]);
                    broadcastToAdmins({ type: 'customer_read', email: currentEmail });
                } catch (err) {
                    console.error('WS read_receipt error:', err);
                }
            }
        }
    });

    ws.on('close', () => {
        activeConnections.delete(ws);
        if (isAdmin) {
            admins.delete(ws);
            adminPresence.delete(ws);
        } else if (currentEmail && clients.has(currentEmail)) {
            clients.get(currentEmail).delete(ws);
            if (clients.get(currentEmail).size === 0) {
                clients.delete(currentEmail);
            }
        }
    });
});

// --- Telegram Incoming Message Handler (Admin replying via Telegram) ---
if (bot) {
    bot.on('message', async (msg) => {
        if (String(msg.chat.id) !== String(ADMIN_CHAT_ID)) return;

        if (msg.reply_to_message) {
            const replyToId = String(msg.reply_to_message.message_id);
            try {
                const row = await dbGet(`SELECT email FROM messages WHERE tg_message_id = ?`, [replyToId]);
                if (!row || !row.email) {
                    bot.sendMessage(ADMIN_CHAT_ID, '⚠️ 未找到对应的客户会话（可能已被删除）。');
                    return;
                }
                const targetEmail = row.email;
                if (msg.photo && msg.photo.length > 0) {
                    const largestPhoto = msg.photo[msg.photo.length - 1];
                    const caption = msg.caption || '';
                    const fileUrl = await bot.getFileLink(largestPhoto.file_id);
                    const localUrl = await downloadTelegramPhoto(fileUrl);
                    const imageContent = JSON.stringify({
                        type: 'image',
                        url: localUrl,
                        name: caption || '客服图片'
                    });
                    await saveAdminReply(targetEmail, imageContent);
                    return;
                }
                if (msg.text) {
                    await saveAdminReply(targetEmail, msg.text);
                }
            } catch (err) {
                console.error('Error handling TG reply:', err);
            }
        } else if (msg.text && !msg.text.startsWith('/')) {
            bot.sendMessage(ADMIN_CHAT_ID, 'ℹ️ 请直接「回复」转发过来的客户消息，以便系统准确路由到对应学员。');
        }
    });

    bot.onText(/\/start/, (msg) => {
        bot.sendMessage(msg.chat.id, '🤖 客服中继机器人已在线。当学员消息满 3 分钟未在后台查看时，系统会在这里通知你，直接回复该消息即可回传给学员。');
    });
}

async function saveAdminReply(targetEmail, adminReply) {
    await ensureConversationMetaForUser(targetEmail);
    await dbRun(`UPDATE messages SET is_read = 1 WHERE email = ? AND sender = 'user' AND IFNULL(is_read, 0) = 0`, [targetEmail]);
    const inserted = await dbRun(
        `INSERT INTO messages (email, sender, content, is_read, tg_alert_sent) VALUES (?, 'admin', ?, 0, 1)`,
        [targetEmail, adminReply]
    );
    await dbRun(`UPDATE conversation_meta SET updated_at = CURRENT_TIMESTAMP WHERE email = ?`, [targetEmail]);
    const savedRow = await dbGet(`SELECT id, timestamp FROM messages WHERE id = ?`, [inserted.lastID]);
    const isoTs = toIsoTimestamp(savedRow?.timestamp) || new Date().toISOString();

    broadcastMessage({
        id: inserted.lastID,
        email: targetEmail,
        sender: 'admin',
        content: adminReply,
        timestamp: isoTs
    });

    notifyUserPushForReply(targetEmail, adminReply);
}

// --- Boot after Safe Migration ---
migrateDatabase()
    .then(() => {
        const sweepIntervalMs = Math.min(30000, Math.max(500, Math.floor(TG_ALERT_DELAY_MS / 2)));
        const sweeper = setInterval(sweepPendingTelegramAlerts, sweepIntervalMs);
        if (typeof sweeper.unref === 'function') sweeper.unref();

        server.listen(PORT, () => {
            console.log(`Server running on port ${PORT}`);
        });
    })
    .catch((err) => {
        console.error('Database migration failed:', err);
        process.exit(1);
    });
