const express  = require('express');
const http     = require('http');
const path     = require('path');
const { Server }       = require('socket.io');
const { createClient } = require('redis');
const { createAdapter } = require('@socket.io/redis-adapter');

const app    = express();
const server = http.createServer(app);

const PORT      = process.env.PORT      || 3000;
const SERVER_ID = process.env.SERVER_ID || 1;

const ROOMS       = ['general', 'tech', 'random', 'distributed-systems'];
const MAX_HISTORY = 50;

// All 6 nodes — connectRedis() will find whichever one owns our keys
const REDIS_NODES = [
    'redis://redis-node-1:7001',
    'redis://redis-node-2:7002',
    'redis://redis-node-3:7003',
    'redis://redis-node-4:7004',
    'redis://redis-node-5:7005',
    'redis://redis-node-6:7006',
];

// ── In-memory fallback ────────────────────────────────────────────────
let useMemory = false;
const memStore = {};
ROOMS.forEach(r => memStore[r] = []);

let   totalMessages  = 0;
const connectedUsers = {};
const startTime      = Date.now();

// ── Serve frontend ────────────────────────────────────────────────────
app.use(express.static(path.join(__dirname, '../client')));
app.get('/', (req, res) =>
    res.sendFile(path.join(__dirname, '../client/index.html')));

const sleep = ms => new Promise(r => setTimeout(r, ms));

// ── Smart Redis connect: finds correct node for our slot ──────────────
// {chat} keys all hash to slot 4008. We try each node and keep the one
// that actually accepts a WRITE to that slot (no MOVED error).
async function connectSmartRedis(label, retries = 20) {
    for (let attempt = 1; attempt <= retries; attempt++) {
        for (const url of REDIS_NODES) {
            try {
                const client = createClient({
                    url,
                    socket: { reconnectStrategy: r => r > 2 ? new Error('stop') : 300 }
                });
                client.on('error', () => {});
                await client.connect();
                // Test with actual write to {chat} slot — if MOVED, this throws
                await client.set('{chat}:healthcheck', '1', { EX: 10 });
                await client.del('{chat}:healthcheck');
                console.log(`✅ ${label} → ${url} (owns {chat} slot)`);
                return client;
            } catch (e) {
                // MOVED means this node doesn't own our slot, try next
                // Other errors: node not ready yet, try next
            }
        }
        console.warn(`⏳ ${label} attempt ${attempt}/${retries}, retrying in 3s...`);
        await sleep(3000);
    }
    return null;
}

// ── Plain connect for pub/sub (any node works for PUBLISH/SUBSCRIBE) ──
async function connectRedis(label, retries = 20) {
    for (let attempt = 1; attempt <= retries; attempt++) {
        for (const url of REDIS_NODES) {
            try {
                const client = createClient({
                    url,
                    socket: { reconnectStrategy: r => r > 2 ? new Error('stop') : 300 }
                });
                client.on('error', () => {});
                await client.connect();
                await client.ping();
                console.log(`✅ ${label} → ${url}`);
                return client;
            } catch { /* try next */ }
        }
        console.warn(`⏳ ${label} attempt ${attempt}/${retries}, retrying in 3s...`);
        await sleep(3000);
    }
    return null;
}

// ── Key helpers ───────────────────────────────────────────────────────
const roomKey  = room => `{chat}:room:${room}:messages`;
const statsKey = '{chat}:stats:global';

// ── Redis helpers ─────────────────────────────────────────────────────
async function getHistory(store, room) {
    if (useMemory) return memStore[room] || [];
    try {
        const raw = await store.lRange(roomKey(room), 0, -1);
        return raw.map(m => JSON.parse(m));
    } catch (e) {
        console.error('getHistory error:', e.message);
        return [];
    }
}

async function saveMessage(store, room, msg) {
    if (useMemory) {
        memStore[room].push(msg);
        if (memStore[room].length > MAX_HISTORY)
            memStore[room] = memStore[room].slice(-MAX_HISTORY);
    } else {
        try {
            await store.rPush(roomKey(room), JSON.stringify(msg));
            await store.lTrim(roomKey(room), -MAX_HISTORY, -1);
            console.log(`[Server #${SERVER_ID}] 💾 Saved msg to #${room} (key: ${roomKey(room)})`);
        } catch (e) { console.error('saveMessage error:', e.message); }
    }
    totalMessages++;
    if (!useMemory && store) {
        try { await store.hSet(statsKey, { totalMessages, lastUpdated: Date.now() }); }
        catch {}
    }
}

async function updateMessageInRedis(store, room, msgId, newText) {
    try {
        const raw = await store.lRange(roomKey(room), 0, -1);
        for (let i = 0; i < raw.length; i++) {
            const msg = JSON.parse(raw[i]);
            if (msg.id === msgId) {
                msg.text    = newText;
                msg.edited  = true;
                msg.editedAt = new Date().toISOString();
                await store.lSet(roomKey(room), i, JSON.stringify(msg));
                return msg;
            }
        }
    } catch (e) { console.error('updateMessage error:', e.message); }
    return null;
}

async function deleteMessageInRedis(store, room, msgId) {
    try {
        const raw = await store.lRange(roomKey(room), 0, -1);
        for (let i = 0; i < raw.length; i++) {
            const msg = JSON.parse(raw[i]);
            if (msg.id === msgId) {
                // Redis has no direct delete-by-index; set to tombstone then trim
                await store.lSet(roomKey(room), i, '__DELETED__');
                await store.lRem(roomKey(room), 1, '__DELETED__');
                return true;
            }
        }
    } catch (e) { console.error('deleteMessage error:', e.message); }
    return false;
}

function getRoomUsers(room) {
    return Object.values(connectedUsers)
        .filter(u => u.room === room)
        .map(u => ({ username: u.username, color: u.color }));
}

// ── Main ──────────────────────────────────────────────────────────────
async function startServer() {
    console.log(`[Server #${SERVER_ID}] Connecting to Redis...`);

    const pubClient   = await connectRedis('PubClient');
    const subClient   = await connectRedis('SubClient');
    const storeClient = await connectSmartRedis('StoreClient');

    if (!pubClient || !subClient || !storeClient) {
        console.warn('⚠️  Redis unavailable — using in-memory fallback');
        useMemory = true;
    } else {
        console.log(`[Server #${SERVER_ID}] ✅ All Redis connections ready.`);
    }

    const io = new Server(server, {
        ...(!useMemory && { adapter: createAdapter(pubClient, subClient) })
    });

    io.on('connection', socket => {
        console.log(`[Server #${SERVER_ID}] connect: ${socket.id}`);

        // 1. JOIN
        socket.on('join', async ({ username, room, color }) => {
            connectedUsers[socket.id] = { username, room, color };
            socket.join(room);
            socket.emit('user_info', {
                socketId: socket.id, color, room,
                serverId: SERVER_ID,
                redisMode: useMemory ? 'In-Memory Fallback' : 'Cluster'
            });
            const history = await getHistory(storeClient, room);
            console.log(`[Server #${SERVER_ID}] #${room} history: ${history.length} msgs`);
            socket.emit('history', { room, messages: history });
            socket.to(room).emit('notification', `${username} joined #${room}`);
            io.to(room).emit('room_update', getRoomUsers(room));
        });

        // 2. SEND MESSAGE
        socket.on('send_message', async ({ content, room, replyTo }) => {
            const user = connectedUsers[socket.id];
            if (!user) return;
            const msg = {
                id       : `${Date.now()}-${Math.random().toString(36).slice(2,8)}`,
                isSystem : false,
                user     : user.username,
                color    : user.color,
                text     : content,
                room,
                replyTo  : replyTo || null,
                edited   : false,
                time     : new Date().toISOString()
            };
            // Emit IMMEDIATELY — don't wait for Redis save
            socket.emit('message', msg);
            socket.to(room).emit('message', msg);
            // Save to Redis in background (non-blocking)
            saveMessage(storeClient, room, msg).catch(() => {});
        });

        // 3. EDIT MESSAGE
        socket.on('edit_message', async ({ msgId, newText, room }) => {
            const user = connectedUsers[socket.id];
            if (!user) return;
            if (useMemory) {
                const msgs = memStore[room] || [];
                const msg  = msgs.find(m => m.id === msgId && m.user === user.username);
                if (msg) {
                    msg.text     = newText;
                    msg.edited   = true;
                    msg.editedAt = new Date().toISOString();
                    io.to(room).emit('message_edited', { msgId, newText, editedAt: msg.editedAt });
                }
            } else {
                const updated = await updateMessageInRedis(storeClient, room, msgId, newText);
                if (updated) {
                    io.to(room).emit('message_edited', {
                        msgId, newText, editedAt: updated.editedAt
                    });
                }
            }
        });

        // 4. DELETE MESSAGE
        socket.on('delete_message', async ({ msgId, room }) => {
            const user = connectedUsers[socket.id];
            if (!user) return;
            if (useMemory) {
                const msgs = memStore[room] || [];
                const idx  = msgs.findIndex(m => m.id === msgId && m.user === user.username);
                if (idx !== -1) {
                    memStore[room].splice(idx, 1);
                    io.to(room).emit('message_deleted', { msgId });
                }
            } else {
                // Verify ownership before deleting
                const raw = await storeClient.lRange(roomKey(room), 0, -1).catch(() => []);
                const msg = raw.map(m => JSON.parse(m)).find(m => m.id === msgId);
                if (msg && msg.user === user.username) {
                    const ok = await deleteMessageInRedis(storeClient, room, msgId);
                    if (ok) io.to(room).emit('message_deleted', { msgId });
                }
            }
        });

        // 5. TYPING
        socket.on('typing', ({ room, isTyping }) => {
            const user = connectedUsers[socket.id];
            if (!user) return;
            socket.to(room).emit('typing_update', { username: user.username, isTyping });
        });

        // 6. SWITCH ROOM
        socket.on('switch_room', async ({ room: newRoom }) => {
            const user = connectedUsers[socket.id];
            if (!user || user.room === newRoom) return;
            const oldRoom = user.room;
            socket.leave(oldRoom);
            socket.to(oldRoom).emit('notification', `${user.username} left #${oldRoom}`);
            io.to(oldRoom).emit('room_update', getRoomUsers(oldRoom));
            connectedUsers[socket.id].room = newRoom;
            socket.join(newRoom);
            socket.emit('user_info', {
                socketId: socket.id, color: user.color, room: newRoom,
                serverId: SERVER_ID,
                redisMode: useMemory ? 'In-Memory Fallback' : 'Cluster'
            });
            const history = await getHistory(storeClient, newRoom);
            console.log(`[Server #${SERVER_ID}] ${user.username} → #${newRoom}, history: ${history.length} msgs`);
            socket.emit('history', { room: newRoom, messages: history });
            socket.to(newRoom).emit('notification', `${user.username} joined #${newRoom}`);
            io.to(newRoom).emit('room_update', getRoomUsers(newRoom));
        });

        // 7. STATS
        socket.on('get_stats', async () => {
            socket.emit('stats', {
                totalConnections: Object.keys(connectedUsers).length,
                totalMessages,
                uptime   : Math.floor((Date.now() - startTime) / 1000),
                redisMode: useMemory ? 'In-Memory Fallback' : 'Cluster',
                serverId : SERVER_ID,
                serverPID: process.pid
            });
        });

        // 8. DISCONNECT
        socket.on('disconnect', () => {
            const user = connectedUsers[socket.id];
            if (user) {
                socket.to(user.room).emit('notification', `${user.username} left the chat`);
                io.to(user.room).emit('room_update', getRoomUsers(user.room));
                delete connectedUsers[socket.id];
                console.log(`[Server #${SERVER_ID}] ${user.username} disconnected`);
            }
        });
    });

    server.listen(PORT, () => {
        console.log(`🚀 Chat Server #${SERVER_ID} on port ${PORT}`);
        console.log(`📦 Redis mode: ${useMemory ? 'In-Memory Fallback' : 'Cluster'}`);
    });
}

startServer();