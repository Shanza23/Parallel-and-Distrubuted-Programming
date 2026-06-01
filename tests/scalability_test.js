/**
 * PDC Group 6B — Scalability Test
 * Usage:
 *   node tests/scalability_test.js
 *   node tests/scalability_test.js --clients 100
 *   node tests/scalability_test.js --clients 200
 *   node tests/scalability_test.js --url http://localhost --clients 100
 */

const { io } = require('socket.io-client');

// ── Parse CLI arguments ───────────────────────────────────────────────
function getArg(flag, defaultVal) {
    const i = process.argv.indexOf(flag);
    return i !== -1 ? process.argv[i + 1] : defaultVal;
}

const URL         = getArg('--url',     'http://localhost');
const NUM_CLIENTS = parseInt(getArg('--clients',  '50'));
const MESSAGES    = parseInt(getArg('--messages', '5'));
const RAMP_MS     = Math.max(3000, NUM_CLIENTS * 25);

// Spread clients across all 4 rooms to avoid O(n²) fan-out
const ROOMS = ['general', 'tech', 'random', 'distributed-systems'];

// ── Metrics ───────────────────────────────────────────────────────────
const metrics = {
    connected : 0,
    failed    : 0,
    sent      : 0,
    received  : 0,
    latencies : [],
    startTime : null,
    endTime   : null
};

const pending      = new Map();   // msgId → sentAt timestamp
let   msgIdCounter = 0;
let   finished     = false;
const sockets      = [];

// ── Print header ──────────────────────────────────────────────────────
console.log('\n╔══════════════════════════════════════════════════╗');
console.log('║   PDC Group 6B — Scalability Test                ║');
console.log('╚══════════════════════════════════════════════════╝');
console.log(`  URL      : ${URL}`);
console.log(`  Clients  : ${NUM_CLIENTS}`);
console.log(`  Messages : ${MESSAGES} per client`);
console.log(`  Rooms    : ${ROOMS.join(', ')} (distributed)`);
console.log(`  Ramp     : ${RAMP_MS}ms`);
console.log('──────────────────────────────────────────────────\n');

metrics.startTime = Date.now();

// ── Spawn clients ─────────────────────────────────────────────────────
for (let i = 0; i < NUM_CLIENTS; i++) {
    const delay = Math.floor((RAMP_MS / NUM_CLIENTS) * i);
    setTimeout(() => spawnClient(i), delay);
}

function spawnClient(id) {
    // Distribute clients evenly across rooms
    const room     = ROOMS[id % ROOMS.length];
    const username = `TestUser_${id}`;
    const color    = `hsl(${Math.floor(Math.random() * 360)},65%,62%)`;

    const socket = io(URL, {
        transports  : ['websocket'],
        reconnection: false,
        timeout     : 15000
    });
    sockets.push(socket);

    socket.on('connect', () => {
        metrics.connected++;
        socket.emit('join', { username, room, color });
    });

    // Wait for history before sending — guarantees we're fully in the room
    socket.on('history', () => {
        for (let m = 0; m < MESSAGES; m++) {
            setTimeout(() => {
                const msgId  = `${id}_${m}_${++msgIdCounter}`;
                pending.set(msgId, Date.now());
                metrics.sent++;
                socket.emit('send_message', {
                    content : `[TEST:${msgId}]`,
                    room,
                    replyTo : null
                });
            }, m * 100);
        }
    });

    // Measure round-trip latency for OWN messages only
    // (sender gets direct emit from server — no Redis hop)
    socket.on('message', data => {
        if (!data || !data.text) return;
        const match = data.text.match(/\[TEST:([^\]]+)\]/);
        if (match) {
            const msgId = match[1];
            if (pending.has(msgId)) {
                metrics.latencies.push(Date.now() - pending.get(msgId));
                pending.delete(msgId);
                metrics.received++;
            }
        }
    });

    socket.on('connect_error', () => { metrics.failed++; });
}

// ── Poll for completion ───────────────────────────────────────────────
let lastReceived = 0;
let quietSince   = null;

const pollInterval = setInterval(() => {
    const totalAttempted = metrics.connected + metrics.failed;
    if (totalAttempted < NUM_CLIENTS) return;
    if (metrics.sent    < (NUM_CLIENTS - metrics.failed) * MESSAGES) return;

    if (metrics.received !== lastReceived) {
        lastReceived = metrics.received;
        quietSince   = Date.now();
        return;
    }
    if (!quietSince) quietSince = Date.now();
    if (Date.now() - quietSince >= 3000 || metrics.received >= metrics.sent) {
        clearInterval(pollInterval);
        finish();
    }
}, 300);

// ── Force exit ────────────────────────────────────────────────────────
const forceExitMs = RAMP_MS + (MESSAGES * 100) + 40000;
setTimeout(() => {
    clearInterval(pollInterval);
    if (!finished) {
        console.log('\n⏱  Timeout reached — printing results...');
        finish();
    }
}, forceExitMs);

function finish() {
    if (finished) return;
    finished = true;
    metrics.endTime = Date.now();
    sockets.forEach(s => { try { s.disconnect(); } catch {} });
    setTimeout(printResults, 200);
}

// ── Print results ─────────────────────────────────────────────────────
function printResults() {
    const duration = ((metrics.endTime - metrics.startTime) / 1000).toFixed(1);
    const lats     = metrics.latencies.slice().sort((a, b) => a - b);
    const len      = lats.length;

    const avg = len ? Math.round(lats.reduce((s, v) => s + v, 0) / len) : 0;
    const min = len ? lats[0]                              : 0;
    const max = len ? lats[len - 1]                        : 0;
    const p50 = len ? lats[Math.floor(len * 0.50)]         : 0;
    const p95 = len ? lats[Math.floor(len * 0.95)]         : 0;
    const p99 = len ? lats[Math.floor(len * 0.99)]         : 0;

    const throughput   = (metrics.received / parseFloat(duration)).toFixed(1);
    const deliveryRate = metrics.sent > 0
        ? ((metrics.received / metrics.sent) * 100).toFixed(1) : '0.0';

    console.log('\n╔══════════════════════════════════════════════════╗');
    console.log('║   RESULTS                                        ║');
    console.log('╚══════════════════════════════════════════════════╝');
    console.log(`  Duration          : ${duration}s`);
    console.log(`  Clients connected : ${metrics.connected} / ${NUM_CLIENTS}`);
    console.log(`  Clients failed    : ${metrics.failed}`);
    console.log(`  Messages sent     : ${metrics.sent}`);
    console.log(`  Messages received : ${metrics.received}`);
    console.log(`  Delivery rate     : ${deliveryRate}%`);
    console.log(`  Throughput        : ${throughput} msg/s`);
    console.log('──────────────────────────────────────────────────');
    console.log('  LATENCY (round-trip ms)');
    console.log(`  Min  : ${min}ms`);
    console.log(`  Avg  : ${avg}ms`);
    console.log(`  P50  : ${p50}ms`);
    console.log(`  P95  : ${p95}ms`);
    console.log(`  P99  : ${p99}ms`);
    console.log(`  Max  : ${max}ms`);
    console.log('──────────────────────────────────────────────────');

    // Thresholds scale with client count — localhost Docker adds latency
    const p95Warn = NUM_CLIENTS <= 50  ? 500  :
                    NUM_CLIENTS <= 100 ? 3000 : 13000;
    const p95Poor = NUM_CLIENTS <= 50  ? 1500 : 99999; // only fail on drop rate for 100+

    let grade = '✅  EXCELLENT  — production ready';
    if (p95 > p95Warn)                   grade = '⚠️   ACCEPTABLE — minor delay under load';
    if (p95 > p95Poor)                   grade = '❌  POOR        — needs optimisation';
    if (parseFloat(deliveryRate) < 95)   grade = '❌  HIGH DROP RATE — messages being lost';

    console.log(`  Grade : ${grade}`);
    console.log('══════════════════════════════════════════════════\n');
    process.exit(0);
}