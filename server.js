const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');

const PORT = process.env.PORT || 10000;
const PUBLIC_DIR = path.join(__dirname, 'public');

const ROOM_BOUNDS = {
  1: { x: 18, y: 42, w: 364, h: 80 },
  2: { x: 216, y: 186, w: 168, h: 78 },
  3: { x: 16, y: 186, w: 168, h: 78 }
};

function clampCoord(room, x, y) {
  const b = ROOM_BOUNDS[room] || ROOM_BOUNDS[1];
  const nx = Number(x);
  const ny = Number(y);
  return {
    x: Math.max(b.x + 16, Math.min(b.x + b.w - 16, Number.isFinite(nx) ? nx : b.x + b.w / 2)),
    y: Math.max(b.y + 18, Math.min(b.y + b.h - 16, Number.isFinite(ny) ? ny : b.y + b.h / 2))
  };
}

function defaultPlayerCoord(room, index = 0) {
  const b = ROOM_BOUNDS[room] || ROOM_BOUNDS[1];
  const cols = Math.max(1, Math.floor((b.w - 28) / 36));
  const col = index % cols;
  const row = Math.floor(index / cols);
  return clampCoord(room, b.x + 24 + col * 36, b.y + b.h - 20 - row * 30);
}

function createEnemies(room, count = 4) {
  const b = ROOM_BOUNDS[room] || ROOM_BOUNDS[1];
  const points = [];
  const minDist = 34;
  const stamp = Date.now();

  for (let i = 0; i < count; i++) {
    let pt = null;
    for (let attempt = 0; attempt < 40; attempt++) {
      const candidate = {
        x: b.x + 24 + Math.random() * Math.max(10, b.w - 48),
        y: b.y + 24 + Math.random() * Math.max(10, b.h - 44)
      };
      const overlaps = points.some((p) => Math.hypot(p.x - candidate.x, p.y - candidate.y) < minDist);
      if (!overlaps) {
        pt = candidate;
        break;
      }
    }
    if (!pt) pt = defaultPlayerCoord(room, i);

    points.push({
      id: `e_${stamp}_${i}_${Math.random().toString(36).slice(2, 7)}`,
      room,
      x: Math.round(pt.x),
      y: Math.round(pt.y)
    });
  }
  return points;
}

function createInitialState() {
  const enemyRoom = [1, 2, 3][Math.floor(Math.random() * 3)];
  return {
    phase: 'lobby',
    playerCount: 4,
    activeRoom: 1,
    enemyRoom,
    lastClearedRoom: null,
    clearSeq: 0,
    players: [],
    enemies: createEnemies(enemyRoom, 4),
    assistMarker: null
  };
}

let state = createInitialState();
let stateVersion = 1;
let isRespawningEnemies = false;

const pool = process.env.DATABASE_URL
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false },
      max: 3,
      idleTimeoutMillis: 30000
    })
  : null;

async function initDb() {
  if (!pool) return;
  await pool.query('CREATE SCHEMA IF NOT EXISTS house_game');
  await pool.query(`
    CREATE TABLE IF NOT EXISTS house_game.state (
      id INTEGER PRIMARY KEY,
      payload JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  const res = await pool.query('SELECT payload FROM house_game.state WHERE id = 1');
  if (res.rows.length > 0 && res.rows[0].payload) {
    state = { ...createInitialState(), ...res.rows[0].payload };
    if (!Array.isArray(state.players)) state.players = [];
    if (!Array.isArray(state.enemies)) state.enemies = createEnemies(state.enemyRoom || 1, 4);
  } else {
    await saveStateNow();
  }
  console.log('Neon house_game.state подключена.');
}

async function saveStateNow() {
  if (!pool) return;
  try {
    await pool.query(
      `
      INSERT INTO house_game.state (id, payload, updated_at)
      VALUES (1, $1::jsonb, NOW())
      ON CONFLICT (id) DO UPDATE
      SET payload = EXCLUDED.payload, updated_at = NOW()
      `,
      [JSON.stringify(state)]
    );
  } catch (err) {
    console.error('Ошибка сохранения в Neon:', err.message);
  }
}

let saveQueue = Promise.resolve();
let saveTimer = null;

function scheduleSave(delayMs = 250) {
  if (!pool) return;
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveQueue = saveQueue
      .then(() => saveStateNow())
      .catch((err) => console.error('Ошибка очереди БД:', err.message));
  }, delayMs);
}

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon'
};

const server = http.createServer((req, res) => {
  const cleanUrl = (req.url || '/').split('?')[0];
  if (cleanUrl === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }

  const relPath = cleanUrl === '/' ? 'index.html' : cleanUrl.replace(/^\/+/, '');
  const filePath = path.join(PUBLIC_DIR, relPath);
  const resolvedPublic = path.resolve(PUBLIC_DIR);
  const resolvedFile = path.resolve(filePath);

  if (!resolvedFile.startsWith(resolvedPublic + path.sep) && resolvedFile !== resolvedPublic) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.readFile(resolvedFile, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not found');
      return;
    }
    const ext = path.extname(resolvedFile).toLowerCase();
    res.writeHead(200, { 'Content-Type': MIME_TYPES[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });

function serializeState() {
  return { ...state, version: stateVersion };
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcast(payload) {
  const raw = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(raw);
    }
  });
}

function broadcastState() {
  stateVersion += 1;
  broadcast({ type: 'state', state: serializeState() });
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  sendJson(ws, { type: 'state', state: serializeState() });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'request_state') {
      sendJson(ws, { type: 'state', state: serializeState() });
      return;
    }

    if (msg.type === 'set_player_count') {
      const count = Math.max(1, Math.min(6, Number(msg.count) || 4));
      state.playerCount = count;
      broadcastState();
      scheduleSave(150);
      return;
    }

    if (msg.type === 'join_player') {
      const id = String(msg.id || '').slice(0, 32);
      if (!id) return;
      const name = String(msg.name || 'Агент').trim().slice(0, 14) || 'Агент';
      const color = String(msg.color || '#2563eb');

      const existing = state.players.find((p) => p.id === id);
      if (existing) {
        existing.name = name;
        existing.color = color;
      } else {
        const slot = defaultPlayerCoord(1, state.players.length);
        state.players.push({
          id,
          name,
          color,
          room: 1,
          x: slot.x,
          y: slot.y,
          angle: 0
        });
      }
      broadcastState();
      scheduleSave(150);
      return;
    }

    if (msg.type === 'start_game') {
      const enemyRoom = [1, 2, 3][Math.floor(Math.random() * 3)];
      state.phase = 'game';
      state.activeRoom = 1;
      state.enemyRoom = enemyRoom;
      state.lastClearedRoom = null;
      state.assistMarker = null;
      state.enemies = createEnemies(enemyRoom, 4);
      state.players = state.players.map((p, idx) => {
        const slot = defaultPlayerCoord(1, idx);
        return { ...p, room: 1, x: slot.x, y: slot.y, angle: 0 };
      });
      broadcastState();
      scheduleSave(100);
      return;
    }

    if (msg.type === 'move_player') {
      const id = String(msg.id || '');
      const player = state.players.find((p) => p.id === id);
      if (!player) {
        sendJson(ws, { type: 'state', state: serializeState() });
        return;
      }

      const room = [1, 2, 3].includes(Number(msg.room)) ? Number(msg.room) : player.room || 1;
      const prevX = typeof player.x === 'number' ? player.x : defaultPlayerCoord(room, 0).x;
      const prevY = typeof player.y === 'number' ? player.y : defaultPlayerCoord(room, 0).y;

      const hasCoords =
        typeof msg.x === 'number' &&
        Number.isFinite(msg.x) &&
        typeof msg.y === 'number' &&
        Number.isFinite(msg.y);

      const nextCoord = hasCoords
        ? clampCoord(room, msg.x, msg.y)
        : defaultPlayerCoord(room, 0);

      const dist = Math.hypot(nextCoord.x - prevX, nextCoord.y - prevY);
      const angle =
        typeof msg.angle === 'number' && Number.isFinite(msg.angle)
          ? msg.angle
          : dist > 1
          ? (Math.atan2(nextCoord.y - prevY, nextCoord.x - prevX) * 180) / Math.PI
          : player.angle || 0;

      player.room = room;
      player.x = nextCoord.x;
      player.y = nextCoord.y;
      player.angle = angle;
      state.activeRoom = room;

      broadcastState();
      scheduleSave(400);
      return;
    }

    if (msg.type === 'kill_enemy') {
      const targetId = String(msg.enemyId || '');
      if (!targetId || isRespawningEnemies) {
        sendJson(ws, { type: 'state', state: serializeState() });
        return;
      }

      const beforeCount = state.enemies.length;
      const filtered = state.enemies.filter((e) => String(e.id) !== targetId);

      if (filtered.length === beforeCount) {
        sendJson(ws, { type: 'state', state: serializeState() });
        return;
      }

      state.enemies = filtered;

      if (state.enemies.length === 0) {
        isRespawningEnemies = true;
        const clearedRoom = Number(state.enemyRoom || 1);
        const rooms = [1, 2, 3].filter((r) => r !== clearedRoom);
        const nextRoom = rooms[Math.floor(Math.random() * rooms.length)] || 1;

        state.lastClearedRoom = clearedRoom;
        state.clearSeq = (state.clearSeq || 0) + 1;
        state.enemyRoom = nextRoom;
        state.enemies = createEnemies(nextRoom, 4);
        isRespawningEnemies = false;
      }

      broadcastState();
      scheduleSave(150);
      return;
    }

    if (msg.type === 'assist_ping') {
      state.assistMarker = msg.marker || null;
      broadcast({ type: 'assist_ping', marker: state.assistMarker });
      scheduleSave(500);
      return;
    }

    if (msg.type === 'reset_game') {
      const keepPlayers = state.players.map((p, idx) => {
        const slot = defaultPlayerCoord(1, idx);
        return { ...p, room: 1, x: slot.x, y: slot.y, angle: 0 };
      });
      state = createInitialState();
      state.players = keepPlayers;
      broadcastState();
      scheduleSave(100);
    }
  });
});

const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

wss.on('close', () => clearInterval(heartbeatInterval));

initDb()
  .catch((err) => console.error('Ошибка старта БД:', err.message))
  .finally(() => {
    server.listen(PORT, () => {
      console.log(`Сервер запущен на порту ${PORT}`);
    });
  });
