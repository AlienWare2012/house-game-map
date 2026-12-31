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
  return {
    x: Math.max(b.x + 16, Math.min(b.x + b.w - 16, Number(x))),
    y: Math.max(b.y + 18, Math.min(b.y + b.h - 16, Number(y)))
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
    if (!pt) {
      pt = defaultPlayerCoord(room, i);
    }
    points.push({
      id: `e_${Date.now()}_${i}_${Math.random().toString(36).slice(2, 6)}`,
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
    players: [],
    enemies: createEnemies(enemyRoom, 4),
    assistMarker: null
  };
}

let state = createInitialState();

const pool = process.env.DATABASE_URL
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false }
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
  } else {
    await saveState();
  }
  console.log('Neon house_game.state подключена.');
}

async function saveState() {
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

const server = http.createServer((req, res) => {
  const cleanUrl = (req.url || '/').split('?')[0];
  const relPath = cleanUrl === '/' ? 'index.html' : cleanUrl.replace(/^\/+/, '');
  const filePath = path.join(PUBLIC_DIR, relPath);

  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not found');
      return;
    }
    const ext = path.extname(filePath).toLowerCase();
    const mime =
      ext === '.html'
        ? 'text/html; charset=utf-8'
        : ext === '.js'
        ? 'application/javascript; charset=utf-8'
        : ext === '.css'
        ? 'text/css; charset=utf-8'
        : 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': mime });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });

function broadcast(payload) {
  const raw = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(raw);
    }
  });
}

function broadcastState() {
  broadcast({ type: 'state', state });
}

wss.on('connection', (ws) => {
  ws.send(JSON.stringify({ type: 'state', state }));

  ws.on('message', async (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }

    if (msg.type === 'ping') {
      if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    if (msg.type === 'request_state') {
      if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'state', state }));
      return;
    }

    if (msg.type === 'set_player_count') {
      const count = Math.max(1, Math.min(6, Number(msg.count) || 4));
      state.playerCount = count;
      await saveState();
      broadcastState();
      return;
    }

    if (msg.type === 'join_player') {
      const id = String(msg.id || '').slice(0, 32);
      if (!id) return;
      const name = String(msg.name || 'Агент').slice(0, 14);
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
      await saveState();
      broadcastState();
      return;
    }

    if (msg.type === 'start_game') {
      const enemyRoom = [1, 2, 3][Math.floor(Math.random() * 3)];
      state.phase = 'game';
      state.activeRoom = 1;
      state.enemyRoom = enemyRoom;
      state.assistMarker = null;
      state.enemies = createEnemies(enemyRoom, 4);
      state.players = state.players.map((p, idx) => {
        const slot = defaultPlayerCoord(1, idx);
        return { ...p, room: 1, x: slot.x, y: slot.y, angle: 0 };
      });
      await saveState();
      broadcastState();
      return;
    }

    if (msg.type === 'move_player') {
      const player = state.players.find((p) => p.id === msg.id);
      if (!player) return;

      const room = [1, 2, 3].includes(Number(msg.room)) ? Number(msg.room) : player.room || 1;
      const prevX = typeof player.x === 'number' ? player.x : defaultPlayerCoord(room, 0).x;
      const prevY = typeof player.y === 'number' ? player.y : defaultPlayerCoord(room, 0).y;

      let nextCoord;
      if (typeof msg.x === 'number' && Number.isFinite(msg.x) && typeof msg.y === 'number' && Number.isFinite(msg.y)) {
        nextCoord = clampCoord(room, msg.x, msg.y);
      } else {
        nextCoord = defaultPlayerCoord(room, 0);
      }

      const dist = Math.hypot(nextCoord.x - prevX, nextCoord.y - prevY);
      const computedAngle =
        typeof msg.angle === 'number' && Number.isFinite(msg.angle)
          ? msg.angle
          : dist > 1
          ? (Math.atan2(nextCoord.y - prevY, nextCoord.x - prevX) * 180) / Math.PI
          : player.angle || 0;

      player.room = room;
      player.x = nextCoord.x;
      player.y = nextCoord.y;
      player.angle = computedAngle;
      state.activeRoom = room;

      await saveState();
      broadcastState();
      return;
    }

    if (msg.type === 'kill_enemy') {
      state.enemies = state.enemies.filter((e) => e.id !== msg.enemyId);
      if (state.enemies.length === 0) {
        const rooms = [1, 2, 3].filter((r) => r !== state.enemyRoom);
        const nextRoom = rooms[Math.floor(Math.random() * rooms.length)] || 1;
        state.enemyRoom = nextRoom;
        state.enemies = createEnemies(nextRoom, 4);
      }
      await saveState();
      broadcastState();
      return;
    }

    if (msg.type === 'assist_ping') {
      state.assistMarker = msg.marker || null;
      broadcast({ type: 'assist_ping', marker: state.assistMarker });
      return;
    }

    if (msg.type === 'reset_game') {
      const keepPlayers = state.players.map((p, idx) => {
        const slot = defaultPlayerCoord(1, idx);
        return { ...p, room: 1, x: slot.x, y: slot.y, angle: 0 };
      });
      state = createInitialState();
      state.players = keepPlayers;
      await saveState();
      broadcastState();
    }
  });
});

initDb()
  .catch((err) => console.error('Ошибка старта БД:', err.message))
  .finally(() => {
    server.listen(PORT, () => {
      console.log(`Сервер запущен на порту ${PORT}`);
    });
  });
