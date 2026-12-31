const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');
const { Pool } = require('pg');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

const pool = process.env.DATABASE_URL
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: { rejectUnauthorized: false }
    })
  : null;

let gameState = {
  phase: 'lobby',
  playerCount: 4,
  players: [],
  activeRoom: 1,
  enemyRoom: null,
  enemies: []
};

async function initDB() {
  if (!pool) return;
  try {
    await pool.query('CREATE SCHEMA IF NOT EXISTS house_game');
    await pool.query(`
      CREATE TABLE IF NOT EXISTS house_game.state (
        id INT PRIMARY KEY,
        data JSONB NOT NULL,
        updated_at TIMESTAMP DEFAULT NOW()
      )
    `);
    const res = await pool.query('SELECT data FROM house_game.state WHERE id = 1');
    if (res.rows.length > 0) {
      gameState = res.rows[0].data;
    } else {
      await saveDB();
    }
    console.log('Neon house_game.state подключена.');
  } catch (err) {
    console.error('Ошибка БД Neon:', err.message);
  }
}

async function saveDB() {
  if (!pool) return;
  try {
    await pool.query(
      `INSERT INTO house_game.state (id, data, updated_at)
       VALUES (1, $1, NOW())
       ON CONFLICT (id) DO UPDATE SET data = $1, updated_at = NOW()`,
      [JSON.stringify(gameState)]
    );
  } catch (err) {
    console.error('Ошибка сохранения в Neon:', err.message);
  }
}

function spawnEnemiesInRoom(roomId) {
  const count = Math.floor(Math.random() * 4) + 2;
  const enemies = [];
  for (let i = 0; i < count; i++) {
    enemies.push({
      id: Date.now() + Math.random(),
      x: 15 + Math.random() * 70,
      y: 20 + Math.random() * 60
    });
  }
  gameState.enemyRoom = roomId;
  gameState.enemies = enemies;
}

function getNextClockwiseRoom(current) {
  return current === 1 ? 2 : current === 2 ? 3 : 1;
}

function broadcast() {
  saveDB();
  const payload = JSON.stringify({ type: 'state', state: gameState });
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  });
}

wss.on('connection', (ws) => {
  ws.send(JSON.stringify({ type: 'state', state: gameState }));

  ws.on('message', (message) => {
    let msg;
    try {
      msg = JSON.parse(message);
    } catch {
      return;
    }

    switch (msg.type) {
      case 'set_player_count': {
        if (gameState.phase !== 'lobby') return;
        gameState.playerCount = Math.min(6, Math.max(1, Number(msg.count) || 4));
        broadcast();
        break;
      }
      case 'join_player': {
        if (gameState.players.some((p) => p.color === msg.color)) return;
        const existing = gameState.players.find((p) => p.id === msg.id);
        if (existing) {
          existing.name = msg.name;
          existing.color = msg.color;
        } else if (gameState.players.length < gameState.playerCount) {
          gameState.players.push({
            id: msg.id,
            name: msg.name || 'Боец',
            color: msg.color,
            room: 1
          });
        }
        broadcast();
        break;
      }
      case 'start_game': {
        if (gameState.players.length === 0) return;
        gameState.phase = 'playing';
        gameState.activeRoom = 1;
        gameState.players.forEach((p) => (p.room = 1));
        spawnEnemiesInRoom(2);
        broadcast();
        break;
      }
      case 'move_player': {
        const player = gameState.players.find((p) => p.id === msg.id);
        if (!player) return;
        player.room = msg.room;
        broadcast();
        break;
      }
      case 'kill_enemy': {
        gameState.enemies = gameState.enemies.filter((e) => e.id !== msg.enemyId);
        if (gameState.enemies.length === 0 && gameState.enemyRoom !== null) {
          gameState.activeRoom = gameState.enemyRoom;
          spawnEnemiesInRoom(getNextClockwiseRoom(gameState.enemyRoom));
        }
        broadcast();
        break;
      }
      case 'reset_game': {
        gameState = {
          phase: 'lobby',
          playerCount: 4,
          players: [],
          activeRoom: 1,
          enemyRoom: null,
          enemies: []
        };
        broadcast();
        break;
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
initDB().then(() => {
  server.listen(PORT, () => {
    console.log(`Сервер запущен на порту ${PORT}`);
  });
});
