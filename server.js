require('dotenv').config();
const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');
const { Redis } = require('@upstash/redis');

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin123';
const DEFAULT_ROOM_ID = 'default';
const MAX_HISTORY = 50;
const MAX_CHAT = 200;
const SPIN_COOLDOWN_MS = 7800;

// Bảng 16 màu tương phản tốt với chữ trắng — dùng đồng bộ cho thành viên, thẻ món, chat và vòng quay
const USER_COLORS = [
  '#E4572E', // Đỏ ớt
  '#D97706', // Vàng nghệ đậm
  '#2A9D8F', // Xanh ngọc
  '#2563EB', // Xanh dương
  '#9333EA', // Tím
  '#E11D48', // Đỏ dâu
  '#16A34A', // Xanh lá
  '#EA580C', // Cam cháy
  '#0891B2', // Xanh biển
  '#C026D3', // Hồng tím
  '#4F46E5', // Chàm
  '#65A30D', // Xanh cốm
  '#DB2777', // Hồng đậm
  '#0D9488', // Xanh cổ vịt
  '#B45309', // Nâu quế
  '#7C3AED'  // Tím lavender đậm
];

const hasRedisConfig = Boolean(process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN);
if (!hasRedisConfig) {
  console.warn('⚠️  Chưa cấu hình UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN — chạy ở chế độ in-memory (dữ liệu sẽ mất khi restart).');
  console.warn('    Tạo database miễn phí tại https://console.upstash.com rồi set 2 biến môi trường này.');
}

const redis = hasRedisConfig
  ? new Redis({
      url: process.env.UPSTASH_REDIS_REST_URL,
      token: process.env.UPSTASH_REDIS_REST_TOKEN
    })
  : null;

function sanitizeRoomId(raw) {
  if (typeof raw !== 'string') return DEFAULT_ROOM_ID;
  const cleaned = raw.trim().toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 32);
  return cleaned || DEFAULT_ROOM_ID;
}

function roomRedisKey(roomId) {
  // Giữ nguyên key cũ cho phòng mặc định để không mất dữ liệu cũ
  return roomId === DEFAULT_ROOM_ID ? 'foodwheel:state' : `foodwheel:room:${roomId}`;
}

function defaultState(roomId, roomName, roomAdminPassword) {
  return {
    roomId,
    roomName: roomName || (roomId === DEFAULT_ROOM_ID ? 'Phòng chung' : `Phòng ${roomId.toUpperCase()}`),
    roomAdminPassword: roomAdminPassword || null,
    items: [],
    lastSpin: null,
    spinId: 0,
    history: [],
    chat: [],
    joinedIds: [],
    userColors: {}
  };
}

function withTimeout(promise, ms) {
  return Promise.race([
    promise,
    new Promise((_, reject) => setTimeout(() => reject(new Error('Redis timeout')), ms))
  ]);
}

// ---- Quản lý nhiều phòng (in-memory cache + Upstash Redis) ----
const rooms = new Map(); // roomId -> { state, lastSpinAt }
const roomLoadPromises = new Map();

async function getRoom(rawRoomId) {
  const roomId = sanitizeRoomId(rawRoomId);
  if (rooms.has(roomId)) return rooms.get(roomId);
  if (roomLoadPromises.has(roomId)) return roomLoadPromises.get(roomId);

  const loadPromise = (async () => {
    let state = defaultState(roomId);
    if (redis) {
      try {
        const raw = await withTimeout(redis.get(roomRedisKey(roomId)), 4000);
        if (raw) {
          const parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
          state = {
            roomId,
            roomName: typeof parsed.roomName === 'string' && parsed.roomName.trim()
              ? parsed.roomName.trim()
              : defaultState(roomId).roomName,
            roomAdminPassword: typeof parsed.roomAdminPassword === 'string' && parsed.roomAdminPassword
              ? parsed.roomAdminPassword
              : null,
            items: Array.isArray(parsed.items) ? parsed.items : [],
            lastSpin: parsed.lastSpin || null,
            spinId: typeof parsed.spinId === 'number' ? parsed.spinId : 0,
            history: Array.isArray(parsed.history) ? parsed.history : [],
            chat: Array.isArray(parsed.chat) ? parsed.chat : [],
            joinedIds: Array.isArray(parsed.joinedIds) ? parsed.joinedIds : [],
            userColors: parsed.userColors && typeof parsed.userColors === 'object' ? parsed.userColors : {}
          };
        }
      } catch (e) {
        console.error(`Lỗi đọc phòng ${roomId} từ Redis:`, e.message);
      }
    }

    const room = { state, lastSpinAt: 0 };
    for (const item of room.state.items) {
      if (item.ownerId) getOrAssignColor(room.state, item.ownerId);
    }
    rooms.set(roomId, room);
    roomLoadPromises.delete(roomId);
    return room;
  })();

  roomLoadPromises.set(roomId, loadPromise);
  return loadPromise;
}

async function saveRoom(room) {
  if (!redis) return;
  try {
    await withTimeout(redis.set(roomRedisKey(room.state.roomId), JSON.stringify(room.state)), 4000);
  } catch (e) {
    console.error(`Lỗi lưu phòng ${room.state.roomId} vào Redis:`, e.message);
  }
}

function getOrAssignColor(state, ownerId, preferredColor) {
  if (!ownerId) return USER_COLORS[0];
  if (preferredColor && USER_COLORS.includes(preferredColor)) {
    state.userColors[ownerId] = preferredColor;
    return preferredColor;
  }
  if (state.userColors[ownerId] && USER_COLORS.includes(state.userColors[ownerId])) {
    return state.userColors[ownerId];
  }
  const used = new Set(Object.values(state.userColors));
  const available = USER_COLORS.filter(c => !used.has(c));
  const pool = available.length > 0 ? available : USER_COLORS;
  const chosen = pool[crypto.randomInt(0, pool.length)];
  state.userColors[ownerId] = chosen;
  return chosen;
}

// ---- Rate limiter nhẹ (in-memory) ----
function createRateLimiter({ windowMs, max, message }) {
  const hits = new Map();
  const timer = setInterval(() => {
    const now = Date.now();
    for (const [key, entry] of hits.entries()) {
      if (now > entry.resetAt) hits.delete(key);
    }
  }, Math.max(windowMs, 60000));
  timer.unref();

  return (req, res, next) => {
    const key = req.ip || req.socket.remoteAddress || 'unknown';
    const now = Date.now();
    let entry = hits.get(key);
    if (!entry || now > entry.resetAt) {
      entry = { count: 0, resetAt: now + windowMs };
      hits.set(key, entry);
    }
    entry.count += 1;
    if (entry.count > max) {
      return res.status(429).json({ error: message });
    }
    next();
  };
}

const loginLimiter = createRateLimiter({
  windowMs: 5 * 60 * 1000,
  max: 10,
  message: 'Thử đăng nhập quá nhiều lần. Vui lòng chờ vài phút.'
});

const publicActionLimiter = createRateLimiter({
  windowMs: 60 * 1000,
  max: 40,
  message: 'Bạn thao tác quá nhanh, vui lòng chậm lại một chút.'
});

const createRoomLimiter = createRateLimiter({
  windowMs: 5 * 60 * 1000,
  max: 15,
  message: 'Bạn tạo phòng quá nhanh, vui lòng chờ một lát.'
});

// ---- Admin tokens (in-memory, gắn theo roomId hoặc global '*') ----
const adminTokens = new Map(); // token -> { roomId, expiry }
const TOKEN_TTL_MS = 12 * 60 * 60 * 1000;

function safeComparePassword(input, expected) {
  const a = Buffer.from(String(input), 'utf8');
  const b = Buffer.from(String(expected), 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function issueToken(roomId) {
  const token = crypto.randomBytes(24).toString('hex');
  adminTokens.set(token, { roomId, expiry: Date.now() + TOKEN_TTL_MS });
  return token;
}

function isValidTokenForRoom(token, roomId) {
  if (!token) return false;
  const record = adminTokens.get(token);
  if (!record) return false;
  if (Date.now() > record.expiry) {
    adminTokens.delete(token);
    return false;
  }
  return record.roomId === '*' || record.roomId === roomId;
}

function extractRoomId(req) {
  return sanitizeRoomId(req.headers['x-room-id'] || req.query.room || DEFAULT_ROOM_ID);
}

function requireAdmin(req, res, next) {
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : null;
  const roomId = extractRoomId(req);
  if (!isValidTokenForRoom(token, roomId)) {
    return res.status(401).json({ error: 'Bạn không có quyền admin của phòng này hoặc phiên đã hết hạn.' });
  }
  next();
}

const tokenCleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [token, record] of adminTokens.entries()) {
    if (now > record.expiry) adminTokens.delete(token);
  }
}, 60 * 60 * 1000);
tokenCleanupTimer.unref();

// ---- App + HTTP server ----
const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '16kb' }));
app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (req, res) => {
  res.json({
    ok: true,
    clients: wss.clients.size,
    rooms: rooms.size,
    redis: Boolean(redis),
    uptime: Math.floor(process.uptime())
  });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Mỗi kết nối WS -> { roomId, ownerId, name, color }
const connectedClients = new Map();

function getActiveMembers(room) {
  const roomId = room.state.roomId;
  const byOwner = new Map();
  for (const info of connectedClients.values()) {
    if (info.roomId === roomId && info.ownerId && info.name) {
      byOwner.set(info.ownerId, {
        ownerId: info.ownerId,
        name: info.name,
        color: getOrAssignColor(room.state, info.ownerId)
      });
    }
  }
  return Array.from(byOwner.values())
    .sort((a, b) => a.name.localeCompare(b.name, 'vi'));
}

function enrichItem(state, item) {
  return {
    ...item,
    color: getOrAssignColor(state, item.ownerId)
  };
}

function enrichChat(state, msg) {
  if (msg.system) return msg;
  return {
    ...msg,
    color: msg.ownerId ? getOrAssignColor(state, msg.ownerId) : USER_COLORS[0]
  };
}

function statePayload(room) {
  const s = room.state;
  return JSON.stringify({
    type: 'state',
    roomId: s.roomId,
    roomName: s.roomName,
    palette: USER_COLORS,
    items: s.items.map(i => enrichItem(s, i)),
    lastSpin: s.lastSpin,
    spinId: s.spinId,
    history: s.history,
    chat: s.chat.map(m => enrichChat(s, m)),
    members: getActiveMembers(room)
  });
}

function broadcastState(room) {
  const roomId = room.state.roomId;
  const payload = statePayload(room);
  for (const [client, info] of connectedClients.entries()) {
    if (info.roomId === roomId && client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

wss.on('connection', async (ws, req) => {
  let rawRoom = DEFAULT_ROOM_ID;
  try {
    const url = new URL(req.url, 'http://localhost');
    rawRoom = url.searchParams.get('room') || DEFAULT_ROOM_ID;
  } catch (e) {}
  const roomId = sanitizeRoomId(rawRoom);

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  connectedClients.set(ws, { roomId, ownerId: null, name: null });

  const room = await getRoom(roomId);
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(statePayload(room));
  }

  ws.on('message', async (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }
    if (msg.type !== 'hello') return;

    const ownerId = typeof msg.ownerId === 'string' ? msg.ownerId.trim().slice(0, 64) : '';
    const name = typeof msg.name === 'string' ? msg.name.trim().slice(0, 30) : '';
    const preferredColor = typeof msg.color === 'string' ? msg.color.trim() : '';
    if (!ownerId) return;

    const currentRoom = await getRoom(roomId);
    const prevColor = currentRoom.state.userColors[ownerId];
    const assignedColor = getOrAssignColor(currentRoom.state, ownerId, preferredColor);
    let dirty = prevColor !== assignedColor;

    connectedClients.set(ws, { roomId, ownerId, name, color: assignedColor });

    if (name && !currentRoom.state.joinedIds.includes(ownerId)) {
      currentRoom.state.joinedIds.push(ownerId);
      currentRoom.state.chat.push({
        id: crypto.randomBytes(6).toString('hex'),
        system: true,
        name,
        ownerId,
        text: `${name} đã tham gia phòng 👋`,
        timestamp: Date.now()
      });
      if (currentRoom.state.chat.length > MAX_CHAT) currentRoom.state.chat.shift();
      dirty = true;
    }

    if (dirty) await saveRoom(currentRoom);
    broadcastState(currentRoom);
  });

  ws.on('close', async () => {
    connectedClients.delete(ws);
    if (rooms.has(roomId)) {
      broadcastState(rooms.get(roomId));
    }
  });
});

// Ping/Pong heartbeat mỗi 30 giây
const heartbeatTimer = setInterval(() => {
  const affectedRooms = new Set();
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      const info = connectedClients.get(ws);
      if (info) affectedRooms.add(info.roomId);
      connectedClients.delete(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
  for (const rId of affectedRooms) {
    if (rooms.has(rId)) broadcastState(rooms.get(rId));
  }
}, 30000);
heartbeatTimer.unref();

// ---- REST API ----

// Tạo phòng mới (cấp ngay token admin cho người tạo phòng)
app.post('/api/rooms', createRoomLimiter, async (req, res) => {
  const roomName = typeof req.body?.roomName === 'string' ? req.body.roomName.trim().slice(0, 40) : '';
  const password = typeof req.body?.password === 'string' ? req.body.password.trim().slice(0, 40) : '';

  const chars = 'abcdefghjkmnpqrstuvwxyz23456789';
  let roomId = '';
  for (let attempt = 0; attempt < 10; attempt++) {
    let code = '';
    for (let i = 0; i < 6; i++) code += chars[crypto.randomInt(0, chars.length)];
    if (!rooms.has(code)) { roomId = code; break; }
  }
  if (!roomId) roomId = crypto.randomBytes(4).toString('hex');

  const finalName = roomName || `Phòng ${roomId.toUpperCase()}`;
  const state = defaultState(roomId, finalName, password || null);
  const room = { state, lastSpinAt: 0 };
  rooms.set(roomId, room);
  await saveRoom(room);

  const token = issueToken(roomId);
  res.status(201).json({ ok: true, roomId, roomName: finalName, token });
});

app.post('/api/admin/login', loginLimiter, async (req, res) => {
  const { password } = req.body || {};
  if (typeof password !== 'string') {
    return res.status(401).json({ error: 'Sai mật khẩu admin.' });
  }
  const roomId = extractRoomId(req);
  const room = await getRoom(roomId);

  const matchesGlobal = safeComparePassword(password, ADMIN_PASSWORD);
  const matchesRoom = room.state.roomAdminPassword
    ? safeComparePassword(password, room.state.roomAdminPassword)
    : false;

  if (!matchesGlobal && !matchesRoom) {
    return res.status(401).json({ error: 'Sai mật khẩu admin.' });
  }
  res.json({ token: issueToken(matchesGlobal ? '*' : roomId) });
});

app.post('/api/admin/logout', (req, res) => {
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : null;
  if (token) adminTokens.delete(token);
  res.json({ ok: true });
});

// Đổi màu đại diện của người dùng trong phòng hiện tại
app.post('/api/user/color', publicActionLimiter, async (req, res) => {
  const ownerId = typeof req.body?.ownerId === 'string' ? req.body.ownerId.trim().slice(0, 64) : '';
  const color = typeof req.body?.color === 'string' ? req.body.color.trim() : '';
  if (!ownerId) return res.status(400).json({ error: 'Thiếu định danh người dùng.' });
  if (!USER_COLORS.includes(color)) return res.status(400).json({ error: 'Màu không hợp lệ.' });

  const roomId = extractRoomId(req);
  const room = await getRoom(roomId);
  room.state.userColors[ownerId] = color;
  for (const info of connectedClients.values()) {
    if (info.roomId === roomId && info.ownerId === ownerId) info.color = color;
  }
  await saveRoom(room);
  broadcastState(room);
  res.json({ ok: true, color });
});

// Thêm món
app.post('/api/items', publicActionLimiter, async (req, res) => {
  const name = typeof req.body?.name === 'string' ? req.body.name.trim() : '';
  const ownerName = typeof req.body?.ownerName === 'string' ? req.body.ownerName.trim() : '';
  const ownerId = typeof req.body?.ownerId === 'string' ? req.body.ownerId.trim().slice(0, 64) : '';

  if (!ownerName) return res.status(400).json({ error: 'Thiếu tên người thêm món.' });
  if (!ownerId) return res.status(400).json({ error: 'Thiếu định danh người dùng.' });
  if (ownerName.length > 30) return res.status(400).json({ error: 'Tên quá dài (tối đa 30 ký tự).' });
  if (!name) return res.status(400).json({ error: 'Tên món không được để trống.' });
  if (name.length > 60) return res.status(400).json({ error: 'Tên món quá dài.' });

  const room = await getRoom(extractRoomId(req));
  if (room.state.items.length >= 200) return res.status(400).json({ error: 'Danh sách đã đầy (tối đa 200 món).' });

  const color = getOrAssignColor(room.state, ownerId);
  room.state.items.push({ id: crypto.randomBytes(6).toString('hex'), name, ownerId, ownerName, color });
  await saveRoom(room);
  broadcastState(room);
  res.status(201).json({ ok: true });
});

// Xoá 1 món
app.delete('/api/items/:id', async (req, res) => {
  const roomId = extractRoomId(req);
  const room = await getRoom(roomId);
  const item = room.state.items.find(i => i.id === req.params.id);
  if (!item) return res.status(404).json({ error: 'Không tìm thấy món này.' });

  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : null;
  const requesterOwnerId = req.headers['x-owner-id'] || '';
  const isOwner = requesterOwnerId && requesterOwnerId === item.ownerId;
  const admin = isValidTokenForRoom(token, roomId);

  if (!isOwner && !admin) {
    return res.status(403).json({ error: 'Bạn chỉ có thể xoá món do chính mình thêm.' });
  }

  room.state.items = room.state.items.filter(i => i.id !== req.params.id);
  await saveRoom(room);
  broadcastState(room);
  res.json({ ok: true });
});

// Xoá toàn bộ danh sách món (chỉ admin)
app.post('/api/reset', requireAdmin, async (req, res) => {
  const room = await getRoom(extractRoomId(req));
  room.state.items = [];
  room.state.lastSpin = null;
  await saveRoom(room);
  broadcastState(room);
  res.json({ ok: true });
});

// Quay random (chỉ admin, có cooldown 7.8s khớp animation)
app.post('/api/spin', requireAdmin, async (req, res) => {
  const room = await getRoom(extractRoomId(req));
  const now = Date.now();
  if (now - room.lastSpinAt < SPIN_COOLDOWN_MS) {
    return res.status(429).json({ error: 'Vòng quay đang quay, vui lòng chờ giây lát.' });
  }
  if (room.state.items.length < 2) {
    return res.status(400).json({ error: 'Cần ít nhất 2 món để quay.' });
  }

  room.lastSpinAt = now;
  const enrichedItems = room.state.items.map(i => enrichItem(room.state, i));
  const winnerIndex = crypto.randomInt(0, enrichedItems.length);
  const winner = enrichedItems[winnerIndex];

  room.state.spinId += 1;
  room.state.lastSpin = {
    spinId: room.state.spinId,
    winnerId: winner.id,
    winnerName: winner.name,
    winnerOwnerName: winner.ownerName || null,
    winnerColor: winner.color,
    winnerIndex,
    itemsSnapshot: enrichedItems,
    timestamp: now
  };
  room.state.history.unshift({
    spinId: room.state.spinId,
    winnerName: winner.name,
    winnerOwnerName: winner.ownerName || null,
    winnerColor: winner.color,
    totalItems: enrichedItems.length,
    timestamp: now
  });
  if (room.state.history.length > MAX_HISTORY) room.state.history.length = MAX_HISTORY;

  await saveRoom(room);
  broadcastState(room);
  res.json({ ok: true });
});

// Gửi tin nhắn chat
app.post('/api/chat', publicActionLimiter, async (req, res) => {
  const text = typeof req.body?.text === 'string' ? req.body.text.trim() : '';
  const name = typeof req.body?.name === 'string' ? req.body.name.trim().slice(0, 30) : '';
  const ownerId = typeof req.body?.ownerId === 'string' ? req.body.ownerId.trim().slice(0, 64) : '';

  if (!name) return res.status(400).json({ error: 'Thiếu tên người gửi.' });
  if (!ownerId) return res.status(400).json({ error: 'Thiếu định danh người dùng.' });
  if (!text) return res.status(400).json({ error: 'Tin nhắn không được để trống.' });
  if (text.length > 300) return res.status(400).json({ error: 'Tin nhắn quá dài (tối đa 300 ký tự).' });

  const room = await getRoom(extractRoomId(req));
  const color = getOrAssignColor(room.state, ownerId);
  room.state.chat.push({ id: crypto.randomBytes(6).toString('hex'), name, ownerId, color, text, timestamp: Date.now() });
  if (room.state.chat.length > MAX_CHAT) room.state.chat.shift();
  await saveRoom(room);
  broadcastState(room);
  res.status(201).json({ ok: true });
});

(async () => {
  await getRoom(DEFAULT_ROOM_ID);
  server.listen(PORT, () => {
    console.log(`Food Wheel server (Multi-Room WebSocket + ${redis ? 'Upstash Redis' : 'In-Memory'}) đang chạy tại http://localhost:${PORT}`);
    console.log(`Mật khẩu admin mặc định: ${ADMIN_PASSWORD === 'admin123' ? '"admin123" (MẶC ĐỊNH - hãy đổi qua biến môi trường ADMIN_PASSWORD!)' : '(đã đặt qua biến môi trường)'}`);
  });
})();
