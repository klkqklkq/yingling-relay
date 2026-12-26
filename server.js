/*
 * 英灵棋决联机转发服务（部署到 Render 免费版）
 * 单端口：HTTP 健康检查 + WebSocket 房间转发
 * 语义与公共 MQTT 中继一致：房间内广播（含发送者回声），游戏逻辑仍在玩家设备上运行
 */
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_ROOM = 8;
const ROOM_IDLE_MS = 30 * 60 * 1000;

const rooms = new Map();

function roomOf(name) {
  let r = rooms.get(name);
  if (!r) { r = { members: new Set(), lastActive: Date.now() }; rooms.set(name, r); }
  r.lastActive = Date.now();
  return r;
}

const server = http.createServer((req, res) => {
  if (req.url === '/healthz' || req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.room = null;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (buf) => {
    let m;
    try { m = JSON.parse(buf.toString()); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;

    if (m.t === 'join') {
      const name = String(m.room || '').replace(/[^0-9a-zA-Z]/g, '').slice(0, 16);
      if (!name) return;
      const r = roomOf(name);
      if (r.members.size >= MAX_ROOM && !r.members.has(ws)) {
        try { ws.send(JSON.stringify({ t: 'full' })); } catch (e) {}
        return;
      }
      if (ws.room && ws.room !== name) {
        const old = rooms.get(ws.room);
        if (old) { old.members.delete(ws); if (!old.members.size) rooms.delete(ws.room); }
      }
      ws.room = name;
      r.members.add(ws);
      try { ws.send(JSON.stringify({ t: 'joined-room', room: name })); } catch (e) {}
      return;
    }

    if (m.t === 'pub' && ws.room) {
      const r = rooms.get(ws.room);
      if (!r) return;
      r.lastActive = Date.now();
      const payload = JSON.stringify({ t: 'msg', d: String(m.d).slice(0, 256 * 1024) });
      for (const peer of r.members) {
        if (peer.readyState === 1) { try { peer.send(payload); } catch (e) {} }
      }
      return;
    }
  });

  ws.on('close', () => {
    if (!ws.room) return;
    const r = rooms.get(ws.room);
    if (r) { r.members.delete(ws); if (!r.members.size) rooms.delete(ws.room); }
  });
});

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) { try { ws.terminate(); } catch (e) {} return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
}, 30000);

setInterval(() => {
  const now = Date.now();
  for (const [name, r] of rooms) {
    if (!r.members.size && now - r.lastActive > ROOM_IDLE_MS) rooms.delete(name);
  }
}, 5 * 60 * 1000);

server.listen(PORT, () => {
  console.log('relay listening on', PORT);
});
