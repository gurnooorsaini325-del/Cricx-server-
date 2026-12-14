const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const crypto = require("crypto");

const PORT = Number(process.env.PORT || 8787);
const MAX_MESSAGE = 16 * 1024;
const queues = { h2h: [], super_over: [] };
const rooms = new Map();
const clients = new Map();

function send(ws, type, data = {}) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type, ...data }));
  }
}
function cleanName(value) {
  if (typeof value !== "string") return "Player";
  return value.replace(/[<>]/g, "").trim().slice(0, 18) || "Player";
}
function makeCode() {
  return crypto.randomBytes(3).toString("hex").toUpperCase();
}
function removeFromQueue(ws) {
  for (const mode of Object.keys(queues)) {
    queues[mode] = queues[mode].filter(item => item.ws !== ws);
  }
}
function leaveRoom(ws) {
  const info = clients.get(ws);
  if (!info || !info.roomCode) return;
  const room = rooms.get(info.roomCode);
  info.roomCode = null;
  if (!room) return;
  room.players = room.players.filter(p => p.ws !== ws);
  for (const player of room.players) {
    send(player.ws, "opponent_left", { roomCode: room.code });
    const other = clients.get(player.ws);
    if (other) other.roomCode = null;
  }
  rooms.delete(room.code);
}
function createRoom(mode, first, second, isPrivate = false) {
  let code = makeCode();
  while (rooms.has(code)) code = makeCode();
  const room = {
    code, mode, isPrivate,
    createdAt: Date.now(),
    players: [first, second].filter(Boolean)
  };
  rooms.set(code, room);
  for (let i = 0; i < room.players.length; i++) {
    const p = room.players[i];
    const info = clients.get(p.ws);
    if (info) info.roomCode = code;
    send(p.ws, "match_found", {
      roomCode: code, mode, playerNumber: i + 1,
      opponent: room.players[1 - i]?.name || "Waiting for opponent"
    });
  }
  return room;
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") {
    res.writeHead(204); return res.end();
  }
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({
      name: "CRICX Multiplayer Server",
      status: "online",
      websocket: "available",
      activeRooms: rooms.size,
      queuedPlayers: queues.h2h.length + queues.super_over.length
    }));
  }
  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "Not found" }));
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE });
wss.on("connection", (ws) => {
  clients.set(ws, { name: "Player", roomCode: null });
  send(ws, "connected", { message: "Connected to CRICX server" });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); }
    catch { return send(ws, "error", { message: "Message must be valid JSON" }); }

    const info = clients.get(ws);
    if (!info || !msg || typeof msg.type !== "string") return;

    if (msg.type === "hello") {
      info.name = cleanName(msg.name);
      return send(ws, "hello_ok", { name: info.name });
    }

    if (msg.type === "find_match") {
      const mode = msg.mode === "super_over" ? "super_over" : "h2h";
      removeFromQueue(ws);
      leaveRoom(ws);
      const opponentIndex = queues[mode].findIndex(p => p.ws.readyState === WebSocket.OPEN);
      const me = { ws, name: info.name };
      if (opponentIndex >= 0) {
        const opponent = queues[mode].splice(opponentIndex, 1)[0];
        createRoom(mode, opponent, me);
      } else {
        queues[mode].push(me);
        send(ws, "searching", { mode, message: "Searching for an opponent" });
      }
      return;
    }

    if (msg.type === "cancel_search") {
      removeFromQueue(ws);
      return send(ws, "search_cancelled");
    }

    if (msg.type === "create_room") {
      const mode = msg.mode === "super_over" ? "super_over" : "h2h";
      leaveRoom(ws);
      const room = createRoom(mode, { ws, name: info.name }, null, true);
      return send(ws, "room_created", { roomCode: room.code, mode });
    }

    if (msg.type === "join_room") {
      const code = String(msg.roomCode || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room || !room.isPrivate) return send(ws, "error", { message: "Room not found" });
      if (room.players.length >= 2) return send(ws, "error", { message: "Room is full" });
      if (room.players.some(p => p.ws === ws)) return send(ws, "error", { message: "Already in room" });
      room.players.push({ ws, name: info.name });
      info.roomCode = code;
      for (let i = 0; i < room.players.length; i++) {
        const p = room.players[i];
        const other = room.players[1 - i];
        const otherInfo = clients.get(p.ws);
        if (otherInfo) otherInfo.roomCode = code;
        send(p.ws, "match_found", {
          roomCode: code, mode: room.mode, playerNumber: i + 1,
          opponent: other.name
        });
      }
      return;
    }

    if (msg.type === "game_action") {
      const room = rooms.get(info.roomCode);
      if (!room || room.players.length !== 2) return send(ws, "error", { message: "You are not in an active match" });
      const payload = msg.payload && typeof msg.payload === "object" ? msg.payload : {};
      for (const p of room.players) {
        if (p.ws !== ws) send(p.ws, "opponent_action", {
          from: info.name, action: String(msg.action || "update").slice(0, 40), payload
        });
      }
      return;
    }

    if (msg.type === "leave_room") {
      leaveRoom(ws);
      return send(ws, "left_room");
    }

    if (msg.type === "ping") return send(ws, "pong", { at: Date.now() });

    send(ws, "error", { message: "Unknown message type" });
  });

  ws.on("close", () => {
    removeFromQueue(ws);
    leaveRoom(ws);
    clients.delete(ws);
  });
  ws.on("error", () => {
    removeFromQueue(ws);
    leaveRoom(ws);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`CRICX server listening on port ${PORT}`);
});
