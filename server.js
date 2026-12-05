// Mochy Jam server: relays small control messages between phones in a room.
// No audio goes through here; each phone plays the song itself.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  // health check for Render / Railway / Fly
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("mochy jam server ok");
});
const wss = new WebSocketServer({ server });

// roomId -> { host: ws, members: Set<ws>, state: {trackId, position, playing, receivedAt} | null }
const rooms = new Map();

const makeCode = () => "JAM-" + Math.floor(1000 + Math.random() * 9000);
const send = (ws, obj) => ws.readyState === 1 && ws.send(JSON.stringify(obj));
const broadcast = (room, obj, except) => room.members.forEach((m) => m !== except && send(m, obj));
// positions are sent with their age, so phone clocks never need to agree
const wireState = (st) => ({ trackId: st.trackId, position: st.position, playing: st.playing, age: Date.now() - st.receivedAt });

wss.on("connection", (ws) => {
  ws.roomId = null;
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === "create") {
      let id = makeCode();
      while (rooms.has(id)) id = makeCode();
      rooms.set(id, { host: ws, members: new Set([ws]), state: null });
      ws.roomId = id;
      return send(ws, { type: "created", roomId: id });
    }

    if (msg.type === "join") {
      const room = rooms.get(String(msg.roomId || "").toUpperCase());
      if (!room) return send(ws, { type: "error", reason: "room_not_found" });
      const id = String(msg.roomId).toUpperCase();
      room.members.add(ws);
      ws.roomId = id;
      send(ws, { type: "joined", roomId: id, state: room.state ? wireState(room.state) : null });
      send(ws, { type: "role", host: room.host === ws });
      return broadcast(room, { type: "members", count: room.members.size }, null);
    }

    const room = rooms.get(ws.roomId);
    if (!room) return;

    if (msg.type === "state" && msg.state && typeof msg.state.trackId === "string") {
      const { trackId, position, playing } = msg.state;
      room.state = { trackId, position: Number(position) || 0, playing: !!playing, receivedAt: Date.now() };
      broadcast(room, { type: "state", state: wireState(room.state) }, ws);
    }
  });

  ws.on("close", () => {
    const room = rooms.get(ws.roomId);
    if (!room) return;
    room.members.delete(ws);
    if (room.members.size === 0) return rooms.delete(ws.roomId);
    if (room.host === ws) {
      room.host = [...room.members][0]; // hand over to whoever is left
      send(room.host, { type: "role", host: true });
    }
    broadcast(room, { type: "members", count: room.members.size }, null);
  });
});

// drop dead connections so rooms don't linger
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, () => console.log("Jam server listening on", PORT));
