const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const cors = require("cors");

const app = express();
app.use(cors());
app.get("/health", (_, res) => res.status(200).send("ok"));

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

/**
 * rooms = {
 *   roomId: Map<clientId, ws>
 * }
 */
const rooms = new Map();

function safeSend(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function broadcast(roomId, fromClientId, obj) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [clientId, sock] of room.entries()) {
    if (clientId !== fromClientId) safeSend(sock, obj);
  }
}

wss.on("connection", (ws) => {
  let roomId = null;
  let clientId = null;

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); }
    catch { return safeSend(ws, { type: "error", error: "bad_json" }); }

    // join: {type:"join", roomId:"abc", clientId:"u123"}
    if (msg.type === "join") {
      roomId = String(msg.roomId || "").trim();
      clientId = String(msg.clientId || "").trim();
      if (!roomId || !clientId) return safeSend(ws, { type: "error", error: "missing_room_or_client" });

      if (!rooms.has(roomId)) rooms.set(roomId, new Map());
      const room = rooms.get(roomId);

      // notify existing clients about new client
      broadcast(roomId, clientId, { type: "peer-joined", clientId });

      // send list of existing peers to the new client
      const peers = [...room.keys()];
      safeSend(ws, { type: "peers", peers });

      room.set(clientId, ws);
      return;
    }

    // relay: offer/answer/ice
    // {type:"signal", roomId, to, from, data:{...}}
    if (msg.type === "signal") {
      const rid = String(msg.roomId || "").trim();
      const to = String(msg.to || "").trim();
      const from = String(msg.from || "").trim();
      const data = msg.data;

      const room = rooms.get(rid);
      if (!room || !room.has(to)) return;

      const target = room.get(to);
      safeSend(target, { type: "signal", from, data });
      return;
    }
  });

  ws.on("close", () => {
    if (!roomId || !clientId) return;
    const room = rooms.get(roomId);
    if (!room) return;
    room.delete(clientId);
    broadcast(roomId, clientId, { type: "peer-left", clientId });
    if (room.size === 0) rooms.delete(roomId);
  });
});

const PORT = process.env.PORT || 10000;
server.listen(PORT, "0.0.0.0", () => {
  console.log("Signaling running on port", PORT);
});
