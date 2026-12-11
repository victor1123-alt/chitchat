const express = require("express");
const http = require("http");
const { randomBytes, randomInt } = require("crypto");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { serveClient: true, cors: { origin: true } });
const rooms = new Map();
const colors = ["#c084fc", "#67e8f9", "#fda4af", "#86efac", "#fcd34d", "#93c5fd"];
const names = ["Moss", "Comet", "Pebble", "Echo", "Clover", "Orbit", "Sunny", "River", "Pixel", "Sage", "Puddle", "Nova"];
const animalPhotos = [
  "https://images.unsplash.com/photo-1533738363-b7f9aef128ce?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1552053831-71594a27632d?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1517849845537-4d257902454a?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1533743983669-94fa5c4338ec?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1543852786-1cf6624b9987?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1560807707-8cc77767d783?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1526336024174-e58f5cdd8e13?auto=format&fit=crop&w=160&h=160&q=80",
  "https://images.unsplash.com/photo-1548199973-03cce0bbc87b?auto=format&fit=crop&w=160&h=160&q=80"
];
app.get("/health", (_req, res) => res.json({ ok: true, rooms: rooms.size }));
app.use(express.static("public"));

function makeIdentity() {
  return { name: `${names[randomInt(names.length)]}${randomInt(10, 100)}`, avatar: animalPhotos[randomInt(animalPhotos.length)], color: colors[randomInt(colors.length)] };
}
function roomSnapshot(room) {
  return { id: room.id, name: room.name, messages: room.messages, members: [...room.members.values()] };
}
function closeRoom(room, reason) {
  clearTimeout(room.hostDisconnectTimer);
  if (!rooms.delete(room.id)) return;
  room.messages.length = 0;
  io.to(room.id).emit("room:closed", { reason });
  io.in(room.id).socketsLeave(room.id);
}
io.on("connection", socket => {
  socket.on("room:create", (payload = {}, ack = () => {}) => {
    let id;
    do { id = randomBytes(4).toString("hex").toUpperCase(); } while (rooms.has(id));
    const identity = makeIdentity();
    const hostToken = randomBytes(24).toString("hex");
    const name = typeof payload?.name === "string" ? payload.name.trim().slice(0, 40) : "";
    const room = { id, name: name || "A little room", host: socket.id, hostToken, hostIdentity: identity, hostDisconnectTimer: null, members: new Map([[socket.id, identity]]), messages: [] };
    rooms.set(id, room);
    socket.join(id);
    ack({ ok: true, room: roomSnapshot(room), identity, hostToken });
    io.to(id).emit("room:update", roomSnapshot(room));
  });
  socket.on("room:resume", ({ roomId, hostToken } = {}, ack = () => {}) => {
    const room = rooms.get(String(roomId || "").trim().toUpperCase());
    if (!room || typeof hostToken !== "string" || hostToken !== room.hostToken) return ack({ ok: false, error: "This host session can’t be resumed. The room may have closed." });
    clearTimeout(room.hostDisconnectTimer);
    room.hostDisconnectTimer = null;
    room.host = socket.id;
    room.members.set(socket.id, room.hostIdentity);
    socket.join(room.id);
    ack({ ok: true, room: roomSnapshot(room), identity: room.hostIdentity, hostToken: room.hostToken, isHost: true });
    io.to(room.id).emit("room:update", roomSnapshot(room));
  });
  socket.on("room:join", (rawId, ack = () => {}) => {
    const id = typeof rawId === "string" ? rawId.trim().toUpperCase() : "";
    if (!/^[A-F0-9]{8}$/.test(id)) return ack({ ok: false, error: "Enter the 8-character room code." });
    const room = rooms.get(id);
    if (!room) return ack({ ok: false, error: "That room is not open. Check the ID or ask for a new one." });
    const identity = makeIdentity();
    room.members.set(socket.id, identity);
    socket.join(id);
    ack({ ok: true, room: roomSnapshot(room), identity });
    io.to(id).emit("room:update", roomSnapshot(room));
  });
  socket.on("room:message", (payload, ack = () => {}) => {
    const roomId = String(payload?.roomId || "").toUpperCase();
    const room = rooms.get(roomId);
    const identity = room?.members.get(socket.id);
    const text = typeof payload?.text === "string" ? payload.text.trim().slice(0, 2000) : "";
    if (!identity || !text) return ack({ ok: false, error: "Join an open room before sending a message." });
    const item = { id: randomBytes(8).toString("hex"), text, ...identity, time: Date.now() };
    room.messages.push(item);
    io.to(room.id).emit("room:message", item);
    ack({ ok: true });
  });
  socket.on("room:leave", ({ roomId } = {}, ack = () => {}) => {
    const room = rooms.get(String(roomId || "").toUpperCase());
    if (!room || !room.members.has(socket.id)) return ack({ ok: false });
    if (room.host === socket.id) closeRoom(room, "The host closed this room. Its messages are gone.");
    else { room.members.delete(socket.id); socket.leave(room.id); io.to(room.id).emit("room:update", roomSnapshot(room)); }
    ack({ ok: true });
  });
  socket.on("disconnect", () => {
    for (const room of [...rooms.values()]) {
      if (!room.members.has(socket.id)) continue;
      if (room.host === socket.id) {
        room.members.delete(socket.id);
        io.to(room.id).emit("room:update", roomSnapshot(room));
        clearTimeout(room.hostDisconnectTimer);
        room.hostDisconnectTimer = setTimeout(() => closeRoom(room, "The host left. This room and its messages are gone."), 8000);
      } else { room.members.delete(socket.id); io.to(room.id).emit("room:update", roomSnapshot(room)); }
    }
  });
});
const port = Number(process.env.PORT) || 4000;
server.listen(port, () => console.log(`ChitChat listening on http://localhost:${port}`));
