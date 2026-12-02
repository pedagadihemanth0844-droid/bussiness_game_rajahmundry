// Tiny game server: serves the page and relays each room's game state over WebSocket.
const http = require("http"), fs = require("fs"), path = require("path"), os = require("os");
const { WebSocketServer } = require("ws");
const PORT = process.env.PORT || 3000;
const rooms = new Map();   // "games/ABCDE" -> latest game state
const subs = new Map();    // "games/ABCDE" -> Set of sockets
const hist = new Map();    // "games/ABCDE" -> last chat messages

const MIME = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".json": "application/json", ".webmanifest": "application/manifest+json", ".png": "image/png", ".svg": "image/svg+xml", ".ico": "image/x-icon" };
// Find the folder that holds index.html (public/, next to server.js, or a nested copy from a ZIP upload)
function findBase() {
  const skip = new Set(["node_modules", ".git"]);
  const queue = [[__dirname, 0]];
  const candidates = [];
  while (queue.length) {
    const [dir, depth] = queue.shift();
    if (fs.existsSync(path.join(dir, "index.html"))) candidates.push(dir);
    if (depth >= 3) continue;
    let items = []; try { items = fs.readdirSync(dir, { withFileTypes: true }); } catch {}
    items.forEach(d => { if (d.isDirectory() && !skip.has(d.name)) queue.push([path.join(dir, d.name), depth + 1]); });
  }
  return candidates.find(d => path.basename(d) === "public") || candidates[0] || path.join(__dirname, "public");
}
const base = findBase();
console.log("Serving the game from: " + base);
const server = http.createServer((req, res) => {
  let u; try { u = decodeURIComponent((req.url || "/").split("?")[0]); } catch { u = "/"; }
  if (u === "/") u = "/index.html";
  const f = path.normalize(path.join(base, u));
  if (!f.startsWith(base)) { res.writeHead(403); return res.end("Forbidden"); }
  fs.readFile(f, (err, data) => {
    if (err) {
      res.writeHead(404, { "Content-Type": "text/plain" });
      return res.end(u === "/index.html" ? "index.html was not found on the server. Looked in: " + base : "Not found");
    }
    const ext = path.extname(f);
    res.writeHead(200, { "Content-Type": MIME[ext] || "application/octet-stream", "Cache-Control": (u === "/sw.js" || u === "/index.html") ? "no-cache" : "public, max-age=86400" });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 200 * 1024 });
wss.on("error", () => {}); // port errors are handled in start()

function broadcast(p, d) {
  const msg = JSON.stringify({ t: "snap", p, d });
  (subs.get(p) || []).forEach(w => w.readyState === 1 && w.send(msg));
}

wss.on("connection", ws => {
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const p = String(m.p || "").slice(0, 40);
    if (m.t === "get") {
      ws.send(JSON.stringify({ t: "got", k: m.k, d: rooms.get(p) || null }));
    } else if (m.t === "sub") {
      if (!subs.has(p)) subs.set(p, new Set());
      subs.get(p).add(ws);
      const d = rooms.get(p);
      if (d) ws.send(JSON.stringify({ t: "snap", p, d }));
      (hist.get(p) || []).forEach(c => ws.send(JSON.stringify(c)));
    } else if (m.t === "chat") {
      if (!(subs.get(p) && subs.get(p).has(ws))) return;
      const c = { t: "chat", p, i: String(m.i || "").slice(0, 40), n: String(m.n || "?").slice(0, 12), c: String(m.c || "#fff").slice(0, 9), x: String(m.x || "").slice(0, 140) };
      if (!c.x) return;
      const h = hist.get(p) || []; h.push(c); if (h.length > 50) h.shift(); hist.set(p, h);
      const msg = JSON.stringify(c); subs.get(p).forEach(w => w.readyState === 1 && w.send(msg));
    } else if (m.t === "set" && m.d && typeof m.d === "object") {
      const cur = rooms.get(p);
      if (!cur || m.d.v > cur.v) { rooms.set(p, m.d); broadcast(p, m.d); }   // newer version wins
      else ws.send(JSON.stringify({ t: "snap", p, d: cur }));                // stale write: resync sender
    }
  });
  ws.on("close", () => subs.forEach(s => s.delete(ws)));
});

// keep connections alive on hosts that close idle sockets
setInterval(() => wss.clients.forEach(w => w.readyState === 1 && w.ping()), 25000);

function start(port) {
  server.once("error", e => {
    if (e.code === "EADDRINUSE") { console.log("Port " + port + " is busy, trying " + (port + 1) + "..."); start(port + 1); }
    else throw e;
  });
  server.listen(port, "0.0.0.0", () => {
    console.log("\nBusiness Rajahmundry server running!");
    console.log("  This computer :  http://localhost:" + port);
    Object.values(os.networkInterfaces()).flat().filter(i => i.family === "IPv4" && !i.internal)
      .forEach(i => console.log("  Friends on same Wi-Fi :  http://" + i.address + ":" + port));
  });
}
start(Number(PORT));
