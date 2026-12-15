// WhoLiked clone — Cloudflare Worker + Durable Object (une instance par salon)
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/ws\/([A-Z0-9]{4,8})$/);
    if (m) return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(req);
    if (url.pathname === "/resolve") return resolve(url.searchParams.get("u"));
    return env.ASSETS.fetch(req);
  },
};

// Transforme un lien court TikTok (vm.tiktok.com/xxx) en ID de vidéo
async function resolve(u) {
  const json = (o) => new Response(JSON.stringify(o), { headers: { "content-type": "application/json" } });
  try {
    const url = new URL(u);
    if (!/(^|\.)tiktok\.com$/.test(url.hostname)) return json({ id: null });
    const r = await fetch(url, { redirect: "follow", headers: { "user-agent": "Mozilla/5.0" } });
    let id = (r.url.match(/\/video\/(\d{8,})/) || [])[1];
    if (!id) id = ((await r.text()).match(/\/video\/(\d{8,})/) || [])[1];
    return json({ id: id || null });
  } catch { return json({ id: null }); }
}

const EMOJIS = ["😂", "💀", "😳", "🔥", "😭", "👀", "🤡", "❤️"];
const shuffle = (a) => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };

export class Room {
  constructor(ctx) {
    this.ctx = ctx;
    this.players = new Map(); // id -> {id,name,score,links,on}
    this.socks = new Map();   // id -> ws
    this.host = null; this.phase = "lobby"; this.cfg = { rounds: 15, time: 20 };
    this.queue = []; this.r = 0; this.cur = null; this.timer = null;
  }

  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("ws only", { status: 426 });
    const [client, s] = Object.values(new WebSocketPair());
    s.accept();
    let pid = null;
    s.addEventListener("message", (e) => {
      let m; try { m = JSON.parse(e.data); } catch { return; }
      if (m.t === "join") pid = this.join(s, m);
      else if (pid) this.on(pid, m);
    });
    const close = () => {
      if (!pid || this.socks.get(pid) !== s) return;
      this.socks.delete(pid);
      const p = this.players.get(pid); if (p) p.on = false;
      if (this.host === pid) this.host = ([...this.players.values()].find((p) => p.on) || {}).id || null;
      this.check(); this.push();
    };
    s.addEventListener("close", close); s.addEventListener("error", close);
    return new Response(null, { status: 101, webSocket: client });
  }

  join(s, m) {
    const pid = String(m.pid || "").slice(0, 40);
    if (!pid) return null;
    let p = this.players.get(pid);
    if (!p) {
      if (this.players.size >= 24) { s.send(JSON.stringify({ t: "err", msg: "Salon plein (24 max)" })); return null; }
      p = { id: pid, name: "", score: 0, links: [], on: true };
      this.players.set(pid, p);
    }
    p.name = String(m.name || "Joueur").trim().slice(0, 20) || "Joueur";
    p.on = true;
    if (Array.isArray(m.links) && this.phase === "lobby") p.links = this.clean(m.links);
    const old = this.socks.get(pid); if (old && old !== s) try { old.close(); } catch {}
    this.socks.set(pid, s);
    if (!this.host) this.host = pid;
    this.push();
    return pid;
  }

  clean(arr) { return [...new Set(arr.map(String).filter((x) => /^\d{8,25}$/.test(x)))].slice(0, 500); }

  on(pid, m) {
    const p = this.players.get(pid); const isHost = pid === this.host;
    switch (m.t) {
      case "links": if (this.phase === "lobby" && Array.isArray(m.links)) { p.links = this.clean(m.links); this.push(); } break;
      case "cfg": if (isHost && this.phase === "lobby") {
        this.cfg.rounds = Math.min(100, Math.max(1, m.rounds | 0 || 15));
        this.cfg.time = Math.min(90, Math.max(5, m.time | 0 || 20)); this.push(); } break;
      case "start": if (isHost && this.phase === "lobby") this.start(); break;
      case "vote": if (this.phase === "vote" && !this.cur.votes[pid] && this.players.has(m.target)) {
        this.cur.votes[pid] = { t: m.target, at: Date.now() }; this.check(); this.push(); } break;
      case "next": if (isHost && this.phase === "reveal") this.nextRound(); break;
      case "skip": if (isHost && this.phase === "vote") this.reveal(); break;
      case "end": if (isHost && this.phase !== "lobby") { clearTimeout(this.timer); this.phase = "end"; this.push(); } break;
      case "lobby": if (isHost && this.phase === "end") { this.phase = "lobby"; this.cur = null; this.push(); } break;
      case "kick": if (isHost && m.id !== pid && this.players.has(m.id)) {
        const k = this.socks.get(m.id); if (k) { k.send(JSON.stringify({ t: "kicked" })); k.close(); }
        this.socks.delete(m.id); this.players.delete(m.id); this.push(); } break;
      case "react": if (EMOJIS.includes(m.e)) this.send({ t: "react", e: m.e, n: p.name }); break;
    }
  }

  start() {
    const owners = [...this.players.values()].filter((p) => p.links.length);
    if (owners.length < 2) return this.sendTo(this.host, { t: "err", msg: "Il faut au moins 2 joueurs avec des likes" });
    const pools = new Map(owners.map((p) => [p.id, shuffle([...p.links])]));
    // Tour équilibré : chaque joueur passe une fois par cycle
    this.queue = [];
    while (this.queue.length < this.cfg.rounds) {
      const ready = shuffle([...pools.keys()].filter((id) => pools.get(id).length));
      if (!ready.length) break;
      for (const id of ready) { if (this.queue.length >= this.cfg.rounds) break; this.queue.push({ owner: id, vid: pools.get(id).pop() }); }
    }
    for (const p of this.players.values()) p.score = 0;
    this.r = 0; this.nextRound();
  }

  nextRound() {
    clearTimeout(this.timer);
    if (this.r >= this.queue.length) { this.phase = "end"; this.cur = null; return this.push(); }
    this.cur = { ...this.queue[this.r++], votes: {}, gain: {}, ends: Date.now() + this.cfg.time * 1000 };
    this.phase = "vote";
    this.timer = setTimeout(() => this.reveal(), this.cfg.time * 1000);
    this.push();
  }

  check() {
    if (this.phase !== "vote") return;
    const online = [...this.players.values()].filter((p) => p.on);
    if (online.length && online.every((p) => this.cur.votes[p.id])) this.reveal();
  }

  reveal() {
    if (this.phase !== "vote") return;
    clearTimeout(this.timer);
    const c = this.cur, T = this.cfg.time * 1000, owner = this.players.get(c.owner);
    for (const [id, v] of Object.entries(c.votes)) {
      if (id === c.owner) continue;
      const p = this.players.get(id); if (!p) continue;
      if (v.t === c.owner) {
        const g = 100 + Math.round(50 * Math.max(0, c.ends - v.at) / T);
        p.score += g; c.gain[id] = g;
      } else if (owner) { owner.score += 30; c.gain[c.owner] = (c.gain[c.owner] || 0) + 30; }
    }
    this.phase = "reveal";
    this.timer = setTimeout(() => this.nextRound(), 10000);
    this.push();
  }

  view(me) {
    const c = this.cur, hide = this.phase === "vote";
    return {
      t: "state", me, host: this.host, phase: this.phase, cfg: this.cfg, r: this.r, total: this.queue.length,
      players: [...this.players.values()].map((p) => ({ id: p.id, name: p.name, score: p.score, on: p.on, n: p.links.length, voted: !!(c && c.votes[p.id]) })),
      cur: c && { vid: c.vid, ends: c.ends, now: Date.now(), owner: hide ? null : c.owner,
        votes: hide ? null : Object.fromEntries(Object.entries(c.votes).map(([k, v]) => [k, v.t])), gain: hide ? null : c.gain },
    };
  }
  push() { for (const [id, s] of this.socks) try { s.send(JSON.stringify(this.view(id))); } catch {} }
  send(o) { const d = JSON.stringify(o); for (const s of this.socks.values()) try { s.send(d); } catch {} }
  sendTo(id, o) { const s = this.socks.get(id); if (s) try { s.send(JSON.stringify(o)); } catch {} }
}
