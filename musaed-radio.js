// خدمة «اللاسلكي» على Cloudflare Workers (Durable Objects)
// كل قناة كائن مستقل يمسك اتصالات الأعضاء. الخدمة لا ترى الصوت ولا الأسماء ولا المواقع: الكل مشفّر في أجهزة الأعضاء.
export class Channel {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.talker = null; // { m, at }
  }

  members() {
    return this.state.getWebSockets();
  }

  send(ws, data) {
    try {
      ws.send(data);
    } catch (_) {}
  }

  bcast(from, data) {
    for (const s of this.members()) {
      if (s === from) continue;
      this.send(s, data);
    }
  }

  bcastAll(data) {
    for (const s of this.members()) this.send(s, data);
  }

  async fetch(req) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 400 });
    const url = new URL(req.url);
    const m = (url.searchParams.get('m') || '').toLowerCase();
    if (!/^[0-9a-f]{8}$/.test(m)) return new Response('bad member', { status: 400 });
    const a = url.searchParams.get('a') || '';
    let admin = await this.state.storage.get('admin');
    if (!admin && a) {
      admin = a;
      await this.state.storage.put('admin', a);
    }
    const banned = (await this.state.storage.get('banned')) || [];
    if (banned.includes(m)) return new Response('banned', { status: 403 });
    for (const s of this.members()) {
      const at = s.deserializeAttachment();
      if (at && at.m === m) {
        try {
          s.close(4000, 'replaced');
        } catch (_) {}
      }
    }
    if (this.members().length >= 100) return new Response('full', { status: 429 });
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ m, hello: null, call: false });
    const ids = [];
    for (const s of this.members()) {
      const at = s.deserializeAttachment();
      if (at && at.m !== m) {
        ids.push(at.m);
        if (at.hello) this.send(server, JSON.stringify({ t: 'sec', m: at.m, e: at.hello }));
      }
    }
    this.send(server, JSON.stringify({ t: 'list', ids, talk: this.talker ? this.talker.m : '', admin: !!(a && a === admin) }));
    this.bcast(server, JSON.stringify({ t: 'join', m }));
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, msg) {
    const at = ws.deserializeAttachment() || {};
    if (typeof msg === 'string') {
      let j;
      try {
        j = JSON.parse(msg);
      } catch (_) {
        return;
      }
      if (j.t === 'sec' && typeof j.e === 'string' && j.e.length < 4000) {
        if (j.h) {
          at.hello = j.e;
          ws.serializeAttachment(at);
        }
        this.bcast(ws, JSON.stringify({ t: 'sec', m: at.m, e: j.e }));
      } else if (j.t === 'ptt') {
        const now = Date.now();
        if (j.on) {
          if (this.talker && this.talker.m !== at.m && now - this.talker.at < 60000) {
            this.send(ws, JSON.stringify({ t: 'busy' }));
            return;
          }
          this.talker = { m: at.m, at: now };
          this.bcastAll(JSON.stringify({ t: 'talk', m: at.m, on: true }));
        } else if (this.talker && this.talker.m === at.m) {
          this.talker = null;
          this.bcastAll(JSON.stringify({ t: 'talk', m: at.m, on: false }));
        }
      } else if (j.t === 'call') {
        at.call = !!j.on;
        ws.serializeAttachment(at);
        this.bcastAll(JSON.stringify({ t: 'call', m: at.m, on: at.call }));
      } else if (j.t === 'kick') {
        const admin = await this.state.storage.get('admin');
        if (!admin || j.a !== admin) return;
        const target = String(j.m || '').toLowerCase();
        if (!/^[0-9a-f]{8}$/.test(target) || target === at.m) return;
        const banned = (await this.state.storage.get('banned')) || [];
        if (!banned.includes(target)) banned.push(target);
        await this.state.storage.put('banned', banned);
        for (const s of this.members()) {
          const x = s.deserializeAttachment();
          if (x && x.m === target) {
            this.send(s, JSON.stringify({ t: 'kicked' }));
            try {
              s.close(4001, 'kicked');
            } catch (_) {}
          }
        }
        this.bcastAll(JSON.stringify({ t: 'left', m: target }));
      }
      return;
    }
    // صوت مشفّر: يُمرَّر فقط من المتحدث الحالي أو من عضو في مكالمة
    const isTalker = this.talker && this.talker.m === at.m;
    if (!isTalker && !at.call) return;
    const idb = new TextEncoder().encode(at.m);
    const body = new Uint8Array(msg);
    const out = new Uint8Array(8 + body.byteLength);
    out.set(idb, 0);
    out.set(body, 8);
    this.bcast(ws, out);
  }

  async webSocketClose(ws) {
    const at = ws.deserializeAttachment() || {};
    if (this.talker && this.talker.m === at.m) {
      this.talker = null;
      this.bcastAll(JSON.stringify({ t: 'talk', m: at.m, on: false }));
    }
    this.bcastAll(JSON.stringify({ t: 'left', m: at.m }));
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname !== '/radio') return new Response('ok');
    const c = url.searchParams.get('c') || '';
    if (!/^[0-9a-f]{32}$/.test(c)) return new Response('bad channel', { status: 400 });
    return env.CHANNEL.get(env.CHANNEL.idFromName(c)).fetch(req);
  },
};
