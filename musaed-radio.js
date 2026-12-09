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
    const isAdmin = !!(a && a === admin);
    const mode = (await this.state.storage.get('mode')) || 'open';
    const approved = (await this.state.storage.get('approved')) || [];
    const pending = mode === 'approve' && !isAdmin && !approved.includes(m);
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ m, hello: null, call: false, pending, admin: isAdmin });
    if (pending) {
      this.send(server, JSON.stringify({ t: 'pending' }));
      this.toAdmins(JSON.stringify({ t: 'req', m }));
      return new Response(null, { status: 101, webSocket: client });
    }
    this.admit(server, m, isAdmin, mode);
    return new Response(null, { status: 101, webSocket: client });
  }

  toAdmins(data) {
    for (const s of this.members()) {
      const x = s.deserializeAttachment();
      if (x && x.admin) this.send(s, data);
    }
  }

  // يُدخل العضو إلى القناة فعلياً: يرسل له القائمة ويعلن انضمامه
  admit(server, m, isAdmin, mode) {
    const ids = [];
    for (const s of this.members()) {
      const at = s.deserializeAttachment();
      if (at && at.m !== m && !at.pending) {
        ids.push(at.m);
        if (at.hello) this.send(server, JSON.stringify({ t: 'sec', m: at.m, e: at.hello }));
      }
    }
    this.send(server, JSON.stringify({ t: 'list', ids, talk: this.talker ? this.talker.m : '', admin: isAdmin, mode }));
    const me = server.deserializeAttachment() || {};
    if (me.hello) this.bcast(server, JSON.stringify({ t: 'sec', m, e: me.hello }));
    this.bcast(server, JSON.stringify({ t: 'join', m }));
    if (isAdmin) {
      for (const s of this.members()) {
        const x = s.deserializeAttachment();
        if (x && x.pending) {
          this.send(server, JSON.stringify({ t: 'req', m: x.m }));
          if (x.hello) this.send(server, JSON.stringify({ t: 'sec', m: x.m, e: x.hello, p: true }));
        }
      }
    }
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
      if (at.pending) {
        // عضو بانتظار الموافقة: رسالة تعريفه وردوده تصل للمدير فقط
        if (j.t === 'sec' && typeof j.e === 'string' && j.e.length < 4000) {
          if (j.h) {
            at.hello = j.e;
            ws.serializeAttachment(at);
          }
          this.toAdmins(JSON.stringify({ t: 'sec', m: at.m, e: j.e, p: true }));
        } else if (j.t === 'dm' && typeof j.e === 'string' && j.e.length < 2000) {
          this.toAdmins(JSON.stringify({ t: 'dm', m: at.m, e: j.e }));
        }
        return;
      }
      if (j.t === 'sec' && typeof j.e === 'string' && j.e.length < 4000) {
        if (j.h) {
          at.hello = j.e;
          ws.serializeAttachment(at);
        }
        this.bcast(ws, JSON.stringify({ t: 'sec', m: at.m, e: j.e }));
      } else if (j.t === 'dm' && typeof j.e === 'string' && j.e.length < 2000) {
        if (at.admin && j.m) {
          const target = String(j.m).toLowerCase();
          for (const s of this.members()) {
            const x = s.deserializeAttachment();
            if (x && x.m === target) this.send(s, JSON.stringify({ t: 'dm', m: at.m, e: j.e }));
          }
        } else if (!at.admin) {
          this.toAdmins(JSON.stringify({ t: 'dm', m: at.m, e: j.e }));
        }
      } else if (j.t === 'mode' || j.t === 'accept' || j.t === 'reject') {
        const admin = await this.state.storage.get('admin');
        if (!admin || j.a !== admin) return;
        if (j.t === 'mode') {
          const v = j.v === 'approve' ? 'approve' : 'open';
          await this.state.storage.put('mode', v);
          const approved = (await this.state.storage.get('approved')) || [];
          if (v === 'approve') {
            // الأعضاء الموجودون الآن يبقون مقبولين
            for (const s of this.members()) {
              const x = s.deserializeAttachment();
              if (x && !x.pending && !approved.includes(x.m)) approved.push(x.m);
            }
            await this.state.storage.put('approved', approved.slice(-300));
          } else {
            // رجع القبول المباشر: يدخل كل من ينتظر
            for (const s of this.members()) {
              const x = s.deserializeAttachment();
              if (x && x.pending) {
                x.pending = false;
                s.serializeAttachment(x);
                this.send(s, JSON.stringify({ t: 'ok' }));
                this.admit(s, x.m, false, v);
              }
            }
          }
          this.toAdmins(JSON.stringify({ t: 'mode', v }));
        } else {
          const target = String(j.m || '').toLowerCase();
          if (!/^[0-9a-f]{8}$/.test(target)) return;
          for (const s of this.members()) {
            const x = s.deserializeAttachment();
            if (!x || x.m !== target || !x.pending) continue;
            if (j.t === 'accept') {
              const approved = (await this.state.storage.get('approved')) || [];
              if (!approved.includes(target)) approved.push(target);
              await this.state.storage.put('approved', approved.slice(-300));
              x.pending = false;
              s.serializeAttachment(x);
              this.send(s, JSON.stringify({ t: 'ok' }));
              this.admit(s, target, false, 'approve');
            } else {
              const banned = (await this.state.storage.get('banned')) || [];
              if (!banned.includes(target)) banned.push(target);
              await this.state.storage.put('banned', banned);
              this.send(s, JSON.stringify({ t: 'rejected' }));
              try {
                s.close(4002, 'rejected');
              } catch (_) {}
            }
          }
          this.toAdmins(JSON.stringify({ t: 'reqdone', m: target }));
        }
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
    if (at.pending) return;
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
    if (at.pending) {
      this.toAdmins(JSON.stringify({ t: 'reqdone', m: at.m }));
      return;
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
