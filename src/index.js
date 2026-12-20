const CORS = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: { ...CORS, 'Access-Control-Allow-Methods': 'GET', 'Access-Control-Allow-Headers': '*' } });
    }
    if (url.pathname === '/relay/ping') {
      return new Response(JSON.stringify({ iron: 'thunder-relay', v: 1, host: 'cloudflare' }), { headers: { ...CORS, 'Content-Type': 'application/json' } });
    }
    if (url.pathname === '/relay') {
      if (request.headers.get('Upgrade') !== 'websocket') return new Response('Expected a WebSocket connection', { status: 426 });
      return env.HUB.get(env.HUB.idFromName('main')).fetch(request);
    }
    return new Response('Iron Thunder relay is running. Put this address into the game (Online page > Game server).', { headers: { ...CORS, 'Content-Type': 'text/plain' } });
  }
};

export class RelayHub {
  constructor(state, env) {
    this.peers = new Map();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const id = String(url.searchParams.get('id') || '').slice(0, 80);
    const tok = String(url.searchParams.get('tok') || '');
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    const send = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} };
    const p = { id, tok, ws: server, conns: new Map(), last: Date.now(), quiet: false };
    let registered = false;

    const drop = q => {
      if (this.peers.get(q.id) === q) this.peers.delete(q.id);
      q.conns.forEach((other, cid) => {
        const o = this.peers.get(other);
        if (o) { o.conns.delete(cid); send(o.ws, { t: 'x', from: q.id, cid }); }
      });
      q.conns.clear();
      try { q.ws.close(1000, 'bye'); } catch (e) {}
    };

    if (!id) { send(server, { t: 'taken' }); server.close(1000, 'no id'); return new Response(null, { status: 101, webSocket: client }); }
    const old = this.peers.get(id);
    if (old) {
      if (old.tok === tok || Date.now() - old.last > 90000) { old.quiet = true; drop(old); }
      else { send(server, { t: 'taken' }); server.close(1000, 'taken'); return new Response(null, { status: 101, webSocket: client }); }
    }
    this.peers.set(id, p); registered = true;
    send(server, { t: 'open', id });

    server.addEventListener('message', ev => {
      p.last = Date.now();
      let m;
      try { m = JSON.parse(typeof ev.data === 'string' ? ev.data : ''); } catch (e) { return; }
      if (!m || typeof m !== 'object' || m.t === 'h') return;
      const dst = this.peers.get(String(m.to || ''));
      switch (m.t) {
        case 'c':
          if (!dst || dst === p) { send(p.ws, { t: 'u', to: m.to, cid: m.cid }); return; }
          p.conns.set(m.cid, dst.id); dst.conns.set(m.cid, p.id);
          send(dst.ws, { t: 'c', from: p.id, cid: m.cid });
          return;
        case 'a':
        case 'd':
          if (!dst || p.conns.get(m.cid) !== dst.id) { send(p.ws, { t: 'x', from: m.to, cid: m.cid }); return; }
          send(dst.ws, m.t === 'a' ? { t: 'a', from: p.id, cid: m.cid } : { t: 'd', from: p.id, cid: m.cid, m: m.m });
          return;
        case 'x':
          p.conns.delete(m.cid);
          if (dst) { dst.conns.delete(m.cid); send(dst.ws, { t: 'x', from: p.id, cid: m.cid }); }
          return;
      }
    });
    const gone = () => { if (registered) { registered = false; drop(p); } };
    server.addEventListener('close', gone);
    server.addEventListener('error', gone);
    return new Response(null, { status: 101, webSocket: client });
  }
}
