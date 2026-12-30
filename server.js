// 게임 파일 제공 + 방 만들기/입장 중계 (추가 설치 없이 node server.js 로 실행)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const FILES = { '/': 'index.html', '/index.html': 'index.html', '/net.js': 'net.js', '/touch.js': 'touch.js' };
const rooms = new Map(); // 방 번호 -> { max, peers: [방장, 참가자...] }

const server = http.createServer((req, res) => {
  const name = FILES[req.url.split('?')[0]];
  if (!name) { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, {
    'Content-Type': (name.endsWith('.js') ? 'text/javascript' : 'text/html') + '; charset=utf-8',
    'Cache-Control': 'no-cache'
  });
  fs.createReadStream(path.join(__dirname, name)).pipe(res);
});

function frame(op, data) {
  const n = data.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { head = Buffer.from([0x80 | op, 126, 0, 0]); head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, data]);
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');

  let buf = Buffer.alloc(0), room = null, code = '', id = -1, parts = [], alive = true;
  const c = { send: m => socket.writable && socket.write(frame(1, Buffer.from(JSON.stringify(m)))) };

  function leave() {
    if (!room) return;
    const r = room;
    room = null;
    if (id === 0) {
      rooms.delete(code);
      r.peers.forEach((p, i) => i && p && p.send({ t: 'closed' }));
    } else {
      r.peers[id] = null;
      r.peers[0].send({ t: 'left', id });
    }
  }

  function onMessage(m) {
    if (m.t === 'make' && !room) {
      if (rooms.has(m.code)) return c.send({ t: 'err', m: '이미 있는 방 번호입니다' });
      code = m.code; id = 0;
      room = { max: m.max === 4 ? 4 : 2, peers: [c] };
      rooms.set(code, room);
      c.send({ t: 'ok', id, max: room.max, code });
    } else if (m.t === 'join' && !room) {
      const r = rooms.get(m.code);
      if (!r) return c.send({ t: 'err', m: '그런 방이 없습니다' });
      let i = 1;
      while (i < r.max && r.peers[i]) i++;
      if (i >= r.max) return c.send({ t: 'err', m: '방이 가득 찼습니다' });
      room = r; code = m.code; id = i;
      r.peers[i] = c;
      c.send({ t: 'ok', id, max: r.max, code });
      r.peers[0].send({ t: 'peer', id });
    } else if (m.t === 'sig' && room) {
      const to = id === 0 ? room.peers[m.to] : room.peers[0];
      if (to) to.send({ t: 'sig', from: id, d: m.d });
    }
  }

  socket.on('data', chunk => {
    alive = true;
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const fin = buf[0] & 0x80, op = buf[0] & 15;
      let n = buf[1] & 127, o = 2;
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); o = 4; }
      else if (n === 127) return socket.destroy();
      if (!(buf[1] & 128) || n > 65536) return socket.destroy();
      if (buf.length < o + 4 + n) return;
      const mask = buf.subarray(o, o + 4);
      const data = Buffer.from(buf.subarray(o + 4, o + 4 + n));
      for (let i = 0; i < n; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(o + 4 + n);
      if (op === 8) return socket.end(frame(8, Buffer.alloc(0)));
      if (op === 9) socket.write(frame(10, data));
      if (op > 2) continue;
      parts.push(data);
      if (parts.reduce((s, p) => s + p.length, 0) > 65536) return socket.destroy();
      if (!fin) continue;
      const text = Buffer.concat(parts).toString();
      parts = [];
      try { onMessage(JSON.parse(text)); } catch (e) { console.error(e.message); }
    }
  });

  // 끊긴 연결 정리 (25초마다 확인)
  const timer = setInterval(() => {
    if (!alive) return socket.destroy();
    alive = false;
    socket.write(frame(9, Buffer.alloc(0)));
  }, 25000);
  socket.on('error', () => {});
  socket.on('end', () => socket.end());
  socket.on('close', () => { clearInterval(timer); leave(); });
});

server.listen(process.env.PORT || 3000, () => console.log('server on ' + (process.env.PORT || 3000)));
