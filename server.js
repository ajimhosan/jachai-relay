const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;

const clients = new Map();
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/test') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(`
      <!DOCTYPE html>
      <html>
      <body style="background:#050811;color:#00e5ff;font-family:monospace;padding:20px;font-size:16px;">
        <h2>Jachai RadioLink WSS Tester</h2>
        <div id="log">Connecting to wss://${req.headers.host}...</div>
        <script>
          const log = (msg) => document.getElementById('log').innerHTML += '<br>' + msg;
          const ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host);
          ws.onopen = () => {
            log('<b style="color:#00ff88">✅ SUCCESS: WSS CONNECTED!</b>');
            ws.send(JSON.stringify({ type: 'PING', t: Date.now() }));
          };
          ws.onmessage = (e) => log('📩 ' + e.data);
          ws.onerror = () => log('<b style="color:#ff4466">❌ ERROR: Tunnel blocked WSS!</b>');
          ws.onclose = (e) => log('<b style="color:#ffaa00">⚠️ CLOSED (' + e.code + ')</b>');
        </script>
      </body>
      </html>
    `);
    return;
  }

  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({
    app: 'Jachai RadioLink Relay',
    status: 'ONLINE',
    activeUsers: clients.size
  }));
});

function sendWsFrame(socket, opcode, payloadBuffer) {
  if (!socket || socket.destroyed || !socket.writable) return;
  const len = payloadBuffer.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  try {
    socket.write(Buffer.concat([header, payloadBuffer]));
  } catch (_) {}
}

function sendJson(socket, obj) {
  sendWsFrame(socket, 0x1, Buffer.from(JSON.stringify(obj), 'utf8'));
}

function joinRoom(clientId, newRoom) {
  const client = clients.get(clientId);
  if (!client) return;

  if (client.room && rooms.has(client.room)) {
    rooms.get(client.room).delete(clientId);
    if (rooms.get(client.room).size === 0) rooms.delete(client.room);
    else broadcastRoomCount(client.room);
  }

  client.room = newRoom;
  if (!rooms.has(newRoom)) rooms.set(newRoom, new Set());
  rooms.get(newRoom).add(clientId);
  broadcastRoomCount(newRoom);
}

function broadcastRoomCount(room) {
  const members = rooms.get(room);
  if (!members) return;
  for (const id of members) {
    const c = clients.get(id);
    if (c) sendJson(c.socket, { type: 'ROOM_STATS', room, liveCount: members.size });
  }
}

function handleMessage(clientId, opcode, payload) {
  const sender = clients.get(clientId);
  if (!sender) return;

  if (opcode === 0x2) {
    const members = rooms.get(sender.room);
    if (!members) return;
    for (const peerId of members) {
      if (peerId === clientId) continue;
      const peer = clients.get(peerId);
      if (peer) sendWsFrame(peer.socket, 0x2, payload);
    }
    return;
  }

  if (opcode === 0x1) {
    try {
      const msg = JSON.parse(payload.toString('utf8'));
      if (msg.type === 'PING') {
        sendJson(sender.socket, { type: 'PONG', t: msg.t, totalOnline: clients.size });
      } else if (msg.type === 'JOIN') {
        sender.callsign = msg.callsign || sender.callsign;
        sender.division = msg.division || '';
        sender.district = msg.district || '';
        sender.thana = msg.thana || '';
        sender.postCode = msg.postCode || '';
        joinRoom(clientId, msg.room || 'GLOBAL');
      } else if (msg.type === 'SCAN_AREA') {
        const list = [];
        for (const [id, c] of clients.entries()) {
          if (id === clientId) continue;
          const matchDiv = !msg.division || c.division === msg.division;
          const matchDist = !msg.district || c.district === msg.district;
          const matchThana = !msg.thana || c.thana === msg.thana;
          const matchPost = !msg.postCode || c.postCode === msg.postCode;
          if (matchDiv && matchDist && (matchThana || matchPost)) {
            list.push({
              id: c.id,
              callsign: c.callsign,
              division: c.division,
              district: c.district,
              thana: c.thana,
              postCode: c.postCode,
              room: c.room
            });
          }
        }
        sendJson(sender.socket, { type: 'SCAN_RESULT', users: list });
      } else if (msg.type === 'DIRECT_CALL') {
        const target = clients.get(msg.targetId);
        if (target) {
          sendJson(target.socket, {
            type: 'INCOMING_DIRECT',
            fromId: clientId,
            fromCallsign: sender.callsign,
            directRoom: msg.directRoom
          });
        }
      } else if (msg.type === 'RING') {
        const members = rooms.get(sender.room);
        if (!members) return;
        for (const peerId of members) {
          if (peerId === clientId) continue;
          const peer = clients.get(peerId);
          if (peer) sendJson(peer.socket, { type: 'RING', from: sender.callsign, isSos: !!msg.isSos });
        }
      }
    } catch (_) {}
  }
}

server.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }

  socket.setNoDelay(true);
  socket.setKeepAlive(true, 15000);

  const acceptKey = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  const protoHeader = req.headers['sec-websocket-protocol']
    ? `Sec-WebSocket-Protocol: ${req.headers['sec-websocket-protocol'].split(',')[0].trim()}\r\n`
    : '';

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${acceptKey}\r\n` +
    protoHeader + '\r\n'
  );

  const clientId = 'u_' + Math.random().toString(36).slice(2, 10);
  clients.set(clientId, {
    socket,
    id: clientId,
    callsign: 'Unit-' + Math.floor(1000 + Math.random() * 9000),
    room: 'GLOBAL',
    division: '',
    district: '',
    thana: '',
    postCode: ''
  });

  console.log(`[+] CONNECTED: ${clientId} | Active: ${clients.size}`);
  joinRoom(clientId, 'GLOBAL');
  sendJson(socket, { type: 'WELCOME', clientId, liveCount: clients.size });

  let rxBuffer = head && head.length ? Buffer.from(head) : Buffer.alloc(0);
  let fragOpcode = 0;
  let fragChunks = [];

  const processBuffer = () => {
    while (rxBuffer.length >= 2) {
      const byte0 = rxBuffer[0];
      const byte1 = rxBuffer[1];
      const fin = (byte0 & 0x80) !== 0;
      const opcode = byte0 & 0x0f;
      const masked = (byte1 & 0x80) !== 0;
      let payloadLen = byte1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (rxBuffer.length < 4) break;
        payloadLen = rxBuffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (rxBuffer.length < 10) break;
        payloadLen = Number(rxBuffer.readBigUInt64BE(2));
        offset = 10;
      }

      if (payloadLen > 65536) {
        socket.destroy();
        return;
      }

      const maskBytes = masked ? 4 : 0;
      if (rxBuffer.length < offset + maskBytes + payloadLen) break;

      let maskKey = null;
      if (masked) {
        maskKey = rxBuffer.subarray(offset, offset + 4);
        offset += 4;
      }

      const payload = Buffer.alloc(payloadLen);
      for (let i = 0; i < payloadLen; i++) {
        payload[i] = masked ? (rxBuffer[offset + i] ^ maskKey[i % 4]) : rxBuffer[offset + i];
      }
      rxBuffer = rxBuffer.subarray(offset + payloadLen);

      if (opcode === 0x8) {
        socket.end();
        return;
      } else if (opcode === 0x9) {
        sendWsFrame(socket, 0xA, payload);
      } else if (opcode === 0xA) {
        // Ignore Pong
      } else {
        if (opcode !== 0x0) {
          fragOpcode = opcode;
          fragChunks = [payload];
        } else {
          fragChunks.push(payload);
        }
        if (fin) {
          const fullPayload = fragChunks.length === 1 ? fragChunks[0] : Buffer.concat(fragChunks);
          fragChunks = [];
          handleMessage(clientId, fragOpcode, fullPayload);
        }
      }
    }
  };

  if (rxBuffer.length > 0) processBuffer();

  socket.on('data', (chunk) => {
    rxBuffer = Buffer.concat([rxBuffer, chunk]);
    processBuffer();
  });

  const cleanup = () => {
    const c = clients.get(clientId);
    if (c && c.room && rooms.has(c.room)) {
      rooms.get(c.room).delete(clientId);
      if (rooms.get(c.room).size === 0) rooms.delete(c.room);
      else broadcastRoomCount(c.room);
    }
    if (clients.delete(clientId)) {
      console.log(`[-] DISCONNECTED: ${clientId} | Active: ${clients.size}`);
    }
  };

  socket.on('close', cleanup);
  socket.on('error', cleanup);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Jachai RadioLink Pure WebSocket Relay running on port ${PORT}`);
});
