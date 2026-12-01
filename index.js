// Minimal VLESS-over-WebSocket server (written from scratch).
// Only three jobs: serve "/" text, serve "/sub" subscription, relay VLESS TCP.
// No downloads, no external calls, no telemetry, no probes.
// Config comes from environment: VLESS_UUID (required), VLESS_PATH (optional,
// defaults to "/<first segment of uuid>"), PORT (platform sets it).
'use strict';

const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '3000', 10);
const UUID = process.env.VLESS_UUID || '';
const WS_PATH = process.env.VLESS_PATH || ('/' + UUID.split('-')[0]);

if (!UUID) {
  console.error('VLESS_UUID env var is required');
  process.exit(1);
}

// UUID as 16 raw bytes for comparison.
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function vlessUri(host) {
  const path = encodeURIComponent(WS_PATH);
  return `vless://${UUID}@${host}:443?encryption=none&security=tls&sni=${host}&fp=chrome&type=ws&host=${host}&path=${path}#mini-web`;
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok\n');
  } else if (req.url === '/sub') {
    const host = (req.headers.host || '').split(':')[0];
    const body = Buffer.from(vlessUri(host) + '\n').toString('base64') + '\n';
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(body);
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not Found\n');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  let path = '';
  try { path = new URL(req.url, 'http://localhost').pathname; } catch (_) { /* ignore */ }
  if (path !== WS_PATH) {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  let tcp = null;
  let headerParsed = false;
  let closed = false;

  const closeAll = () => {
    if (closed) return;
    closed = true;
    try { ws.close(); } catch (_) {}
    try { if (tcp) tcp.destroy(); } catch (_) {}
  };

  ws.on('error', closeAll);
  ws.on('close', closeAll);

  ws.on('message', (data) => {
    if (closed) return;
    const msg = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerParsed) {
      // Parse VLESS header from the first message.
      // [version 1][uuid 16][addonLen 1][addon][cmd 1][port 2][atyp 1][addr][payload]
      if (msg.length < 1 + 16 + 1 + 1 + 2 + 1 + 1) { closeAll(); return; }
      const version = msg[0];
      const id = msg.slice(1, 17);
      if (!id.equals(UUID_BYTES)) { closeAll(); return; }
      let i = 17;
      const addonLen = msg[i]; i += 1 + addonLen;
      if (i >= msg.length) { closeAll(); return; }
      const cmd = msg[i]; i += 1;
      if (cmd !== 0x01) { closeAll(); return; } // only TCP
      if (i + 2 + 1 > msg.length) { closeAll(); return; }
      const port = msg.readUInt16BE(i); i += 2;
      const atyp = msg[i]; i += 1;
      let host = '';
      if (atyp === 1) { // IPv4
        if (i + 4 > msg.length) { closeAll(); return; }
        host = msg.slice(i, i + 4).join('.'); i += 4;
      } else if (atyp === 2) { // domain
        if (i + 1 > msg.length) { closeAll(); return; }
        const len = msg[i]; i += 1;
        if (i + len > msg.length) { closeAll(); return; }
        host = msg.slice(i, i + len).toString('utf8'); i += len;
      } else if (atyp === 3) { // IPv6
        if (i + 16 > msg.length) { closeAll(); return; }
        const parts = [];
        for (let k = 0; k < 16; k += 2) parts.push(msg.readUInt16BE(i + k).toString(16));
        host = parts.join(':'); i += 16;
      } else { closeAll(); return; }

      const firstPayload = msg.slice(i);
      headerParsed = true;

      tcp = net.connect({ host, port });
      tcp.on('connect', () => {
        if (closed) return;
        try { ws.send(Buffer.from([version, 0x00])); } catch (_) { closeAll(); return; }
        if (firstPayload.length) tcp.write(firstPayload);
      });
      tcp.on('data', (chunk) => {
        if (closed) return;
        try { ws.send(chunk); } catch (_) { closeAll(); }
      });
      tcp.on('error', closeAll);
      tcp.on('close', closeAll);
    } else if (tcp) {
      tcp.write(msg);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Server is running on port ${PORT}`);
});
