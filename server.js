const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static('public'));

const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin1234';

let broadcaster = null;
let initSegment = null; // WebM ヘッダー（遅れて参加したリスナー向けにキャッシュ）
const listeners = new Set();

function broadcast(data, exclude = null) {
  listeners.forEach(ws => {
    if (ws !== exclude && ws.readyState === 1) {
      ws.send(data, { binary: Buffer.isBuffer(data) });
    }
  });
}

function notifyListenerCount() {
  if (broadcaster && broadcaster.readyState === 1) {
    broadcaster.send(JSON.stringify({ type: 'listener_count', count: listeners.size }));
  }
}

wss.on('connection', (ws) => {
  let role = null;

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      if (ws !== broadcaster) return;

      // プロトコル: 先頭1バイト = 0x01 → init segment, 0x00 → 通常チャンク
      const flag = data[0];
      const audioData = data.slice(1);

      if (flag === 0x01) {
        initSegment = audioData;
      }

      listeners.forEach(listener => {
        if (listener.readyState !== 1) return;

        // 初接続のリスナーには init segment を先に送る
        if (listener.needsInit && initSegment) {
          const initMsg = Buffer.alloc(1 + initSegment.length);
          initMsg[0] = 0x01;
          initSegment.copy(initMsg, 1);
          listener.send(initMsg, { binary: true });
          listener.needsInit = false;
        }

        listener.send(data, { binary: true });
      });
      return;
    }

    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (msg.type === 'broadcaster') {
      if (msg.password !== ADMIN_PASSWORD) {
        ws.send(JSON.stringify({ type: 'auth_error', message: 'パスワードが違います' }));
        return;
      }
      if (broadcaster) {
        ws.send(JSON.stringify({ type: 'error', message: '既に放送中のブロードキャスターがいます' }));
        return;
      }
      role = 'broadcaster';
      broadcaster = ws;
      initSegment = null;
      broadcast(JSON.stringify({ type: 'broadcast_start' }));
      ws.send(JSON.stringify({ type: 'ready', listenerCount: listeners.size }));

    } else if (msg.type === 'listener') {
      role = 'listener';
      ws.needsInit = true;
      listeners.add(ws);
      ws.send(JSON.stringify({
        type: 'connected',
        broadcasting: broadcaster !== null,
      }));
      notifyListenerCount();

    } else if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
    }
  });

  ws.on('close', () => {
    if (ws === broadcaster) {
      broadcaster = null;
      initSegment = null;
      broadcast(JSON.stringify({ type: 'broadcast_end' }));
    }
    if (role === 'listener') {
      listeners.delete(ws);
      notifyListenerCount();
    }
  });

  ws.on('error', (err) => {
    console.error('WebSocket error:', err.message);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🎙  ライブラジオサーバー起動: http://localhost:${PORT}`);
});
