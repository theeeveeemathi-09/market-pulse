'use strict';
const express = require('express');
const path = require('path');
const WebSocket = require('ws');
const app = express();
const PORT = process.env.PORT || 3000;
const USER = process.env.APP_USERNAME;
const PASS = process.env.APP_PASSWORD;
const API_KEY = process.env.TWELVE_DATA_API_KEY;

if (!USER || !PASS) {
  console.error('Set APP_USERNAME and APP_PASSWORD in Render environment variables.');
  process.exit(1);
}

// HTTP Basic Authentication protects the dashboard and API routes.
app.use((req, res, next) => {
  const header = req.headers.authorization || '';
  if (!header.startsWith('Basic ')) {
    res.set('WWW-Authenticate', 'Basic realm="Market Pulse", charset="UTF-8"');
    return res.status(401).send('Login required');
  }
  let decoded = '';
  try { decoded = Buffer.from(header.slice(6), 'base64').toString('utf8'); } catch (_) {}
  const split = decoded.indexOf(':');
  const username = split >= 0 ? decoded.slice(0, split) : '';
  const password = split >= 0 ? decoded.slice(split + 1) : '';
  if (username !== USER || password !== PASS) {
    res.set('WWW-Authenticate', 'Basic realm="Market Pulse", charset="UTF-8"');
    return res.status(401).send('Incorrect username or password');
  }
  next();
});

app.use(express.static(path.join(__dirname), { index: 'index.html' }));

// Server-side Twelve Data WebSocket. The API key never reaches the browser.
const DEFAULT_SYMBOLS = 'AAPL,AMZN,META,MSFT,GOOGL,TSLA,NVDA';
const STREAM_SYMBOLS = (process.env.STREAM_SYMBOLS || DEFAULT_SYMBOLS)
  .split(',').map(s => s.trim().toUpperCase()).filter(Boolean);
const sseClients = new Set();
let marketSocket = null;
let reconnectTimer = null;
let streamState = 'not_configured';

function broadcast(event, payload) {
  const packet = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const client of sseClients) {
    if (!client.writableEnded) client.write(packet);
  }
}

app.get('/api/stream', (req, res) => {
  res.set({
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });
  res.flushHeaders?.();
  res.write(`event: status\ndata: ${JSON.stringify({ state: streamState, symbols: STREAM_SYMBOLS })}\n\n`);
  sseClients.add(res);
  req.on('close', () => sseClients.delete(res));
});

function connectMarketStream() {
  if (!API_KEY) return;
  if (reconnectTimer) clearTimeout(reconnectTimer);
  streamState = 'connecting';
  const url = `wss://ws.twelvedata.com/v1/quotes/price?apikey=${encodeURIComponent(API_KEY)}`;
  marketSocket = new WebSocket(url);
  marketSocket.on('open', () => {
    streamState = 'connected';
    marketSocket.send(JSON.stringify({ action: 'subscribe', params: { symbols: STREAM_SYMBOLS.join(',') } }));
    broadcast('status', { state: streamState, symbols: STREAM_SYMBOLS });
    console.log('Twelve Data stream connected:', STREAM_SYMBOLS.join(','));
  });
  marketSocket.on('message', raw => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch (_) { return; }
    if (data.event === 'price' && data.symbol && Number.isFinite(Number(data.price))) {
      broadcast('price', {
        symbol: String(data.symbol).toUpperCase(),
        price: Number(data.price),
        timestamp: data.timestamp || null,
        exchange: data.exchange || null
      });
    } else if (data.event === 'subscribe-status' || data.event === 'error') {
      broadcast('provider', data);
      console.log('Twelve Data message:', JSON.stringify(data));
    }
  });
  marketSocket.on('error', err => {
    streamState = 'error';
    console.error('Twelve Data WebSocket error:', err.message);
    broadcast('status', { state: streamState, message: err.message });
  });
  marketSocket.on('close', () => {
    streamState = 'disconnected';
    broadcast('status', { state: streamState });
    reconnectTimer = setTimeout(connectMarketStream, 10000);
  });
}

if (API_KEY) connectMarketStream();

app.get('/api/quote/:symbol', async (req, res) => {
  if (!API_KEY) return res.status(503).json({ error: 'Twelve Data API key is not configured on the server.' });
  const symbol = String(req.params.symbol || '').toUpperCase();
  if (!/^[A-Z0-9.]{1,20}$/.test(symbol)) return res.status(400).json({ error: 'Invalid symbol' });
  try {
    const url = new URL('https://api.twelvedata.com/quote');
    url.searchParams.set('symbol', symbol);
    url.searchParams.set('apikey', API_KEY);
    const upstream = await fetch(url, { headers: { accept: 'application/json' } });
    const data = await upstream.json();
    if (!upstream.ok || data.status === 'error' || data.code) {
      return res.status(502).json({ error: data.message || 'Market data provider error' });
    }
    res.set('Cache-Control', 'no-store');
    res.json({ symbol, price: Number(data.close || data.price), change: Number(data.change || 0), percent_change: Number(data.percent_change || 0), previous_close: Number(data.previous_close || 0), timestamp: data.timestamp || null, source: 'Twelve Data', exchange: data.exchange || null });
  } catch (error) {
    res.status(502).json({ error: 'Unable to reach Twelve Data right now.' });
  }
});

app.get('/api/health', (_req, res) => res.json({ ok: true, providerConfigured: Boolean(API_KEY), streamState, symbols: STREAM_SYMBOLS }));
app.listen(PORT, () => console.log(`Market Pulse listening on ${PORT}`));
