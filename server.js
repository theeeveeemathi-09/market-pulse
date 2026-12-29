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



// Free daily index-close snapshot. Yahoo Finance's chart endpoint is unofficial;
// keep the last known dashboard snapshot if the upstream source is unavailable.
const INDEX_SYMBOLS = [
  { id: 'SPX', symbol: '^GSPC' },
  { id: 'IXIC', symbol: '^IXIC' },
  { id: 'DJI', symbol: '^DJI' }
];
let indexSnapshot = { source: 'Yahoo Finance chart (unofficial)', updatedAt: null, data: [] };
let indexRefreshAt = 0;
async function fetchIndexClose(item) {
  const endpoint = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(item.symbol)}?range=5d&interval=1d`;
  const response = await fetch(endpoint, { headers: { 'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json' }, signal: AbortSignal.timeout(10000) });
  if (!response.ok) throw new Error(`Index feed HTTP ${response.status}`);
  const json = await response.json();
  const result = json?.chart?.result?.[0];
  const timestamps = result?.timestamp || [];
  const closes = result?.indicators?.quote?.[0]?.close || [];
  const valid = timestamps.map((ts, i) => ({ timestamp: ts, close: Number(closes[i]) })).filter(x => Number.isFinite(x.close) && x.close > 0);
  if (valid.length < 2) throw new Error(`No usable daily closes for ${item.symbol}`);
  // Yahoo may expose an in-progress daily candle during US trading hours.
  // Before 4 PM New York time, use the prior completed session.
  const nyParts = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: '2-digit', hourCycle: 'h23', weekday: 'short' }).formatToParts(new Date());
  const parts = Object.fromEntries(nyParts.map(p => [p.type, p.value]));
  const nyHour = Number(parts.hour);
  const weekday = parts.weekday;
  const marketOpenDay = ['Mon','Tue','Wed','Thu','Fri'].includes(weekday);
  const latest = valid[valid.length - 1];
  const latestDate = new Date(latest.timestamp * 1000);
  const todayNy = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
  const latestNyDate = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' }).format(latestDate);
  const isTodayCandle = latestNyDate === todayNy;
  const usePrevious = marketOpenDay && nyHour < 16 && isTodayCandle;
  const selected = usePrevious ? valid[valid.length - 2] : latest;
  const previous = valid.filter(x => x.timestamp < selected.timestamp).slice(-1)[0];
  return {
    id: item.id,
    value: selected.close,
    changePct: previous ? ((selected.close - previous.close) / previous.close) * 100 : null,
    date: new Date(selected.timestamp * 1000).toISOString().slice(0, 10)
  };
}
async function refreshIndexSnapshot(force = false) {
  if (!force && Date.now() - indexRefreshAt < 15 * 60 * 1000) return indexSnapshot;
  const results = await Promise.all(INDEX_SYMBOLS.map(async item => {
    try { return await fetchIndexClose(item); }
    catch (error) { console.error('Index close fetch failed:', item.symbol, error.message); return null; }
  }));
  const good = results.filter(Boolean);
  if (good.length) {
    indexSnapshot = { source: 'Yahoo Finance chart (unofficial)', updatedAt: new Date().toISOString(), data: good };
    indexRefreshAt = Date.now();
  }
  return indexSnapshot;
}
app.get('/api/indices', async (req, res) => {
  try {
    const snapshot = await refreshIndexSnapshot(req.query.refresh === '1');
    res.set('Cache-Control', 'no-store');
    res.json(snapshot);
  } catch (_) {
    res.status(502).json({ error: 'Daily index data is temporarily unavailable', ...indexSnapshot });
  }
});

app.get('/api/health', (_req, res) => res.json({ ok: true, providerConfigured: Boolean(API_KEY), streamState, symbols: STREAM_SYMBOLS }));
app.listen(PORT, () => console.log(`Market Pulse listening on ${PORT}`));
