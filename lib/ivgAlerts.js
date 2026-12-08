'use strict';

// Server-side IVG alerts -> Telegram. Works with nobody's browser open.
//
// What it does: for every "SYMBOL:interval" in IVG_ALERT_WATCH it waits for a candle to close, loads the candles, runs the same ICT engine the chart
// uses (lib/ictEngine.js), and when an inversion gap (IVG) was born on the candle that just closed it sends a Telegram message.
// Only candles that close AFTER the server started are judged, so a restart / deploy never re-sends an old IVG.
//
// Settings (environment variables on Render):
//   TELEGRAM_BOT_TOKEN   the token @BotFather gave you
//   TELEGRAM_CHAT_ID     your chat id (send your bot a message, then open https://api.telegram.org/bot<TOKEN>/getUpdates and read "chat":{"id":...})
//   IVG_ALERT_WATCH      e.g.  QQQ:5min,SPY:5min,NQ:5min,NQ:1min     (futures roots such as NQ / ES / GC are turned into the front-month contract)
//   IVG_ALERT_DIRS       optional: "both" (default), "bull" or "bear"
// Every watched symbol:interval costs one candle request per closed candle (Twelve Data's free plan allows 8 requests a minute), so keep the list short.

const { ictClosedBars, newIvgs, ICT_MIN_BARS } = require('./ictEngine');

const INTERVAL_SECONDS = { '1min': 60, '2min': 120, '3min': 180, '5min': 300, '15min': 900, '30min': 1800, '1h': 3600 };
const FUTURES_ROOTS = new Set(['ES', 'NQ', 'YM', 'RTY', 'GC', 'CL', 'MES', 'MNQ', 'MYM', 'M2K', 'MGC', 'MCL']);
const POLL_MS = 15_000;
const SETTLE_SECONDS = 4;     // wait this long after a candle closes so the data provider has finished it
const GIVE_UP_SECONDS = 90;   // the closed candle never showed up (market closed, provider lag): skip this boundary

function parseWatch(text) {
  const out = [];
  for (const part of String(text || '').split(',')) {
    const [symRaw, ivRaw] = part.trim().split(':');
    const symbol = (symRaw || '').trim().toUpperCase();
    const interval = (ivRaw || '').trim().toLowerCase();
    if (!symbol) continue;
    if (!INTERVAL_SECONDS[interval]) {
      console.warn(`[ivgAlerts] ignoring "${part.trim()}": the interval must be one of ${Object.keys(INTERVAL_SECONDS).join(', ')}`);
      continue;
    }
    out.push({ symbol, interval, sec: INTERVAL_SECONDS[interval], doneBoundary: null, sent: new Set() });
  }
  return out;
}

async function sendTelegram(token, chatId, text) {
  const res = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ chat_id: chatId, text, disable_web_page_preview: true }),
  });
  const data = await res.json().catch(() => null);
  if (!res.ok || !data || !data.ok) throw new Error(`Telegram error ${res.status}: ${(data && data.description) || 'no detail'}`);
}

function createIvgAlerts({ getBars, resolveFrontMonth, token, chatId, watchText, dirs }) {
  const watch = parseWatch(watchText);
  const wantBull = dirs !== 'bear';
  const wantBear = dirs !== 'bull';
  const enabled = Boolean(token && chatId);
  let timer = null;
  const tickerCache = new Map(); // futures root -> { ticker, at }

  async function tickerFor(symbol) {
    if (!FUTURES_ROOTS.has(symbol)) return symbol;
    const hit = tickerCache.get(symbol);
    if (hit && Date.now() - hit.at < 6 * 3600_000) return hit.ticker;
    const ticker = await resolveFrontMonth(symbol);
    tickerCache.set(symbol, { ticker, at: Date.now() });
    return ticker;
  }

  const px = (v) => (Math.abs(v) >= 100 ? v.toFixed(2) : v.toFixed(3));

  async function evaluate(w, nowSec) {
    const boundary = Math.floor(nowSec / w.sec) * w.sec;           // start of the candle that is forming now
    if (w.doneBoundary === null) { w.doneBoundary = boundary; return; } // first look after a start: only candles that close from now on count
    if (w.doneBoundary === boundary) return;
    if (nowSec < boundary + SETTLE_SECONDS) return;
    const expectedLast = boundary - w.sec;                          // the candle that has just closed
    const ticker = await tickerFor(w.symbol);
    const bars = await getBars(ticker, w.interval);
    const closed = ictClosedBars(bars, w.sec, nowSec);
    if (!closed.length || closed[closed.length - 1].time < expectedLast) {
      if (nowSec - boundary >= GIVE_UP_SECONDS) w.doneBoundary = boundary; // no new candle (market closed / provider late): wait for the next boundary
      return;
    }
    w.doneBoundary = boundary;
    if (closed.length < ICT_MIN_BARS) return;
    const last = closed[closed.length - 1];
    for (const b of newIvgs(closed)) {
      if (b.dir > 0 ? !wantBull : !wantBear) continue;
      const id = `${w.symbol}|${w.interval}|${last.time}|${b.dir}|${b.top}|${b.bottom}`;
      if (w.sent.has(id)) continue;
      w.sent.add(id);
      if (w.sent.size > 200) w.sent.delete(w.sent.values().next().value);
      const arrow = b.dir > 0 ? '▲' : '▼';
      const when = new Date(last.time * 1000).toLocaleString('en-US', { timeZone: 'America/Chicago', hour: 'numeric', minute: '2-digit', hour12: true });
      const text = `IVG ${arrow} ${w.symbol} ${w.interval}\nZone ${px(b.bottom)} - ${px(b.top)}\nCandle close ${px(last.close)} (${when} CT)\n${b.dir > 0 ? 'Bullish: a bearish gap was closed above, now support' : 'Bearish: a bullish gap was closed below, now resistance'}`;
      try {
        await sendTelegram(token, chatId, text);
        console.log(`[ivgAlerts] sent: ${w.symbol} ${w.interval} IVG ${arrow}`);
      } catch (err) {
        console.error('[ivgAlerts] Telegram send failed:', err.message);
      }
    }
  }

  async function tick() {
    const nowSec = Math.floor(Date.now() / 1000);
    for (const w of watch) {
      try { await evaluate(w, nowSec); }
      catch (err) { console.error(`[ivgAlerts] ${w.symbol} ${w.interval} failed:`, err.message); }
    }
  }

  return {
    enabled,
    status: () => ({ telegram: enabled, watch: watch.map((w) => `${w.symbol}:${w.interval}`) }),
    start() {
      if (!enabled) { console.log('[ivgAlerts] Telegram is not set up (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID missing) - server alerts are off.'); return; }
      if (!watch.length) { console.log('[ivgAlerts] IVG_ALERT_WATCH is empty - nothing to watch.'); return; }
      console.log(`[ivgAlerts] watching ${watch.map((w) => `${w.symbol}:${w.interval}`).join(', ')}`);
      timer = setInterval(() => tick().catch((e) => console.error('[ivgAlerts] tick failed:', e.message)), POLL_MS);
    },
    stop() { if (timer) clearInterval(timer); },
    tickNow: tick, // one pass over the watch list (used by the tests)
    sendTest: () => {
      if (!enabled) throw new Error('Telegram is not set up on the server (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID)');
      return sendTelegram(token, chatId, 'xnlflow test: Telegram alerts are working. You will get a message like this when a new IVG forms on your watch list.');
    },
  };
}

module.exports = { createIvgAlerts, parseWatch };
