'use strict';
// ICT engine (FVG / IVG / MSS) for the SERVER - this is the exact block from public/index.html (between the ICT ENGINE BEGIN / END markers),
// so the server and the chart decide the same way. If the rules in the page change, copy the block here again.
// ===== ICT ENGINE BEGIN (pure functions, no DOM - the tests run this exact block) =====
const ICT_ATR_LEN = 14;
const ICT_MIN_GAP_ATR = 0.3333; // a gap smaller than this many ATR is ignored
const ICT_MAX_GAP_ATR = 2.0;    // ...and one larger than this
const ICT_GAP_LIFE = 30;        // candles a gap is watched for; after that it is dropped (an old gap says little about where price goes now)
const ICT_MAX_DIST_ATR = 4;     // a gap further than this many ATR from the latest close is not drawn
const ICT_MAX_ZONES = 6;        // most gaps watched at once (of each kind); the oldest are dropped
const ICT_BODY_AVG = 5;         // a gap only counts if the middle candle is a strong 'displacement' candle: body bigger than the average of this many
const ICT_MIN_BODY_FRAC = 0.6;  // ...and mostly body (body at least this share of its high-low range)
const ICT_KEEP_ENDED = 0;       // ended gaps (inverted, failed, expired) kept on the chart; 0 = only live gaps are drawn
const ICT_SWING_LEN = 5;        // candles on each side of a swing high / low
const ICT_KEEP_BREAKS = 15;     // MSS lines kept on the chart
const ICT_MIN_BARS = 20;        // fewer closed candles than this: nothing is drawn

// The finished candles: the newest one is still being built while its period has not ended, and is left out.
function ictClosedBars(bars, intervalSeconds, nowSec) {
  if (!bars.length) return bars;
  return bars[bars.length - 1].time + intervalSeconds > nowSec ? bars.slice(0, -1) : bars;
}

// Average true range, Wilder's smoothing, seeded with the plain average of the first `len` true ranges (what TradingView's ta.atr does).
function ictAtr(bars, len) {
  const out = new Array(bars.length).fill(null);
  let sum = 0;
  let prev = null;
  for (let i = 0; i < bars.length; i++) {
    const b = bars[i];
    const tr = i === 0 ? b.high - b.low : Math.max(b.high - b.low, Math.abs(b.high - bars[i - 1].close), Math.abs(b.low - bars[i - 1].close));
    if (i < len) {
      sum += tr;
      if (i === len - 1) { prev = sum / len; out[i] = prev; }
    } else {
      prev = (prev * (len - 1) + tr) / len;
      out[i] = prev;
    }
  }
  return out;
}

// The swing confirmed on candle i is the candle `len` bars back (known only once `len` candles have followed it). Returns its price, or null.
function ictSwingHigh(bars, i, len) {
  const pb = i - len;
  if (pb < len) return null;
  const h = bars[pb].high;
  for (let k = 1; k <= len; k++) {
    if (!(h > bars[pb - k].high)) return null;
    if (!(h >= bars[pb + k].high)) return null;
  }
  return h;
}
function ictSwingLow(bars, i, len) {
  const pb = i - len;
  if (pb < len) return null;
  const l = bars[pb].low;
  for (let k = 1; k <= len; k++) {
    if (!(l < bars[pb - k].low)) return null;
    if (!(l <= bars[pb + k].low)) return null;
  }
  return l;
}

// Everything to draw for these CLOSED candles. Indices (x1, x2, mid) are positions in `bars`.
//   boxes:  { kind 'fvg'|'ivg', dir, top, bottom, x1, x2, text, style 'bull'|'bear'|'ivg'|'failed' }  (x2 = the newest candle while still watched)
//   breaks: { dir, price, x1 (the broken swing's candle), x2 (the candle that closed beyond it), mid, text }
function ictCompute(bars) {
  const n = bars.length;
  const atr = ictAtr(bars, ICT_ATR_LEN);
  let fvgs = [];
  let ifvgs = [];
  const ended = [];
  const breaks = [];
  let trend = 0;
  let swingHi = null;
  let swingLo = null;
  let lastBi = -1;
  const endZone = (z, why, bi) => { z.end = bi; z.why = why; ended.push(z); };

  for (let bi = 0; bi < n; bi++) {
    const a = atr[bi];
    if (!(a !== null && a > 0)) continue;
    const hi = bars[bi].high;
    const lo = bars[bi].low;
    const cl = bars[bi].close;

    // 1. inversion gaps that ran out of time, or that price has closed back through
    const iKeep = [];
    for (const z of ifvgs) {
      if (bi - z.born > ICT_GAP_LIFE) endZone(z, 'expired', bi);
      else if (z.dir > 0 ? cl < z.bottom : cl > z.top) endZone(z, 'failed', bi);
      else iKeep.push(z);
    }
    ifvgs = iKeep;

    // 2. fair value gaps that ran out of time, or that price has closed through (= inverted into an inversion gap)
    const gKeep = [];
    for (const g of fvgs) {
      if (bi - g.born > ICT_GAP_LIFE) endZone(g, 'expired', bi);
      else if (g.dir > 0 ? cl < g.bottom : cl > g.top) {
        endZone(g, 'inverted', bi);
        ifvgs.push({ top: g.top, bottom: g.bottom, dir: -g.dir, born: bi, first: bi, inv: true, end: bi, why: null });
      } else gKeep.push(g);
    }
    fvgs = gKeep;

    // 3. a new fair value gap completed by this candle
    if (bi >= 2) {
      const hi2 = bars[bi - 2].high;
      const lo2 = bars[bi - 2].low;
      const bull = lo > hi2;
      const bear = hi < lo2;
      if (bull || bear) {
        const top = bull ? lo : lo2;
        const bottom = bull ? hi2 : hi;
        const size = top - bottom;
        const mid = bars[bi - 1];
        const midBody = Math.abs(mid.close - mid.open);
        let avgBody = 0;
        let cnt = 0;
        for (let k = Math.max(0, bi - 1 - ICT_BODY_AVG + 1); k <= bi - 1; k++) { avgBody += Math.abs(bars[k].close - bars[k].open); cnt++; }
        avgBody /= cnt;
        const displaced = midBody > avgBody && midBody >= ICT_MIN_BODY_FRAC * (mid.high - mid.low);
        if (displaced && size >= ICT_MIN_GAP_ATR * a && size <= ICT_MAX_GAP_ATR * a) {
          fvgs.push({ top, bottom, dir: bull ? 1 : -1, born: bi, first: bi - 2, inv: false, end: bi, why: null });
          while (fvgs.length > ICT_MAX_ZONES) endZone(fvgs.shift(), 'trimmed', bi);
        }
      }
    }

    // 4. too many inversion gaps: the oldest are dropped
    while (ifvgs.length > ICT_MAX_ZONES) endZone(ifvgs.shift(), 'trimmed', bi);
    while (ended.length > ICT_KEEP_ENDED) ended.shift();

    // 5. market structure: a close beyond the latest swing breaks it (and uses it up); then a newly confirmed swing becomes the latest
    const breakSwing = (dir, sw) => {
      const first = trend === 0;
      const shift = !first && trend !== dir;
      trend = dir;
      if (shift) breaks.push({ dir, price: sw.price, x1: sw.bar, x2: bi, mid: Math.floor((sw.bar + bi) / 2), text: dir > 0 ? 'MSS ▲' : 'MSS ▼' });
    };
    if (swingHi !== null && cl > swingHi.price) { breakSwing(1, swingHi); swingHi = null; }
    if (swingLo !== null && cl < swingLo.price) { breakSwing(-1, swingLo); swingLo = null; }
    const pHigh = ictSwingHigh(bars, bi, ICT_SWING_LEN);
    const pLow = ictSwingLow(bars, bi, ICT_SWING_LEN);
    if (pHigh !== null) swingHi = { price: pHigh, bar: bi - ICT_SWING_LEN };
    if (pLow !== null) swingLo = { price: pLow, bar: bi - ICT_SWING_LEN };
    while (breaks.length > ICT_KEEP_BREAKS) breaks.shift();

    lastBi = bi;
  }

  // gaps still being watched run to the newest closed candle
  const lastAtr = lastBi >= 0 ? atr[lastBi] : null;
  const lastClose = lastBi >= 0 ? bars[lastBi].close : null;
  const near = (z) => lastAtr === null || Math.max(z.bottom - lastClose, lastClose - z.top, 0) <= ICT_MAX_DIST_ATR * lastAtr;
  fvgs = fvgs.filter(near);
  ifvgs = ifvgs.filter(near);
  for (const z of fvgs) z.end = lastBi;
  for (const z of ifvgs) z.end = lastBi;

  const look = (z) => {
    if (!z.inv) return { text: z.why === 'inverted' ? 'FVG (inverted)' : 'FVG', style: z.dir > 0 ? 'bull' : 'bear' };
    if (z.why === 'failed') return { text: 'IVG (failed)', style: 'failed' };
    return { text: z.dir > 0 ? 'IVG ▲' : 'IVG ▼', style: 'ivg' };
  };
  const boxes = [...ended, ...fvgs, ...ifvgs].map((z) => ({ kind: z.inv ? 'ivg' : 'fvg', dir: z.dir, top: z.top, bottom: z.bottom, x1: z.first, x2: z.end, born: z.born, ...look(z) }));
  return { boxes, breaks, last: lastBi };
}

// A new IVG = an inversion gap born on the newest closed candle, still live (style 'ivg'). Returns [] when there is none.
function newIvgs(closed) {
  if (closed.length < ICT_MIN_BARS) return [];
  const r = ictCompute(closed);
  return r.boxes.filter((b) => b.kind === 'ivg' && b.style === 'ivg' && b.born === r.last);
}

module.exports = { ictCompute, ictClosedBars, newIvgs, ICT_MIN_BARS };
