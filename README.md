# Flow backend

Holds your Finnhub, Twelve Data, and Tradier credentials server-side, and
gives any number of browsers a shared, key-free way to get:
- historical + live prices (Finnhub by default, one shared connection)
- historical option chains (Tradier REST, cached)
- real-time option flow (Tradier, one shared session)

No API keys are ever sent to the browser.

## Setup

```bash
npm install
cp .env.example .env
# edit .env and fill in your real FINNHUB_API_KEY,
# TWELVE_DATA_KEY, and TRADIER_TOKEN
npm start
```

### Switching the live stock data provider

`lib/finnhubHub.js` (default) and `lib/alpacaHub.js` (fallback) both ship
in every deploy - switching between them is a config change, not a code
change. Set `STOCK_DATA_PROVIDER=finnhub` or `STOCK_DATA_PROVIDER=alpaca`
in your environment (defaults to `finnhub` if unset), along with whichever
provider's credentials (`FINNHUB_API_KEY`, or `ALPACA_KEY` +
`ALPACA_SECRET`) - see `env.example` for details. Only the active
provider's credentials need to be filled in.

Server listens on `http://localhost:3000` by default (set `PORT` in `.env`
to change it). Put your frontend's `index.html` (the two-panel chart you
already have, adapted to talk to this server - see "Frontend changes"
below) in a `public/` folder next to `server.js` and it'll be served
automatically at `http://localhost:3000/`.

## Auth setup (local + production)

Sign-in (Google or email magic link) requires a Postgres database. You can
develop and fully test the whole flow locally before ever touching Render.

### 1. Local Postgres

Easiest via Docker:
```bash
docker run --name xnlflow-db -e POSTGRES_PASSWORD=devpass -p 5432:5432 -d postgres
```
Then in `.env`:
```
DATABASE_URL=postgresql://postgres:devpass@localhost:5432/postgres
```

### 2. Run the migration

```bash
npm run migrate
```
(This just runs `migrations/001_init.sql` against `$DATABASE_URL` via
`psql` - requires `psql` installed locally. Alternatively, paste the
contents of that file into any Postgres client you prefer.)

On Render: create a Postgres instance from the dashboard, copy its
**Internal Database URL** into your web service's `DATABASE_URL` env var
(internal URL, not external - it's faster and doesn't leave Render's
network), then run the same migration once against the **External
Database URL** from your own machine (`psql "$EXTERNAL_URL" -f
migrations/001_init.sql`).

### 3. Google Sign-In

1. In [Google Cloud Console](https://console.cloud.google.com/) ->
   **APIs & Services -> Credentials**, create an **OAuth 2.0 Client ID**
   (Application type: **Web application**).
2. Under **Authorized JavaScript origins**, add BOTH:
   - `http://localhost:3000` (for local testing)
   - `https://xnlflow.com` (production)
3. Copy the resulting Client ID into:
   - `.env`'s `GOOGLE_CLIENT_ID`
   - the `GOOGLE_CLIENT_ID` constant near the top of `index.html`'s
     `<script>` block (both need the same value - the frontend uses it to
     render the Sign-In button, the backend uses it to verify tokens)

The Client ID is not a secret - it's fine that it's visible in the
frontend source. No client secret is needed anywhere in this flow.

### 4. Magic link email

Without `RESEND_API_KEY` set, magic links print to the server console
instead of being emailed - click the printed link straight from your
terminal to test the flow with zero email setup. Set `RESEND_API_KEY`
(from [resend.com](https://resend.com)) once you want it actually emailed.

### 5. Testing the whole thing locally

```bash
npm install
cp env.example .env
# fill in .env (see above)
npm start
```
Open `http://localhost:3000` - you should see the login screen. Try both
sign-in methods, confirm `/auth/me` reflects your session, and test the
2-device limit by signing in from two different browsers (or one normal +
one incognito window) then a third - the oldest session's tab should show
"logged out on another device" and stop reconnecting.

## REST endpoints

All `/api/*` routes require a signed-in session (see Auth endpoints below) -
requests without a valid session cookie get a 401.

- `GET /api/bars?symbol=AAPL` → `{ bars: [{ time, open, high, low, close }, ...] }`
- `GET /api/expirations?symbol=AAPL` → `{ expirations: ["2026-09-11", ...] }`
- `GET /api/chain?symbol=AAPL&expiration=2026-09-11` → `{ options: [...], lastPrice }`

All three are cached briefly server-side, so ten browsers loading AAPL at
once only costs one upstream request, not ten.

## Auth endpoints

- `POST /auth/google` — body `{ idToken }`, verifies against Google, signs in
- `POST /auth/magic-link/request` — body `{ email }`, sends (or prints, see above) a sign-in link
- `GET /auth/magic-link/verify?token=...` — the link the user clicks, signs in and redirects to `/`
- `GET /auth/me` — `{ user: { email, planStatus } }` or `{ user: null }`
- `POST /auth/logout`

Each user can have up to `max_sessions` (default 2) devices signed in at
once; a new login beyond that evicts the least-recently-active one, whose
live WebSocket connection gets force-closed with a `session_evicted`
message first (see below).

## Browser WebSocket protocol

Connect to `ws://localhost:3000/ws`. Messages are JSON.

**Client → server:**
```jsonc
{ "type": "subscribe_price", "symbol": "AAPL" }
{ "type": "unsubscribe_price" }
{ "type": "watch_flow", "symbol": "AAPL", "expiration": "2026-09-11" }
{ "type": "unwatch_flow" }
```

**Server → client:**
```jsonc
{ "type": "price", "symbol": "AAPL", "price": 316.02, "timeMs": 1234567890000 }
{ "type": "flow", "type_": "CALL", "strike": 315, "premium": 47000, "side": "BOUGHT", "timeMs": 1234567890000 }
{ "type": "flow_watching", "symbol": "AAPL", "expiration": "2026-09-11", "contractCount": 18 }
{ "type": "flow_error", "error": "..." }
{ "type": "price_feed_status", "status": "connected" }
{ "type": "session_evicted", "reason": "Logged in from another device" }
```

Note: each browser connection can watch ONE price symbol and ONE flow
symbol/expiration at a time in this version, matching how your two-panel
frontend works (each panel = its own WebSocket connection to this server).

## Frontend changes needed

Your existing `stock_chart.html` currently:
1. Calls Twelve Data directly for bars → change to `fetch('/api/bars?symbol=...')`
2. Opens its own Finnhub WebSocket → change to sending `subscribe_price` over
   one shared `ws://.../ws` connection per panel, and reading `type: "price"`
   messages instead of raw Finnhub trade messages
3. Calls Tradier directly for expirations/chain → change to
   `/api/expirations` and `/api/chain`
4. Opens its own Tradier WebSocket → change to sending `watch_flow` and
   reading `type: "flow"` messages

I can make these edits directly once you confirm the backend runs
correctly on your machine - want me to do that next?

## Deploying

This needs a host that supports long-lived WebSocket connections and a
persistent Node process - a static host like Netlify/GitHub Pages won't
work for this part. Render, Fly.io, Railway, or a small VPS all work.
Set all the env vars from `env.example` in your host's dashboard (never
commit `.env`) - including `DATABASE_URL` (Render Postgres's *Internal*
URL), `GOOGLE_CLIENT_ID`, `APP_URL` (your real domain), and `NODE_ENV=production`.

## IVG alerts

- **In the page:** the 🔔 Alerts button (top bar). Sound + desktop notification + a pop-up when a candle closes and a new IVG forms on a chart that has ICT turned on. The tab has to stay open.
- **Telegram (server, works with the browser closed):** set `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` and `IVG_ALERT_WATCH` (e.g. `QQQ:5min,NQ:5min`) in the Render environment, then redeploy. The "Test Telegram" button in the 🔔 panel sends a test message. See `env.example` and `lib/ivgAlerts.js`.
- **Telegram follows your charts:** the 🔔 panel has a "Telegram follows my charts" switch (on by default). The page sends the symbol and timeframe of the charts you have open (admin account only), and the server watches those, also after you close the browser. `IVG_ALERT_WATCH` is now optional and just adds fixed entries on top.
- `lib/ictEngine.js` is a copy of the ICT engine block in `public/index.html`; if the rules change in the page, copy the block again.
