# TailWatch — a sentinel for long-tail Solana bags

**Every long-tail bag deserves a sentinel.**

**Live demo:** https://66.42.44.189:8447

Long-tail tokens rug at 3 a.m. and holders find out at breakfast. TailWatch
is an autonomous agent that watches the liquidity pools behind your Solana
wallet around the clock and fires alerts the moment something breaks —
liquidity draining, price in free fall, a whale dumping, supply
concentrating into fewer hands, or a pool going dead.

Its defining contract: **grounded numbers**. Every figure in every alert is
template-filled from an API return value. One labeled exception: in replay
mode, "24h volume" is *estimated* from the current 15-minute candle's volume
× 96 (the API does not expose a historical 24h volume for that moment), and
alert text marks it "(estimated)". Live-mode 24h volume comes straight from
the API. A language model may add one
qualitative interpretation sentence; it is never allowed to produce a
number (the prompt forbids digits, and digit-containing output is rejected).
Each alert links back to the CoinGecko pool page and, for trade alerts, the
exact Solscan transaction — click and verify.

## How it works

1. **Wallet inventory** — connect Phantom or paste any Solana address.
   TailWatch reads SOL balance and all SPL / Token-2022 holdings via Solana
   JSON-RPC.
2. **Pool health cards** — for each holding (or the built-in demo watchlist
   of real long-tail tokens), it locates the token's deepest liquidity pool
   and renders reserve, 24h volume, price, 1h/24h change, top-10 holder
   concentration, and pool age.
3. **Sentinel loop** — unattended, every 15 minutes it snapshots every
   watched pool into SQLite and runs the rules engine. No human in the loop.
4. **Rules engine** — deterministic thresholds (see below). Alerts are
   deduplicated and stored; the feed shows headline, grounded detail,
   interpretation, and provenance links.
5. **Replay mode** — `replay.json` contains real 15-minute candles and
   trades captured from the CoinGecko Onchain API during an actual crash
   (TWO/SOL, −71% drawdown in 24h on 2026-12-11). The page replays that
   history through the *same* rules engine, so judges can see the sentinel
   catch a real event without waiting for live markets to misbehave. In
   replay alerts, 24h volume is estimated (15-minute candle volume × 96) and
   labeled "(estimated)" — it is not a direct API 24h figure.
   Regenerate it any time with `python3 build_replay.py [pool_address]`.

### Alert rules

| Rule | Trigger |
|---|---|
| `liquidity_drop` | Pool reserve down ≥30% vs ~1h ago |
| `price_crash` | Price down ≥30% vs ~1h ago (snapshot or API-reported 1h change) |
| `whale_sell` | Single sell ≥5% of pool reserve (with Solscan tx link) |
| `concentration_jump` | Top-10 holder share up ≥10 percentage points |
| `dead_pool` | Zero trading volume in 24h |

## Quick start

Zero third-party dependencies — Python 3.10+ standard library only.

```bash
git clone <this-repo> && cd tailwatch
cp .env.example .env        # fill in your CoinGecko Pro API key
python3 tailwatch.py        # serves http://127.0.0.1:8765
```

Open the page: demo watchlist health cards load from live data, the alert
feed shows stored alerts, and the replay section re-watches the captured
crash. Use **Scan wallet** / **Connect Phantom** for your own holdings, or
**Run sentinel cycle now** to trigger an immediate watch cycle.

Configuration (`.env`, see `.env.example`): `COINGECKO_API_KEY` (required),
`SOLANA_RPC_URL`, `SENTINEL_INTERVAL_SEC` (default 900), `PORT` (default
8765), and optional `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL` for the
qualitative interpretation sentence (any OpenAI-compatible endpoint;
without it, built-in template interpretations are used).

## How CoinGecko API is used

CoinGecko is the product's data core — every pool number on the page and in
every alert comes from the **CoinGecko Onchain API** (with the one labeled
exception above: replay-mode 24h volume is estimated from a captured
15-minute candle, × 96)
(`pro-api.coingecko.com/api/v3/onchain`, Pro key via `x-cg-pro-api-key`):

| Endpoint | Used for |
|---|---|
| `GET /onchain/networks/solana/tokens/{mint}/pools` | Locate each token's main (deepest) pool; reserve, volume, price, 1h/24h change, pool age |
| `GET /onchain/networks/solana/tokens/{mint}/info` | Token name, symbol, image |
| `GET /onchain/networks/solana/tokens/{mint}/top_holders` | Top-10 holder concentration |
| `GET /onchain/networks/solana/pools/{pool}/trades` | Whale-sell detection with tx hashes for Solscan links |
| `GET /onchain/networks/solana/pools/{pool}/ohlcv/minute` | Replay-mode historical candles (`build_replay.py`) |
| `GET /onchain/networks/solana/pools/{pool}` | Replay pool metadata and reserve at capture |

Responses are cached on disk with short TTLs to respect rate limits; a
15-minute sentinel cycle over 6 tokens costs roughly a dozen calls.
Attribution: the page and every health card carry **"Data by CoinGecko
API"**, and alerts link to the CoinGecko pool page.

## How Solana is used

- **Wallet connection**: Phantom connect (`window.solana`) in the browser,
  or paste any address.
- **On-chain holdings**: Solana JSON-RPC `getBalance` and
  `getTokenAccountsByOwner` for both the SPL Token and Token-2022 programs
  against mainnet-beta — the watchlist is derived from what the wallet
  actually holds on-chain.
- **Verification**: every whale-sell alert links to the exact transaction
  on Solscan; every health card links to the token on Solscan.
- The agent is read-only: it never asks for signatures, never moves funds.
  A sentinel should watch, not touch.

## Screenshots

![Pool health cards](screenshots/01-health-cards.png)

![Alert feed](screenshots/02-alert-feed.png)

![Crash replay](screenshots/03-replay.png)

## Project layout

```
tailwatch.py     # whole app: API clients, rules engine, sentinel, web UI
build_replay.py  # capture real crash history into replay.json
replay.json      # captured CoinGecko Onchain history (source + timestamp inside)
.env.example     # configuration template (no real keys)
```

Built during the Long Tail Hackathon (Superteam × CoinGecko), AI Agents
track. Market data: **Data by CoinGecko API**.
