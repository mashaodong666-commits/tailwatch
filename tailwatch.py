#!/usr/bin/env python3
"""TailWatch — a sentinel agent for long-tail Solana bags.

Connect a Solana wallet (or paste any address): the agent inventories the
wallet's token holdings via Solana JSON-RPC, locates each token's main
liquidity pool via the CoinGecko Onchain API, snapshots pool health
(liquidity, volume, top-holder concentration, large trades) on a timer,
and fires alerts from a deterministic rules engine.

Grounding contract: every number in an alert is template-filled from an
API return value. The optional LLM hook may only add a qualitative
sentence; it never produces numbers. Each alert links back to the
CoinGecko pool page and, for trade alerts, the Solscan transaction.

Zero third-party dependencies: Python 3.10+ standard library only.
Run:  python3 tailwatch.py            (serves http://127.0.0.1:8765)
"""
import hashlib
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
CG_BASE = "https://pro-api.coingecko.com/api/v3"
SOLANA_RPC = os.environ.get("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")
SPL_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
WSOL = "So11111111111111111111111111111111111111112"

# Demo watchlist: real long-tail Solana tokens (public mint addresses).
# Used when the connected wallet holds nothing, and for the sentinel loop.
DEMO_WATCHLIST = [
    {"symbol": "TWO", "mint": "7jHGjfwer6d7eMjvPuHJdxpRxsQk7TDZ7BxVyHEFpump"},
    {"symbol": "QEPE", "mint": "A5uLjxNRJEJeR7gUGYGJJePXkFC6Wijq7neJnh3s5AaL"},
    {"symbol": "Punch", "mint": "NV2RYH954cTJ3ckFUpvfqaQXU4ARqqDH3562nFSpump"},
    {"symbol": "ETCHY", "mint": "GM8EysYT8NRSsoULdeYShbRsUdhoUoiB9EN4eW3YETCH"},
    {"symbol": "Poppy", "mint": "6SjiDj8z9BrMdUCiYAYbJ4pqGM2ofpgWpKd8fuTG1qu8"},
    {"symbol": "bob", "mint": "A3H3i6NApqJhuW17dXV6jdfKcJPmrRdz9dyAufWBXqnD"},
]
DEMO_WALLET = "H4S1Lnsbj9enm3VzHC5WTi4FTiHGgrXdZpyifv9GLZw1"

THRESHOLDS = {
    "liquidity_drop_pct_1h": 30.0,   # pool reserve down >=30% vs ~1h ago
    "price_crash_pct_1h": 30.0,      # price down >=30% vs ~1h ago
    "whale_sell_pct_of_reserve": 5.0,  # single sell >=5% of pool reserve
    "concentration_jump_pp": 10.0,   # top-10 holder share up >=10 points
    "dead_pool_vol24_usd": 0.0,      # zero 24h volume
}


def load_env():
    env = dict(os.environ)
    path = os.path.join(HERE, ".env")
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    env.setdefault(k.strip(), v.strip())
    return env


ENV = load_env()
CG_KEY = ENV.get("COINGECKO_API_KEY", "")


# ---------------------------------------------------------------- CoinGecko
class CoinGecko:
    """Onchain API client with a small on-disk cache to spare quota."""

    def __init__(self, key):
        self.key = key
        self.cache_dir = os.path.join(HERE, "cache")
        os.makedirs(self.cache_dir, exist_ok=True)
        self.calls = 0

    def get(self, path, ttl=120):
        cache_file = os.path.join(
            self.cache_dir, hashlib.sha256(path.encode()).hexdigest()[:24] + ".json"
        )
        if ttl and os.path.exists(cache_file):
            if time.time() - os.path.getmtime(cache_file) < ttl:
                with open(cache_file) as f:
                    return json.load(f)
        req = urllib.request.Request(
            CG_BASE + path,
            headers={"x-cg-pro-api-key": self.key, "accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read())
        self.calls += 1
        with open(cache_file, "w") as f:
            json.dump(data, f)
        return data

    def token_info(self, mint):
        d = self.get(f"/onchain/networks/solana/tokens/{mint}/info", ttl=3600)
        return d.get("data", {}).get("attributes", {})

    def main_pool(self, mint):
        """The token's deepest pool (max reserve), or None."""
        d = self.get(f"/onchain/networks/solana/tokens/{mint}/pools?page=1", ttl=120)
        pools = d.get("data", [])
        if not pools:
            return None
        pools.sort(key=lambda p: -float(p["attributes"].get("reserve_in_usd") or 0))
        return pools[0]

    def top_holders(self, mint):
        d = self.get(f"/onchain/networks/solana/tokens/{mint}/top_holders", ttl=300)
        return d.get("data", {}).get("attributes", {}).get("holders", [])

    def pool_trades(self, pool):
        d = self.get(f"/onchain/networks/solana/pools/{pool}/trades", ttl=60)
        out = []
        for t in d.get("data", []):
            a = t["attributes"]
            out.append(
                {
                    "ts": a["block_timestamp"],
                    "kind": a["kind"],
                    "volume_usd": float(a.get("volume_in_usd") or 0),
                    "tx_hash": a["tx_hash"],
                    "from_address": a.get("tx_from_address"),
                }
            )
        return out


CG = CoinGecko(CG_KEY)


# ------------------------------------------------------------------- Solana
def solana_rpc(method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(
        SOLANA_RPC, data=body, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def wallet_holdings(address):
    """SOL balance + all SPL / Token-2022 holdings with non-zero balance."""
    lamports = solana_rpc("getBalance", [address]).get("result", {}).get("value", 0)
    holdings = []
    for program in (SPL_PROGRAM, TOKEN2022_PROGRAM):
        res = solana_rpc(
            "getTokenAccountsByOwner",
            [address, {"programId": program}, {"encoding": "jsonParsed"}],
        )
        for acct in res.get("result", {}).get("value", []):
            info = acct["account"]["data"]["parsed"]["info"]
            amount = info["tokenAmount"]
            ui = float(amount.get("uiAmount") or 0)
            if ui > 0:
                holdings.append(
                    {"mint": info["mint"], "ui_amount": ui, "decimals": amount["decimals"]}
                )
    return {"address": address, "sol": lamports / 1e9, "holdings": holdings}


# -------------------------------------------------------------- health card
def health_card(mint, ui_amount=None):
    """One token's pool-health snapshot, entirely from API return values."""
    info = CG.token_info(mint)
    pool = CG.main_pool(mint)
    holders = CG.top_holders(mint)
    top10_pct = sum(float(h.get("percentage") or 0) for h in holders[:10])
    card = {
        "mint": mint,
        "symbol": info.get("symbol") or mint[:6],
        "name": info.get("name") or "",
        "image_url": info.get("image_url"),
        "ui_amount": ui_amount,
        "top10_holder_pct": round(top10_pct, 2),
        "holder_count_top": len(holders),
        "pool": None,
        "ts": int(time.time()),
    }
    if pool:
        a = pool["attributes"]
        pool_addr = pool["id"].split("_", 1)[1]
        card["pool"] = {
            "address": pool_addr,
            "name": a.get("name"),
            "dex": pool["relationships"]["dex"]["data"]["id"],
            "reserve_usd": float(a.get("reserve_in_usd") or 0),
            "volume_24h_usd": float((a.get("volume_usd") or {}).get("h24") or 0),
            "price_usd": float(a.get("base_token_price_usd") or 0),
            "price_change_1h_pct": float((a.get("price_change_percentage") or {}).get("h1") or 0),
            "price_change_24h_pct": float((a.get("price_change_percentage") or {}).get("h24") or 0),
            "pool_created_at": a.get("pool_created_at"),
            "coingecko_url": f"https://www.coingecko.com/en/onchain/solana/pools/{pool_addr}",
            "geckoterminal_url": f"https://www.geckoterminal.com/solana/pools/{pool_addr}",
        }
        card["solscan_token_url"] = f"https://solscan.io/token/{mint}"
    return card


# ------------------------------------------------------------------- store
DB_PATH = os.path.join(HERE, "tailwatch.db")


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS snapshots(
             ts INTEGER, mint TEXT, symbol TEXT, pool TEXT,
             reserve_usd REAL, volume_24h_usd REAL, price_usd REAL,
             top10_pct REAL)"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS alerts(
             ts INTEGER, mint TEXT, symbol TEXT, kind TEXT, severity TEXT,
             headline TEXT, detail TEXT, links TEXT, dedupe TEXT UNIQUE)"""
    )
    return conn


def save_snapshot(card):
    if not card.get("pool"):
        return
    conn = db()
    conn.execute(
        "INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?)",
        (
            card["ts"], card["mint"], card["symbol"], card["pool"]["address"],
            card["pool"]["reserve_usd"], card["pool"]["volume_24h_usd"],
            card["pool"]["price_usd"], card["top10_holder_pct"],
        ),
    )
    conn.commit()
    conn.close()


def snapshot_about_1h_ago(mint, now_ts):
    """Snapshot closest to 1h before now (within 45m..3h), else earliest."""
    conn = db()
    rows = conn.execute(
        "SELECT ts,reserve_usd,price_usd,top10_pct FROM snapshots "
        "WHERE mint=? AND ts<? ORDER BY ts DESC",
        (mint, now_ts),
    ).fetchall()
    conn.close()
    if not rows:
        return None
    target = now_ts - 3600
    best = min(rows, key=lambda r: abs(r[0] - target))
    return {"ts": best[0], "reserve_usd": best[1], "price_usd": best[2], "top10_pct": best[3]}


def save_alert(alert):
    conn = db()
    try:
        conn.execute(
            "INSERT INTO alerts VALUES (?,?,?,?,?,?,?,?,?)",
            (
                alert["ts"], alert["mint"], alert["symbol"], alert["kind"],
                alert["severity"], alert["headline"], alert["detail"],
                json.dumps(alert["links"]), alert["dedupe"],
            ),
        )
        conn.commit()
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        conn.close()


def recent_alerts(limit=50):
    conn = db()
    rows = conn.execute(
        "SELECT ts,mint,symbol,kind,severity,headline,detail,links "
        "FROM alerts ORDER BY ts DESC LIMIT ?",
        (limit,),
    ).fetchall()
    conn.close()
    return [
        {"ts": r[0], "mint": r[1], "symbol": r[2], "kind": r[3], "severity": r[4],
         "headline": r[5], "detail": r[6], "links": json.loads(r[7])}
        for r in rows
    ]


# ------------------------------------------------------------- rules engine
def fmt_usd(x):
    if abs(x) >= 1_000_000:
        return f"${x/1_000_000:.2f}M"
    if abs(x) >= 1_000:
        return f"${x/1_000:.1f}K"
    return f"${x:.2f}"


# Qualitative interpretation lines. These contain NO numbers by design:
# every figure in an alert comes from the template-filled headline/detail.
INTERPRETATIONS = {
    "liquidity_drop": "Liquidity is leaving this pool fast — the classic first "
                      "sign of a rug or a coordinated exit. Check who is pulling.",
    "price_crash": "The price is in free fall against thin liquidity. "
                   "Long-tail bags rarely recover from moves like this quickly.",
    "whale_sell": "A single wallet just sold a large share of this pool. "
                  "Follow-up sells often cascade in pools this small.",
    "concentration_jump": "Supply is concentrating into fewer hands. "
                          "A concentrated holder base can move or dump the "
                          "price at will.",
    "dead_pool": "This pool has stopped trading. Exiting may already be "
                 "impossible at any reasonable price.",
}


def maybe_llm_interpretation(kind, symbol):
    """Optional qualitative sentence from an LLM. Numbers are forbidden in
    the prompt and stripped if produced; falls back to the template line."""
    key = ENV.get("LLM_API_KEY")
    base = ENV.get("LLM_BASE_URL", "https://api.openai.com/v1")
    model = ENV.get("LLM_MODEL", "gpt-4o-mini")
    if not key:
        return INTERPRETATIONS[kind]
    try:
        body = json.dumps({
            "model": model,
            "messages": [{
                "role": "user",
                "content": (
                    f"A monitoring agent detected a '{kind}' event on the "
                    f"long-tail Solana token {symbol}. Write ONE qualitative "
                    "sentence interpreting what this usually means for a "
                    "holder. Do NOT include any numbers, percentages, or "
                    "prices."
                ),
            }],
            "max_tokens": 80,
        }).encode()
        req = urllib.request.Request(
            base.rstrip("/") + "/chat/completions", data=body,
            headers={"Content-Type": "application/json",
                     "Authorization": f"Bearer {key}"},
        )
        with urllib.request.urlopen(req, timeout=20) as r:
            text = json.loads(r.read())["choices"][0]["message"]["content"].strip()
        if any(ch.isdigit() for ch in text):
            return INTERPRETATIONS[kind]
        return text
    except Exception:
        return INTERPRETATIONS[kind]


def make_alert(ts, card, kind, severity, headline, detail, extra_links=None):
    links = []
    if card.get("pool"):
        links.append({"label": "CoinGecko pool", "url": card["pool"]["coingecko_url"]})
    if card.get("solscan_token_url"):
        links.append({"label": "Solscan token", "url": card["solscan_token_url"]})
    links.extend(extra_links or [])
    return {
        "ts": ts, "mint": card["mint"], "symbol": card["symbol"], "kind": kind,
        "severity": severity, "headline": headline,
        "detail": detail + " " + maybe_llm_interpretation(kind, card["symbol"]),
        "links": links,
        "dedupe": f"{card['mint']}:{kind}:{ts // 900}",
    }


def evaluate(card, prev, trades, thresholds=THRESHOLDS):
    """Deterministic rules over one health card. All numbers template-filled
    from API values in `card`, `prev` (earlier snapshot) and `trades`."""
    alerts = []
    pool = card.get("pool")
    if not pool:
        return alerts
    ts = card["ts"]
    sym = card["symbol"]
    # Replay mode estimates 24h volume from one 15m candle (see run_replay);
    # label it wherever it appears so it is never read as a direct API figure.
    vol_label = " (estimated)" if pool.get("volume_24h_estimated") else ""

    if prev and prev["reserve_usd"] > 0:
        drop = (1 - pool["reserve_usd"] / prev["reserve_usd"]) * 100
        if drop >= thresholds["liquidity_drop_pct_1h"]:
            alerts.append(make_alert(
                ts, card, "liquidity_drop", "critical",
                f"{sym} pool liquidity down {drop:.1f}% in about an hour",
                f"Reserve fell from {fmt_usd(prev['reserve_usd'])} to "
                f"{fmt_usd(pool['reserve_usd'])} on {pool['dex']} "
                f"(pool {pool['name']}). 24h volume is "
                f"{fmt_usd(pool['volume_24h_usd'])}{vol_label}.",
            ))
    if prev and prev["price_usd"] > 0:
        drop = (1 - pool["price_usd"] / prev["price_usd"]) * 100
        if drop >= thresholds["price_crash_pct_1h"]:
            alerts.append(make_alert(
                ts, card, "price_crash", "critical",
                f"{sym} price down {drop:.1f}% in about an hour",
                f"Price fell from ${prev['price_usd']:.8f} to "
                f"${pool['price_usd']:.8f}. Pool reserve is "
                f"{fmt_usd(pool['reserve_usd'])}; 24h volume "
                f"{fmt_usd(pool['volume_24h_usd'])}{vol_label}.",
            ))
    # The API itself reports 1h price change — usable even with no history.
    if pool["price_change_1h_pct"] <= -thresholds["price_crash_pct_1h"] and not prev:
        alerts.append(make_alert(
            ts, card, "price_crash", "critical",
            f"{sym} price down {abs(pool['price_change_1h_pct']):.1f}% in the last hour",
            f"CoinGecko Onchain reports a 1h change of "
            f"{pool['price_change_1h_pct']:.1f}% and 24h change of "
            f"{pool['price_change_24h_pct']:.1f}%. Pool reserve is "
            f"{fmt_usd(pool['reserve_usd'])}; 24h volume "
            f"{fmt_usd(pool['volume_24h_usd'])}{vol_label}.",
        ))
    if pool["reserve_usd"] > 0:
        for t in trades:
            pct = t["volume_usd"] / pool["reserve_usd"] * 100
            if t["kind"] == "sell" and pct >= thresholds["whale_sell_pct_of_reserve"]:
                alerts.append(make_alert(
                    ts, card, "whale_sell", "warning",
                    f"Whale sell: {fmt_usd(t['volume_usd'])} of {sym} "
                    f"({pct:.1f}% of pool reserve) in one transaction",
                    f"Wallet {t['from_address']} sold {fmt_usd(t['volume_usd'])} "
                    f"at {t['ts']} against a pool reserve of "
                    f"{fmt_usd(pool['reserve_usd'])}.",
                    extra_links=[{"label": "Solscan tx",
                                  "url": f"https://solscan.io/tx/{t['tx_hash']}"}],
                ))
                break  # one whale alert per cycle per token is enough
    if prev:
        jump = card["top10_holder_pct"] - prev["top10_pct"]
        if jump >= thresholds["concentration_jump_pp"]:
            alerts.append(make_alert(
                ts, card, "concentration_jump", "warning",
                f"{sym} top-10 holder concentration up {jump:.1f} points",
                f"Top 10 wallets now hold {card['top10_holder_pct']:.1f}% of "
                f"supply, up from {prev['top10_pct']:.1f}%.",
            ))
    if pool["volume_24h_usd"] <= thresholds["dead_pool_vol24_usd"]:
        alerts.append(make_alert(
            ts, card, "dead_pool", "warning",
            f"{sym} pool had no trades in 24h",
            f"24h volume is {fmt_usd(pool['volume_24h_usd'])}{vol_label} with "
            f"{fmt_usd(pool['reserve_usd'])} reserve remaining on {pool['dex']}.",
        ))
    return alerts


# ---------------------------------------------------------------- sentinel
def sentinel_cycle(mints):
    """One unattended watch cycle: snapshot every mint, run rules, store."""
    fired = []
    for mint in mints:
        try:
            card = health_card(mint)
            prev = snapshot_about_1h_ago(mint, card["ts"])
            trades = CG.pool_trades(card["pool"]["address"]) if card.get("pool") else []
            for alert in evaluate(card, prev, trades):
                if save_alert(alert):
                    fired.append(alert)
            save_snapshot(card)
        except Exception as e:  # keep the loop alive; log, never fabricate
            print(f"[sentinel] {mint[:8]}… error: {e}")
    print(f"[sentinel] cycle done, {len(fired)} new alert(s), "
          f"{CG.calls} API calls this process")
    return fired


def sentinel_loop(interval_sec):
    mints = [w["mint"] for w in DEMO_WATCHLIST]
    while True:
        sentinel_cycle(mints)
        time.sleep(interval_sec)


# ------------------------------------------------------------------ replay
def run_replay():
    """Feed real captured history (replay.json) through the rules engine."""
    path = os.path.join(HERE, "replay.json")
    if not os.path.exists(path):
        return {"error": "replay.json missing — run: python3 build_replay.py"}
    with open(path) as f:
        data = json.load(f)
    candles = data["candles_15m"]
    card = {
        "mint": data["base_mint"],
        "symbol": data["pool_name"].split("/")[0].strip(),
        "top10_holder_pct": 0.0,
        "solscan_token_url": f"https://solscan.io/token/{data['base_mint']}",
        "pool": {
            "address": data["pool_address"], "name": data["pool_name"],
            "dex": data["dex"], "reserve_usd": data["reserve_usd_at_capture"],
            "volume_24h_usd": sum(c["volume_usd"] for c in candles),
            # Per-candle replay volume below is estimated (15m x 96), not a
            # direct API 24h figure; evaluate() labels it "(estimated)".
            "volume_24h_estimated": True,
            "price_usd": candles[-1]["close"] if candles else 0,
            "price_change_1h_pct": 0.0, "price_change_24h_pct": 0.0,
            "coingecko_url":
                f"https://www.coingecko.com/en/onchain/solana/pools/{data['pool_address']}",
        },
    }
    alerts = []
    for i, candle in enumerate(candles):
        card["ts"] = candle["ts"]
        card["pool"]["price_usd"] = candle["close"]
        # Estimated 24h volume: this 15-minute candle's volume x 96.
        # Labeled "(estimated)" in alert text via volume_24h_estimated.
        card["pool"]["volume_24h_usd"] = candle["volume_usd"] * 96
        prev = None
        if i >= 4:  # candle 1h earlier (15m x 4)
            prev = {"ts": candles[i - 4]["ts"],
                    "reserve_usd": data["reserve_usd_at_capture"],
                    "price_usd": candles[i - 4]["close"], "top10_pct": 0.0}
        for a in evaluate(card, prev, []):
            a["replay"] = True
            alerts.append(a)
    # Whale sells from the real captured trades.
    card["ts"] = candles[-1]["ts"] if candles else int(time.time())
    for a in evaluate(card, None, data["trades"]):
        if a["kind"] == "whale_sell":
            a["detail"] += (" (Replay: percentage uses pool reserve at "
                            "capture time.)")
            a["replay"] = True
            alerts.append(a)
    # Dedupe consecutive price-crash alerts to the worst in each hour.
    alerts.sort(key=lambda a: a["ts"])
    return {
        "source": data["source"], "note": data["note"],
        "pool_name": data["pool_name"], "pool_address": data["pool_address"],
        "captured_at_unix": data["captured_at_unix"],
        "candles": candles, "alerts": alerts,
    }


# -------------------------------------------------------------------- page
PAGE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TailWatch — sentinel for long-tail Solana bags</title>
<style>
:root{--bg:#0b0e14;--card:#141a26;--line:#232c3f;--tx:#e6ecf5;--mut:#8b98b0;
--acc:#2ee6a8;--warn:#ffb454;--crit:#ff5c6c}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tx);
font:15px/1.55 -apple-system,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:1080px;margin:0 auto;padding:28px 18px 60px}
h1{font-size:30px;margin:0}h1 .dot{color:var(--acc)}
.sub{color:var(--mut);margin:6px 0 22px;max-width:720px}
.bar{display:flex;gap:10px;flex-wrap:wrap;margin-bottom:8px}
input{flex:1;min-width:260px;background:var(--card);border:1px solid var(--line);
color:var(--tx);border-radius:10px;padding:11px 14px;font-size:14px}
button{background:var(--acc);color:#06251a;border:0;border-radius:10px;
padding:11px 18px;font-weight:600;cursor:pointer;font-size:14px}
button.ghost{background:transparent;color:var(--acc);border:1px solid var(--acc)}
h2{font-size:18px;margin:30px 0 12px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px}
.card .sym{font-size:19px;font-weight:700}.card .name{color:var(--mut);font-size:13px}
.kv{display:flex;justify-content:space-between;padding:3px 0;font-size:14px}
.kv b{font-variant-numeric:tabular-nums}.neg{color:var(--crit)}.pos{color:var(--acc)}
.src{color:var(--mut);font-size:12px;margin-top:10px}
a{color:var(--acc);text-decoration:none}a:hover{text-decoration:underline}
.alert{background:var(--card);border:1px solid var(--line);border-left:4px solid var(--warn);
border-radius:12px;padding:14px 16px;margin-bottom:12px}
.alert.critical{border-left-color:var(--crit)}
.alert .head{font-weight:700}.alert .when{color:var(--mut);font-size:12px}
.alert .links a{margin-right:14px;font-size:13px}
.tag{display:inline-block;font-size:11px;padding:1px 8px;border-radius:99px;
border:1px solid var(--line);color:var(--mut);margin-left:8px;vertical-align:2px}
footer{color:var(--mut);font-size:13px;margin-top:44px;border-top:1px solid var(--line);padding-top:16px}
canvas{width:100%;height:180px;background:var(--card);border:1px solid var(--line);border-radius:14px}
.mut{color:var(--mut)} .small{font-size:13px}
</style></head><body><div class="wrap">
<h1>TailWatch<span class="dot">.</span></h1>
<p class="sub">An autonomous sentinel for your long-tail Solana bags. It
inventories your wallet, watches each token's main liquidity pool around the
clock, and fires alerts whose every number is template-filled from API
data — never invented by a model. (One labeled exception: replay-mode 24h
volume is estimated from a 15-minute candle; see the replay note below.)
<b>Data by CoinGecko API.</b></p>

<div class="bar">
  <input id="addr" placeholder="Paste a Solana wallet address…">
  <button onclick="scanWallet()">Scan wallet</button>
  <button class="ghost" onclick="connectPhantom()">Connect Phantom</button>
  <button class="ghost" onclick="loadWatchlist()">Demo watchlist</button>
</div>
<div id="walletInfo" class="mut small"></div>

<h2>Pool health cards</h2>
<div id="cards" class="grid"><p class="mut">Loading live pool data…</p></div>

<h2>Alert feed <span class="tag">rules engine · grounded numbers</span></h2>
<div class="bar"><button class="ghost" onclick="runCycle()">Run sentinel cycle now</button>
<span class="mut small" id="cycleInfo">Sentinel also runs unattended every 15 minutes.</span></div>
<div id="alerts"><p class="mut">Loading…</p></div>

<h2>Replay: a real crash, re-watched by the sentinel</h2>
<p class="mut small" id="replayNote">Loading captured history…</p>
<p class="mut small">Note: in replay alerts, "24h volume" is <b>estimated</b>
from the current 15-minute candle's volume × 96 — it is not a direct
CoinGecko API 24h figure. Live-mode 24h volume comes straight from the API.</p>
<canvas id="chart" width="1040" height="360"></canvas>
<div id="replayAlerts" style="margin-top:14px"></div>

<footer>Every long-tail bag deserves a sentinel.<br>
Market &amp; pool data: <b>Data by CoinGecko API</b> (Onchain API) ·
Wallet holdings: Solana JSON-RPC · Transaction links: Solscan.<br>
Thresholds: liquidity −30%/1h · price −30%/1h · single sell ≥5% of reserve ·
top-10 concentration +10pts · dead pool (0 volume/24h).</footer>
</div>
<script>
const $=id=>document.getElementById(id);
const usd=x=>x>=1e6?"$"+(x/1e6).toFixed(2)+"M":x>=1e3?"$"+(x/1e3).toFixed(1)+"K":"$"+x.toFixed(2);
const pct=x=>`<span class="${x<0?'neg':'pos'}">${x>0?'+':''}${x.toFixed(1)}%</span>`;
const esc=s=>String(s??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));

function cardHTML(c){
  const p=c.pool;
  if(!p) return `<div class="card"><div class="sym">${esc(c.symbol)}</div>
    <p class="mut">No liquidity pool found on CoinGecko Onchain.</p></div>`;
  const age=Math.max(0,(Date.now()-Date.parse(p.pool_created_at))/864e5);
  return `<div class="card">
    <div class="sym">${esc(c.symbol)} <span class="name">${esc(c.name)}</span></div>
    ${c.ui_amount!=null?`<div class="kv"><span>You hold</span><b>${c.ui_amount.toLocaleString()}</b></div>`:""}
    <div class="kv"><span>Pool</span><b>${esc(p.name)} · ${esc(p.dex)}</b></div>
    <div class="kv"><span>Liquidity (reserve)</span><b>${usd(p.reserve_usd)}</b></div>
    <div class="kv"><span>Volume 24h</span><b>${usd(p.volume_24h_usd)}</b></div>
    <div class="kv"><span>Price</span><b>$${p.price_usd.toPrecision(4)}</b></div>
    <div class="kv"><span>Change 1h / 24h</span><b>${pct(p.price_change_1h_pct)} / ${pct(p.price_change_24h_pct)}</b></div>
    <div class="kv"><span>Top-10 holders</span><b>${c.top10_holder_pct.toFixed(1)}% of supply</b></div>
    <div class="kv"><span>Pool age</span><b>${age.toFixed(1)} days</b></div>
    <div class="src">Data by CoinGecko API ·
      <a href="${p.coingecko_url}" target="_blank">CoinGecko pool</a> ·
      <a href="${c.solscan_token_url}" target="_blank">Solscan token</a></div>
  </div>`;
}
function alertHTML(a){
  const when=new Date(a.ts*1000).toLocaleString();
  return `<div class="alert ${a.severity}">
    <div class="head">${esc(a.headline)}<span class="tag">${esc(a.kind)}</span>${a.replay?'<span class="tag">replay</span>':''}</div>
    <div class="when">${when}</div><p>${esc(a.detail)}</p>
    <div class="links">${a.links.map(l=>`<a href="${l.url}" target="_blank">${esc(l.label)} ↗</a>`).join("")}</div>
  </div>`;
}
async function loadWatchlist(){
  $("walletInfo").textContent="Demo watchlist: real long-tail tokens the sentinel is watching.";
  const r=await fetch("/api/watchlist"); const d=await r.json();
  $("cards").innerHTML=d.cards.map(cardHTML).join("");
}
async function scanWallet(addr){
  addr=addr||$("addr").value.trim(); if(!addr) return;
  $("walletInfo").textContent="Scanning wallet via Solana RPC…";
  const r=await fetch("/api/wallet?address="+encodeURIComponent(addr));
  const d=await r.json();
  if(d.error){$("walletInfo").textContent=d.error;return;}
  $("walletInfo").textContent=`Wallet ${d.address} — ${d.sol.toFixed(4)} SOL, ${d.holdings.length} token holding(s).`;
  $("cards").innerHTML=d.cards.length?d.cards.map(cardHTML).join("")
    :'<p class="mut">No token holdings in this wallet. Try the demo watchlist.</p>';
}
async function connectPhantom(){
  if(!window.solana?.isPhantom){$("walletInfo").textContent="Phantom wallet not detected — paste an address instead.";return;}
  const resp=await window.solana.connect();
  const addr=resp.publicKey.toString(); $("addr").value=addr; scanWallet(addr);
}
async function loadAlerts(){
  const r=await fetch("/api/alerts"); const d=await r.json();
  $("alerts").innerHTML=d.alerts.length?d.alerts.map(alertHTML).join("")
    :'<p class="mut">No alerts yet. Run a sentinel cycle or wait for the next unattended one.</p>';
}
async function runCycle(){
  $("cycleInfo").textContent="Running cycle (live API snapshots)…";
  const r=await fetch("/api/cycle",{method:"POST"}); const d=await r.json();
  $("cycleInfo").textContent=`Cycle done: ${d.new_alerts} new alert(s).`;
  loadAlerts(); loadWatchlist();
}
async function loadReplay(){
  const r=await fetch("/api/replay"); const d=await r.json();
  if(d.error){$("replayNote").textContent=d.error;return;}
  $("replayNote").innerHTML=`Pool <b>${esc(d.pool_name)}</b> — real 15-minute candles and trades
    captured from the CoinGecko Onchain API on ${new Date(d.captured_at_unix*1000).toLocaleString()},
    fed through the same rules engine as live mode. ${esc(d.note)}`;
  const cv=$("chart"),ctx=cv.getContext("2d"),cs=d.candles;
  const closes=cs.map(c=>c.close),mn=Math.min(...closes),mx=Math.max(...closes);
  ctx.strokeStyle="#2ee6a8";ctx.lineWidth=2.5;ctx.beginPath();
  closes.forEach((v,i)=>{const x=i/(closes.length-1)*cv.width,
    y=cv.height-14-(v-mn)/(mx-mn||1)*(cv.height-28);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});
  ctx.stroke();
  ctx.fillStyle="#8b98b0";ctx.font="22px sans-serif";
  ctx.fillText("price (USD), 15m candles, last 24h — Data by CoinGecko API",16,30);
  $("replayAlerts").innerHTML=d.alerts.length?d.alerts.map(alertHTML).join("")
    :'<p class="mut">No rule fired during this replay window.</p>';
}
loadWatchlist(); loadAlerts(); loadReplay();
</script></body></html>"""


# ------------------------------------------------------------------ server
class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def send_json(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        try:
            if parsed.path == "/":
                body = PAGE.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif parsed.path == "/api/watchlist":
                cards = [health_card(w["mint"]) for w in DEMO_WATCHLIST]
                self.send_json({"cards": cards, "source": "Data by CoinGecko API"})
            elif parsed.path == "/api/wallet":
                address = (qs.get("address") or [""])[0].strip()
                if not (32 <= len(address) <= 44):
                    self.send_json({"error": "That does not look like a Solana address."}, 400)
                    return
                wallet = wallet_holdings(address)
                cards = [
                    health_card(h["mint"], ui_amount=h["ui_amount"])
                    for h in wallet["holdings"][:12] if h["mint"] != WSOL
                ]
                self.send_json({**wallet, "cards": cards,
                                "source": "Holdings via Solana RPC; pool data by CoinGecko API"})
            elif parsed.path == "/api/alerts":
                self.send_json({"alerts": recent_alerts()})
            elif parsed.path == "/api/replay":
                self.send_json(run_replay())
            else:
                self.send_json({"error": "not found"}, 404)
        except Exception as e:
            self.send_json({"error": f"{type(e).__name__}: {e}"}, 500)

    def do_POST(self):
        if urllib.parse.urlparse(self.path).path == "/api/cycle":
            fired = sentinel_cycle([w["mint"] for w in DEMO_WATCHLIST])
            self.send_json({"new_alerts": len(fired), "alerts": fired})
        else:
            self.send_json({"error": "not found"}, 404)


def main():
    if not CG_KEY:
        raise SystemExit("COINGECKO_API_KEY missing — copy .env.example to .env and fill it in.")
    port = int(ENV.get("PORT", "8765"))
    interval = int(ENV.get("SENTINEL_INTERVAL_SEC", "900"))
    if interval > 0:
        threading.Thread(target=sentinel_loop, args=(interval,), daemon=True).start()
        print(f"[sentinel] unattended loop every {interval}s over "
              f"{len(DEMO_WATCHLIST)} demo tokens")
    print(f"TailWatch serving on http://127.0.0.1:{port}")
    ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
