#!/usr/bin/env python3
"""Build replay.json from REAL CoinGecko Onchain API history.

Captures hourly OHLCV candles + recent trades for one Solana pool that
actually crashed, so the demo replay runs the same rules engine over
genuine historical data. Nothing here is synthesized: every number in
replay.json came from the API at capture time (recorded in the file).
"""
import json
import os
import sys
import time
import urllib.request

BASE = "https://pro-api.coingecko.com/api/v3"
HERE = os.path.dirname(os.path.abspath(__file__))


def load_key():
    key = os.environ.get("COINGECKO_API_KEY")
    if key:
        return key
    with open(os.path.join(HERE, ".env")) as f:
        for line in f:
            if line.startswith("COINGECKO_API_KEY="):
                return line.strip().split("=", 1)[1]
    raise SystemExit("COINGECKO_API_KEY not found")


def cg(path, key):
    req = urllib.request.Request(
        BASE + path, headers={"x-cg-pro-api-key": key, "accept": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def main():
    pool = sys.argv[1] if len(sys.argv) > 1 else "HdngvFTYVLFETcmv5ND3G3upH4yNR5r6NLyFUJtYD5mo"
    key = load_key()

    pool_info = cg(f"/onchain/networks/solana/pools/{pool}", key)["data"]
    attrs = pool_info["attributes"]
    base_mint = pool_info["relationships"]["base_token"]["data"]["id"].split("_", 1)[1]

    # 15-minute candles for the last 24h (96 candles)
    ohlcv = cg(
        f"/onchain/networks/solana/pools/{pool}/ohlcv/minute?aggregate=15&limit=96", key
    )["data"]["attributes"]["ohlcv_list"]
    candles = [
        {"ts": c[0], "open": c[1], "high": c[2], "low": c[3], "close": c[4], "volume_usd": c[5]}
        for c in sorted(ohlcv, key=lambda x: x[0])
    ]

    trades_raw = cg(f"/onchain/networks/solana/pools/{pool}/trades", key)["data"]
    trades = []
    for t in trades_raw:
        a = t["attributes"]
        trades.append(
            {
                "ts": a["block_timestamp"],
                "kind": a["kind"],
                "volume_usd": float(a.get("volume_in_usd") or 0),
                "tx_hash": a["tx_hash"],
                "from_address": a.get("tx_from_address"),
            }
        )
    trades.sort(key=lambda x: x["ts"])

    replay = {
        "source": "CoinGecko Onchain API (pro-api.coingecko.com/api/v3/onchain)",
        "captured_at_unix": int(time.time()),
        "network": "solana",
        "pool_address": pool,
        "pool_name": attrs.get("name"),
        "base_mint": base_mint,
        "dex": pool_info["relationships"]["dex"]["data"]["id"],
        "reserve_usd_at_capture": float(attrs.get("reserve_in_usd") or 0),
        "pool_created_at": attrs.get("pool_created_at"),
        "candles_15m": candles,
        "trades": trades,
        "note": (
            "Real historical data captured from the CoinGecko Onchain API. "
            "Replay feeds these candles/trades through the same rules engine "
            "as live mode. Historical pool reserve is not exposed by the API, "
            "so whale-sell percentages in replay are computed against the "
            "reserve reported at capture time and labeled as such."
        ),
    }
    out = os.path.join(HERE, "replay.json")
    with open(out, "w") as f:
        json.dump(replay, f, indent=1)
    print(f"wrote {out}: {len(candles)} candles, {len(trades)} trades, pool {attrs.get('name')}")
    if candles:
        closes = [c["close"] for c in candles]
        print(f"price range in window: max={max(closes):.8f} min={min(closes):.8f} "
              f"drawdown={(min(closes)/max(closes)-1)*100:.1f}%")


if __name__ == "__main__":
    main()
