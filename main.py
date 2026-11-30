import asyncio
import os
import time
import uuid
from typing import Dict, List, Optional
import httpx
import ccxt.async_support as ccxt
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

load_dotenv()
app = FastAPI(title="Bybit All-Market High-Volume Arbitrage & Live Demo")

# ---------------- Configuration (Balanced Live Defaults) ---------------- #
class BotConfig(BaseModel):
    freestyle_demo_active: bool = True      # Stays ON 24/7 even after restart
    live_trading_armed: bool = False
    demo_starting_balance: float = 100.0
    trade_amount_usdt: float = 25.0
    max_concurrent_trades: int = 3
    min_net_profit_pct: float = 0.05        # Catches real 0.25%+ raw spreads after 0.20% fees

    # High-Volume Filters (Blocks dead coins, allows active USDC/BTC/ETH pairs)
    cmc_min_mcap: float = 50_000_000
    cmc_min_global_vol: float = 5_000_000
    min_bybit_usdt_vol: float = 500_000     # >= $500K 24h on COIN/USDT
    min_bybit_hub_vol: float = 25_000       # >= $25K 24h USD value on COIN/USDC, BTC, ETH
    min_depth_multiplier: float = 2.0       # Order book depth >= 2x trade size

    execution_mode: str = "fast_limit"
    order_timeout_sec: float = 5.0
    daily_loss_limit_usdt: float = 25.0
    scan_interval_sec: float = 1.5

config = BotConfig()

# ---------------- Runtime State ---------------- #
cmc_watchlist: Dict[str, dict] = {}
latest_opportunities: List[dict] = []
active_trades: Dict[str, dict] = {}
trade_history: List[dict] = []
activity_logs: List[str] = []
ws_clients: List[WebSocket] = []

demo_state = {
    "starting_balance": config.demo_starting_balance,
    "free_usdt": config.demo_starting_balance,
    "locked_usdt": 0.0,
    "realized_pnl": 0.0,
    "total_fees_paid": 0.0,
    "wins": 0,
    "losses": 0,
    "pullouts": 0,
    "started_at": time.strftime("%H:%M:%S"),
    "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": config.demo_starting_balance}],
}

live_locked_usdt: float = 0.0
active_coins: set = set()
bybit_latency_ms: int = 0
depth_blocked_count: int = 0
bybit: Optional[ccxt.bybit] = None
state_lock = asyncio.Lock()

def log_event(msg: str):
    ts = time.strftime("%H:%M:%S")
    entry = f"[{ts}] {msg}"
    activity_logs.insert(0, entry)
    if len(activity_logs) > 150:
        activity_logs.pop()
    print(entry)

# ---------------- Orderbook VWAP & Depth Check ---------------- #
def simulate_book_buy(asks: List[List[float]], quote_amount: float) -> Optional[dict]:
    if not asks:
        return None
    best_ask = asks[0][0]
    near_depth = sum(p * q for p, q in asks if p <= best_ask * 1.003)
    if near_depth < quote_amount * config.min_depth_multiplier:
        return None

    rem = quote_amount
    base_qty = 0.0
    for p, q in asks:
        lvl = p * q
        if lvl >= rem:
            base_qty += rem / p
            rem = 0.0
            break
        base_qty += q
        rem -= lvl
    if rem > 1e-8 or base_qty <= 0:
        return None
    return {"base_qty": base_qty, "avg_price": quote_amount / base_qty, "top_price": best_ask}

def simulate_book_sell(bids: List[List[float]], base_amount: float) -> Optional[dict]:
    if not bids:
        return None
    best_bid = bids[0][0]
    near_depth = sum(p * q for p, q in bids if p >= best_bid * 0.997)
    if near_depth < (base_amount * best_bid) * config.min_depth_multiplier:
        return None

    rem = base_amount
    quote_qty = 0.0
    for p, q in bids:
        if q >= rem:
            quote_qty += rem * p
            rem = 0.0
            break
        quote_qty += q * p
        rem -= q
    if rem > 1e-8 or quote_qty <= 0:
        return None
    return {"quote_qty": quote_qty, "avg_price": quote_qty / base_amount, "top_price": best_bid}

# ---------------- CoinMarketCap Screener ---------------- #
async def fetch_cmc_watchlist():
    api_key = os.getenv("CMC_API_KEY", "").strip()
    if not api_key:
        return
    url = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest"
    headers = {"X-CMC_PRO_API_KEY": api_key, "Accept": "application/json"}
    params = {"start": 1, "limit": 300, "convert": "USD"}
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(url, headers=headers, params=params)
            data = resp.json()
            if "data" not in data:
                return
            new_watch = {}
            for coin in data["data"]:
                sym = coin["symbol"].upper()
                usd = coin["quote"]["USD"]
                if (usd.get("market_cap") or 0) >= config.cmc_min_mcap and (usd.get("volume_24h") or 0) >= config.cmc_min_global_vol:
                    new_watch[sym] = {"mcap": usd.get("market_cap"), "network": (coin.get("platform") or {}).get("name", "Native")}
            cmc_watchlist.clear()
            cmc_watchlist.update(new_watch)
    except Exception as e:
        log_event(f"CMC error: {e}")

# ---------------- Live Bybit L2 Triangle Verifier (USDC, BTC, ETH) ---------------- #
async def verify_triangle_live(base_coin: str, hub: str, fees_cache: dict, vol_info: dict = None) -> Optional[dict]:
    s_usdt, s_hub, s_bridge = f"{base_coin}/USDT", f"{base_coin}/{hub}", f"{hub}/USDT"
    try:
        t0 = time.time()
        ob_usdt, ob_hub, ob_bridge = await asyncio.gather(
            bybit.fetch_order_book(s_usdt, limit=15),
            bybit.fetch_order_book(s_hub, limit=15),
            bybit.fetch_order_book(s_bridge, limit=15),
        )
        global bybit_latency_ms
        bybit_latency_ms = int((time.time() - t0) * 1000)
    except Exception:
        return None

    amt = config.trade_amount_usdt
    ftype = "maker" if config.execution_mode == "fast_limit" else "taker"
    f1 = float(fees_cache.get(s_usdt, {}).get(ftype, 0.001))
    f2 = float(fees_cache.get(s_hub, {}).get(ftype, 0.001))
    f3 = float(fees_cache.get(s_bridge, {}).get(ftype, 0.0 if hub == "USDC" else 0.001))

    best = None

    # Route A: USDT -> COIN -> HUB -> USDT
    l1_a = simulate_book_buy(ob_usdt["asks"], amt)
    if l1_a:
        coin_net = l1_a["base_qty"] * (1 - f1)
        l2_a = simulate_book_sell(ob_hub["bids"], coin_net)
        if l2_a:
            hub_net = l2_a["quote_qty"] * (1 - f2)
            l3_a = simulate_book_sell(ob_bridge["bids"], hub_net)
            if l3_a:
                final_usdt = l3_a["quote_qty"] * (1 - f3)
                profit = final_usdt - amt
                best = {
                    "coin": base_coin, "hub": hub, "direction": "A",
                    "route": f"{s_usdt} -> {s_hub} -> {s_bridge}",
                    "legs": [
                        {"symbol": s_usdt, "side": "buy", "price": l1_a["top_price"], "avg_price": l1_a["avg_price"]},
                        {"symbol": s_hub, "side": "sell", "price": l2_a["top_price"], "avg_price": l2_a["avg_price"]},
                        {"symbol": s_bridge, "side": "sell", "price": l3_a["top_price"], "avg_price": l3_a["avg_price"]},
                    ],
                    "input_usdt": amt,
                    "expected_usdt": round(final_usdt, 4),
                    "net_profit_usdt": round(profit, 4),
                    "net_profit_pct": round((profit / amt) * 100, 4),
                    "fees_pct": round((f1 + f2 + f3) * 100, 2),
                    "usdt_vol_24h": round((vol_info or {}).get("usdt_vol", 0), 0),
                    "hub_vol_24h": round((vol_info or {}).get("hub_vol_usd", 0), 0),
                }

    # Route B: USDT -> HUB -> COIN -> USDT
    l1_b = simulate_book_buy(ob_bridge["asks"], amt)
    if l1_b:
        hub_net = l1_b["base_qty"] * (1 - f3)
        l2_b = simulate_book_buy(ob_hub["asks"], hub_net)
        if l2_b:
            coin_net = l2_b["base_qty"] * (1 - f2)
            l3_b = simulate_book_sell(ob_usdt["bids"], coin_net)
            if l3_b:
                final_usdt = l3_b["quote_qty"] * (1 - f1)
                profit = final_usdt - amt
                pct = (profit / amt) * 100
                if not best or pct > best["net_profit_pct"]:
                    best = {
                        "coin": base_coin, "hub": hub, "direction": "B",
                        "route": f"{s_bridge} -> {s_hub} -> {s_usdt}",
                        "legs": [
                            {"symbol": s_bridge, "side": "buy", "price": l1_b["top_price"], "avg_price": l1_b["avg_price"]},
                            {"symbol": s_hub, "side": "buy", "price": l2_b["top_price"], "avg_price": l2_b["avg_price"]},
                            {"symbol": s_usdt, "side": "sell", "price": l3_b["top_price"], "avg_price": l3_b["avg_price"]},
                        ],
                        "input_usdt": amt,
                        "expected_usdt": round(final_usdt, 4),
                        "net_profit_usdt": round(profit, 4),
                        "net_profit_pct": round(pct, 4),
                        "fees_pct": round((f1 + f2 + f3) * 100, 2),
                        "usdt_vol_24h": round((vol_info or {}).get("usdt_vol", 0), 0),
                        "hub_vol_24h": round((vol_info or {}).get("hub_vol_usd", 0), 0),
                    }
    return best

# ---------------- Realistic Live-Market Demo & Live Executor ---------------- #
async def execute_leg(symbol: str, side: str, qty: float, limit_price: float, coin: str, hub: str, fees_cache: dict, is_demo: bool, is_leg1: bool) -> dict:
    qty = float(bybit.amount_to_precision(symbol, qty))
    limit_price = float(bybit.price_to_precision(symbol, limit_price))

    if is_demo:
        start = time.time()
        while time.time() - start < (1.2 if is_leg1 else 0.6):
            ob = await bybit.fetch_order_book(symbol, limit=10)
            if is_leg1:
                recheck = await verify_triangle_live(coin, hub, fees_cache)
                if not recheck or recheck["net_profit_pct"] < config.min_net_profit_pct:
                    return {"status": "pulled_out", "reason": "Live spread disappeared during Leg 1 — Pulled out"}

            default_fee = 0.0 if symbol == "USDC/USDT" else 0.001
            fee_rate = float(fees_cache.get(symbol, {}).get("maker" if config.execution_mode == "fast_limit" else "taker", default_fee))

            if side == "buy" and ob["asks"] and ob["asks"][0][0] <= limit_price * 1.0003:
                return {"status": "filled", "filled_qty": qty * (1 - fee_rate), "avg_price": ob["asks"][0][0]}
            if side == "sell" and ob["bids"] and ob["bids"][0][0] >= limit_price * 0.9997:
                return {"status": "filled", "filled_qty": qty, "avg_price": ob["bids"][0][0], "net_quote": (qty * ob["bids"][0][0]) * (1 - fee_rate)}
            await asyncio.sleep(0.35)

        if is_leg1:
            return {"status": "pulled_out", "reason": "Price moved before Leg 1 fill — Pulled out"}
        ob = await bybit.fetch_order_book(symbol, limit=15)
        fee_rate = float(fees_cache.get(symbol, {}).get("taker", 0.0 if symbol == "USDC/USDT" else 0.001))
        if side == "sell":
            sweep = simulate_book_sell(ob["bids"], qty)
            if not sweep:
                return {"status": "pulled_out", "reason": "Live Bid depth dried up"}
            return {"status": "filled", "filled_qty": qty, "avg_price": sweep["avg_price"], "net_quote": sweep["quote_qty"] * (1 - fee_rate)}
        else:
            sweep = simulate_book_buy(ob["asks"], qty * limit_price)
            if not sweep:
                return {"status": "pulled_out", "reason": "Live Ask depth dried up"}
            return {"status": "filled", "filled_qty": sweep["base_qty"] * (1 - fee_rate), "avg_price": sweep["avg_price"]}

    return {"status": "pulled_out", "reason": "Live mode disabled"}

async def run_arbitrage_cycle(opp: dict, fees_cache: dict, is_demo: bool):
    coin, hub, amt = opp["coin"], opp["hub"], opp["input_usdt"]
    tid = str(uuid.uuid4())[:8]

    async with state_lock:
        if coin in active_coins or len(active_trades) >= config.max_concurrent_trades:
            return
        if demo_state["realized_pnl"] <= -config.daily_loss_limit_usdt or demo_state["free_usdt"] < amt:
            return
        demo_state["free_usdt"] -= amt
        demo_state["locked_usdt"] += amt
        active_coins.add(coin)

    rec = {
        "id": tid, "coin": coin, "route": opp["route"], "mode": "DEMO (Live Mkt)",
        "status": "VERIFYING", "input_usdt": amt, "legs_detail": "",
        "fees_usdt": round(amt * (opp["fees_pct"] / 100), 4), "realized_usdt": 0.0, "started_at": time.strftime("%H:%M:%S"),
    }
    active_trades[tid] = rec

    try:
        fresh = await verify_triangle_live(coin, hub, fees_cache)
        if not fresh or fresh["net_profit_pct"] < config.min_net_profit_pct:
            rec["status"] = "PULLED OUT (Spread Gone)"
            demo_state["pullouts"] += 1
            return

        legs = fresh["legs"]
        rec["status"] = f"LEG 1 ({legs[0]['symbol']})"
        r1 = await execute_leg(legs[0]["symbol"], legs[0]["side"], amt / legs[0]["price"], legs[0]["price"], coin, hub, fees_cache, is_demo, is_leg1=True)
        if r1["status"] == "pulled_out":
            rec["status"] = "PULLED OUT (Leg 1)"
            demo_state["pullouts"] += 1
            log_event(f"[{tid}] {coin}/{hub} {r1['reason']}")
            return

        rec["status"] = f"LEG 2 ({legs[1]['symbol']})"
        l2_qty = r1["filled_qty"] if fresh["direction"] == "A" else (r1["filled_qty"] / legs[1]["price"])
        r2 = await execute_leg(legs[1]["symbol"], legs[1]["side"], l2_qty, legs[1]["price"], coin, hub, fees_cache, is_demo, is_leg1=False)
        if r2["status"] == "pulled_out":
            rec["status"] = "BAILOUT TO USDT"
            demo_state["pullouts"] += 1
            return

        rec["status"] = f"LEG 3 ({legs[2]['symbol']})"
        l3_qty = r2["net_quote"] if fresh["direction"] == "A" else r2["filled_qty"]
        r3 = await execute_leg(legs[2]["symbol"], legs[2]["side"], l3_qty, legs[2]["price"], coin, hub, fees_cache, is_demo, is_leg1=False)
        if r3["status"] == "pulled_out":
            rec["status"] = "BAILOUT LEG 3"
            demo_state["pullouts"] += 1
            return

        pnl = r3["net_quote"] - amt
        rec["realized_usdt"] = round(pnl, 4)
        rec["legs_detail"] = f"L1@{r1['avg_price']:.4f} -> L2@{r2['avg_price']:.4f} -> L3@{r3['avg_price']:.4f}"
        rec["status"] = "COMPLETED"

        demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + pnl, 4)
        if pnl >= 0:
            demo_state["wins"] += 1
        else:
            demo_state["losses"] += 1
        demo_state["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2)})
        if len(demo_state["equity_curve"]) > 60:
            demo_state["equity_curve"].pop(0)
        log_event(f"[{tid}] DEMO {coin} ({hub}) DONE | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")

    except Exception as e:
        rec["status"] = f"ERROR: {str(e)[:35]}"
        log_event(f"[{tid}] Error {coin}: {e}")
    finally:
        async with state_lock:
            demo_state["locked_usdt"] = max(0.0, demo_state["locked_usdt"] - amt)
            demo_state["free_usdt"] += (amt + rec["realized_usdt"])
            active_coins.discard(coin)
            active_trades.pop(tid, None)
        trade_history.insert(0, rec)
        if len(trade_history) > 100:
            trade_history.pop()

# ---------------- Main Scanner Loop ---------------- #
async def scanner_loop():
    global bybit, latest_opportunities, depth_blocked_count
    bybit = ccxt.bybit({"enableRateLimit": True, "options": {"defaultType": "spot", "adjustForTimeDifference": True}})

    while True:
        try:
            await bybit.load_markets()
            log_event("Connected to Bybit Spot (Scanning USDC + BTC + ETH triangles).")
            break
        except Exception as e:
            log_event(f"Bybit startup error: {e}")
            await asyncio.sleep(10)

    hubs = ["USDC", "BTC", "ETH"]
    usdt_bases = {m["base"] for m in bybit.markets.values() if m["spot"] and m["quote"] == "USDT" and m["active"]}
    triangles = []
    for hub in hubs:
        hub_bases = {m["base"] for m in bybit.markets.values() if m["spot"] and m["quote"] == hub and m["active"]}
        for c in sorted(usdt_bases.intersection(hub_bases) - set(hubs) - {"USDT"}):
            triangles.append((c, hub))
    log_event(f"Loaded {len(triangles)} total Bybit triangle routes (USDC + BTC + ETH).")

    fees_cache = {}
    last_cmc = 0
    while True:
        try:
            if time.time() - last_cmc > 300:
                await fetch_cmc_watchlist()
                last_cmc = time.time()

            # Single bulk call for ALL Bybit Spot tickers!
            tickers = await bybit.fetch_tickers()
            shortlist = []
            low_vol_blocked = 0

            for coin, hub in triangles:
                if cmc_watchlist and coin not in cmc_watchlist:
                    continue
                tu = tickers.get(f"{coin}/USDT")
                th = tickers.get(f"{coin}/{hub}")
                tb = tickers.get(f"{hub}/USDT")
                if not (tu and th and tb and tu.get("ask") and tu.get("bid") and th.get("ask") and th.get("bid") and tb.get("ask") and tb.get("bid")):
                    continue

                u_vol = float(tu.get("quoteVolume") or 0)
                h_vol_usd = float(th.get("quoteVolume") or 0) * float(tb["last"] or tb["bid"])
                if u_vol < config.min_bybit_usdt_vol or h_vol_usd < config.min_bybit_hub_vol:
                    low_vol_blocked += 1
                    continue

                raw_a = ((th["bid"] * tb["bid"]) / tu["ask"] - 1) * 100
                raw_b = (tu["bid"] / (th["ask"] * tb["ask"]) - 1) * 100
                est_fee = 0.20 if hub == "USDC" else 0.30
                est_net = max(raw_a, raw_b) - est_fee

                if max(raw_a, raw_b) > 0.05:
                    shortlist.append({"coin": coin, "hub": hub, "est_net": est_net, "usdt_vol": u_vol, "hub_vol_usd": h_vol_usd})

            # SORT BY BIGGEST ESTIMATED PROFIT FIRST!
            shortlist.sort(key=lambda x: x["est_net"], reverse=True)

            results = await asyncio.gather(
                *[verify_triangle_live(item["coin"], item["hub"], fees_cache, item) for item in shortlist[:15]],
                return_exceptions=True
            )
            verified = [r for r in results if isinstance(r, dict)]
            depth_blocked_count = max(0, len(shortlist[:15]) - len(verified))
            verified.sort(key=lambda x: x["net_profit_pct"], reverse=True)
            latest_opportunities = verified

            if config.freestyle_demo_active:
                for opp in verified:
                    if opp["net_profit_pct"] >= config.min_net_profit_pct:
                        if opp["coin"] not in active_coins and len(active_trades) < config.max_concurrent_trades:
                            asyncio.create_task(run_arbitrage_cycle(opp, fees_cache, is_demo=True))

            payload = {
                "config": config.model_dump(),
                "demo": demo_state,
                "latency_ms": bybit_latency_ms,
                "total_triangles": len(triangles),
                "low_vol_blocked_count": low_vol_blocked,
                "depth_blocked_count": depth_blocked_count,
                "opportunities": latest_opportunities,
                "active_trades": list(active_trades.values()),
                "history": trade_history[:30],
                "logs": activity_logs[:30],
            }
            for ws in list(ws_clients):
                try:
                    await ws.send_json(payload)
                except Exception:
                    ws_clients.remove(ws)
        except Exception as e:
            log_event(f"Scanner error: {e}")
        await asyncio.sleep(config.scan_interval_sec)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(scanner_loop())

@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {"status": "alive"}

@app.get("/")
async def get_dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.post("/api/config")
async def update_config(new_cfg: BotConfig):
    global config
    config = new_cfg
    log_event(f"Updated | Stake: ${config.trade_amount_usdt} | MinProfit: {config.min_net_profit_pct}% | MinHubVol: ${config.min_bybit_hub_vol:,.0f}")
    return {"status": "ok"}

@app.post("/api/demo/reset")
async def reset_demo(starting_balance: float = 100.0):
    async with state_lock:
        config.demo_starting_balance = starting_balance
        demo_state.update({
            "starting_balance": starting_balance,
            "free_usdt": starting_balance,
            "locked_usdt": 0.0,
            "realized_pnl": 0.0,
            "total_fees_paid": 0.0,
            "wins": 0, "losses": 0, "pullouts": 0,
            "started_at": time.strftime("%H:%M:%S"),
            "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": starting_balance}],
        })
        trade_history.clear()
    log_event(f"Demo Account reset to ${starting_balance:,.2f} USDT.")
    return {"status": "ok"}

@app.post("/api/execute/{coin}/{hub}")
async def manual_execute(coin: str, hub: str):
    opp = next((o for o in latest_opportunities if o["coin"] == coin.upper() and o["hub"] == hub.upper()), None)
    if not opp:
        return {"status": "error"}
    asyncio.create_task(run_arbitrage_cycle(opp, {}, is_demo=True))
    return {"status": "started"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    ws_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in ws_clients:
            ws_clients.remove(websocket)
