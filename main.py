import asyncio
import json
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional
import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

app = FastAPI(title="Polymarket 5m & 15m Fast Arbitrage Scanner + Demo")

GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
ASSETS = ["btc", "eth", "sol", "xrp"]
TIMEFRAMES = [("5m", 300), ("15m", 900)]

class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    demo_mode: str = "taker_only"     # "taker_only" (risk-free < $1 after fees) or "maker_sim" (0% fee resting bids)
    stake_per_trade_usdc: float = 10.0
    min_net_profit_pct: float = 0.50
    max_concurrent_trades: int = 4
    scan_interval_sec: float = 1.5

config = PolyConfig()

demo_state = {
    "starting_balance": 100.0,
    "free_usdc": 100.0,
    "locked_usdc": 0.0,
    "realized_pnl": 0.0,
    "total_fees_paid": 0.0,
    "wins": 0,
    "losses": 0,
    "open_positions": [],
    "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": 100.0}],
}

latest_markets: List[dict] = []
trade_history: List[dict] = []
activity_logs: List[str] = []
ws_clients: List[WebSocket] = []
poly_latency_ms: int = 0
active_slugs: set = set()
state_lock = asyncio.Lock()

def log_event(msg: str):
    ts = time.strftime("%H:%M:%S")
    entry = f"[{ts}] {msg}"
    activity_logs.insert(0, entry)
    if len(activity_logs) > 150:
        activity_logs.pop()
    print(entry)

def calc_taker_fee(shares: float, price: float, rate: float, exponent: float) -> float:
    if rate <= 0 or price <= 0 or price >= 1:
        return 0.0
    return shares * rate * ((price * (1.0 - price)) ** exponent)

def simulate_clob_buy(asks: List[dict], shares_needed: float, fee_rate: float, exponent: float, is_maker: bool) -> Optional[dict]:
    if not asks or shares_needed <= 0:
        return None
    # Polymarket CLOB returns asks unsorted/descending sometimes -> sort lowest price first!
    sorted_asks = sorted(asks, key=lambda x: float(x["price"]))
    rem = shares_needed
    raw_cost = 0.0
    fee_cost = 0.0
    for lvl in sorted_asks:
        p = float(lvl["price"])
        sz = float(lvl["size"])
        take = min(rem, sz)
        raw_cost += take * p
        if not is_maker:
            fee_cost += calc_taker_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        return None
    return {
        "top_price": float(sorted_asks[0]["price"]),
        "avg_price": raw_cost / shares_needed,
        "raw_cost": raw_cost,
        "fee_cost": fee_cost,
        "total_cost": raw_cost + fee_cost,
    }

async def fetch_active_fast_markets(client: httpx.AsyncClient) -> List[dict]:
    now = int(time.time())
    slugs = []
    for asset in ASSETS:
        for tf, dur in TIMEFRAMES:
            t_start = (now // dur) * dur
            slugs.append((asset, tf, f"{asset}-updown-{tf}-{t_start}"))

    async def get_event(asset, tf, slug):
        try:
            r = await client.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=6.0)
            arr = r.json()
            if not arr:
                return None
            ev = arr[0]
            mkts = ev.get("markets") or []
            if not mkts:
                return None
            m = mkts[0]
            if m.get("closed"):
                return None
            token_ids = json.loads(m["clobTokenIds"]) if isinstance(m["clobTokenIds"], str) else m["clobTokenIds"]
            outcomes = json.loads(m["outcomes"]) if isinstance(m["outcomes"], str) else m["outcomes"]
            if len(token_ids) < 2:
                return None
            fs = m.get("feeSchedule") or {}
            fees_enabled = m.get("feesEnabled", True)
            rate = float(fs.get("rate", 0.05 if fees_enabled else 0.0))
            exp = float(fs.get("exponent", 1))
            end_dt = m.get("endDate") or ev.get("endDate")
            secs_left = 0
            if end_dt:
                secs_left = max(0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time()))
            return {
                "slug": slug,
                "asset": asset.upper(),
                "tf": tf,
                "question": m.get("question") or ev.get("title"),
                "up_token": token_ids[0],
                "down_token": token_ids[1],
                "outcomes": outcomes,
                "fee_rate": rate,
                "fee_exp": exp,
                "secs_left": secs_left,
                "url": f"https://polymarket.com/event/{slug}",
            }
        except Exception:
            return None

    res = await asyncio.gather(*[get_event(a, tf, s) for a, tf, s in slugs])
    return [x for x in res if x is not None]

async def analyze_market_book(client: httpx.AsyncClient, m: dict) -> Optional[dict]:
    global poly_latency_ms
    try:
        t0 = time.time()
        r1, r2 = await asyncio.gather(
            client.get(f"{CLOB_URL}/book", params={"token_id": m["up_token"]}, timeout=5.0),
            client.get(f"{CLOB_URL}/book", params={"token_id": m["down_token"]}, timeout=5.0),
        )
        poly_latency_ms = int((time.time() - t0) * 1000)
        b_up, b_dn = r1.json(), r2.json()
    except Exception:
        return None

    asks_up = sorted(b_up.get("asks") or [], key=lambda x: float(x["price"]))
    asks_dn = sorted(b_dn.get("asks") or [], key=lambda x: float(x["price"]))
    bids_up = sorted(b_up.get("bids") or [], key=lambda x: float(x["price"]), reverse=True)
    bids_dn = sorted(b_dn.get("bids") or [], key=lambda x: float(x["price"]), reverse=True)

    if not (asks_up and asks_dn and bids_up and bids_dn):
        return None

    up_ask, dn_ask = float(asks_up[0]["price"]), float(asks_dn[0]["price"])
    up_bid, dn_bid = float(bids_up[0]["price"]), float(bids_dn[0]["price"])

    raw_ask_sum = up_ask + dn_ask
    raw_bid_sum = up_bid + dn_bid
    est_shares = config.stake_per_trade_usdc / max(raw_ask_sum, 0.01)

    # Exact Taker simulation (includes Nov 2026 dynamic taker fees!)
    t_up = simulate_clob_buy(asks_up, est_shares, m["fee_rate"], m["fee_exp"], is_maker=False)
    t_dn = simulate_clob_buy(asks_dn, est_shares, m["fee_rate"], m["fee_exp"], is_maker=False)

    taker_net_pct = -99.0
    taker_net_usdc = 0.0
    taker_fees = 0.0
    taker_total_cost = 0.0
    if t_up and t_dn:
        taker_total_cost = t_up["total_cost"] + t_dn["total_cost"]
        taker_fees = t_up["fee_cost"] + t_dn["fee_cost"]
        payout = est_shares * 1.0
        taker_net_usdc = payout - taker_total_cost
        taker_net_pct = (taker_net_usdc / taker_total_cost) * 100

    # Maker 0%-Fee Resting Bid Edge (if you place bids at up_bid + dn_bid)
    maker_cost = est_shares * raw_bid_sum
    maker_net_usdc = (est_shares * 1.0) - maker_cost
    maker_net_pct = (maker_net_usdc / max(maker_cost, 0.01)) * 100

    return {
        **m,
        "up_ask": round(up_ask, 4),
        "dn_ask": round(dn_ask, 4),
        "up_bid": round(up_bid, 4),
        "dn_bid": round(dn_bid, 4),
        "raw_ask_sum": round(raw_ask_sum, 4),
        "raw_bid_sum": round(raw_bid_sum, 4),
        "shares": round(est_shares, 2),
        "taker_fees_usdc": round(taker_fees, 4),
        "taker_cost_usdc": round(taker_total_cost, 4),
        "taker_net_usdc": round(taker_net_usdc, 4),
        "taker_net_pct": round(taker_net_pct, 2),
        "maker_net_usdc": round(maker_net_usdc, 4),
        "maker_net_pct": round(maker_net_pct, 2),
    }

async def check_settlements(client: httpx.AsyncClient):
    """Auto-settle expired 5m/15m Demo bundles every cycle!"""
    now_ts = time.time()
    still_open = []
    for pos in list(demo_state["open_positions"]):
        if now_ts < pos["settle_at"] + 10:
            still_open.append(pos)
            continue
        try:
            r = await client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            if arr and arr[0].get("markets") and arr[0]["markets"][0].get("closed"):
                payout = pos["shares"] * 1.0  # Full Up+Down bundle ALWAYS pays $1.00 per pair!
                pnl = payout - pos["cost_usdc"]
                async with state_lock:
                    demo_state["locked_usdc"] = max(0.0, demo_state["locked_usdc"] - pos["cost_usdc"])
                    demo_state["free_usdc"] += payout
                    demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + pnl, 4)
                    if pnl >= 0:
                        demo_state["wins"] += 1
                    else:
                        demo_state["losses"] += 1
                    demo_state["equity_curve"].append({
                        "time": time.strftime("%H:%M:%S"),
                        "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2)
                    })
                    active_slugs.discard(pos["slug"])
                trade_history.insert(0, {**pos, "status": "SETTLED ($1.00/pair)", "pnl": round(pnl, 4)})
                log_event(f"SETTLED {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
            else:
                still_open.append(pos)
        except Exception:
            still_open.append(pos)
    demo_state["open_positions"] = still_open

async def enter_demo_bundle(mkt: dict, force_mode: str = None):
    mode = force_mode or config.demo_mode
    slug = mkt["slug"]
    async with state_lock:
        if slug in active_slugs or len(demo_state["open_positions"]) >= config.max_concurrent_trades:
            return
        if mode == "taker_only":
            cost = mkt["taker_cost_usdc"]
            fees = mkt["taker_fees_usdc"]
            label = "TAKER BUNDLE"
        else:
            cost = round(mkt["shares"] * mkt["raw_bid_sum"], 4)
            fees = 0.0
            label = "MAKER BID (0% Fee)"
        if cost <= 0 or demo_state["free_usdc"] < cost:
            return
        demo_state["free_usdc"] -= cost
        demo_state["locked_usdc"] += cost
        demo_state["total_fees_paid"] = round(demo_state["total_fees_paid"] + fees, 4)
        active_slugs.add(slug)

        pos = {
            "id": str(uuid.uuid4())[:6],
            "slug": slug,
            "asset": mkt["asset"],
            "tf": mkt["tf"],
            "type": label,
            "shares": mkt["shares"],
            "cost_usdc": round(cost, 4),
            "fees_usdc": round(fees, 4),
            "expected_pnl": round((mkt["shares"] * 1.0) - cost, 4),
            "settle_at": time.time() + mkt["secs_left"],
            "entered_at": time.strftime("%H:%M:%S"),
        }
        demo_state["open_positions"].append(pos)
    log_event(f"ENTERED {pos['asset']} {pos['tf']} ({label}) | Cost: ${cost:.2f} -> Payout: ${mkt['shares']:.2f}")

async def scanner_loop():
    global latest_markets
    log_event("Started Polymarket 5m & 15m Live Scanner (BTC, ETH, SOL, XRP).")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await check_settlements(client)
                mkts = await fetch_active_fast_markets(client)
                analyzed = await asyncio.gather(*[analyze_market_book(client, m) for m in mkts])
                valid = [x for x in analyzed if x is not None]
                valid.sort(key=lambda x: x["taker_net_pct"], reverse=True)
                latest_markets = valid

                if config.freestyle_demo_active:
                    for m in valid:
                        if m["secs_left"] < 25:
                            continue  # Skip right before expiry
                        edge = m["taker_net_pct"] if config.demo_mode == "taker_only" else m["maker_net_pct"]
                        if edge >= config.min_net_profit_pct:
                            await enter_demo_bundle(m)

                payload = {
                    "config": config.model_dump(),
                    "demo": demo_state,
                    "latency_ms": poly_latency_ms,
                    "markets": latest_markets,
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
async def health():
    return {"status": "alive"}

@app.get("/")
async def dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.post("/api/config")
async def update_config(new_cfg: PolyConfig):
    global config
    config = new_cfg
    log_event(f"Config updated | Mode: {config.demo_mode} | Stake: ${config.stake_per_trade_usdc} | MinProfit: {config.min_net_profit_pct}%")
    return {"status": "ok"}

@app.post("/api/demo/reset")
async def reset_demo(starting_balance: float = 100.0):
    async with state_lock:
        demo_state.update({
            "starting_balance": starting_balance,
            "free_usdc": starting_balance,
            "locked_usdc": 0.0,
            "realized_pnl": 0.0,
            "total_fees_paid": 0.0,
            "wins": 0, "losses": 0,
            "open_positions": [],
            "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": starting_balance}],
        })
        active_slugs.clear()
        trade_history.clear()
    log_event(f"Demo Wallet reset to ${starting_balance:.2f} USDC.")
    return {"status": "ok"}

@app.post("/api/test/{slug}")
async def manual_test(slug: str):
    m = next((x for x in latest_markets if x["slug"] == slug), None)
    if not m:
        return {"status": "error"}
    await enter_demo_bundle(m)
    return {"status": "ok"}

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    ws_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in ws_clients:
            ws_clients.remove(websocket)
