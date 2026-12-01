import asyncio
import csv
import io
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo
import httpx
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel

app = FastAPI(title="Polymarket Multi-Window Speed Engine (5m / 15m / 1h / 4h / <24h)")

GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
WS_MARKET_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

FAST_ASSETS = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype"]
HOURLY_ASSETS = [("btc", "bitcoin"), ("eth", "ethereum"), ("sol", "solana"), ("xrp", "xrp")]
SHORT_TFS = [("5m", 300), ("15m", 900)]
MID_TFS = [("4h", 14400)]

try:
    ET_TZ = ZoneInfo("America/New_York")
except Exception:
    ET_TZ = timezone(timedelta(hours=-5))

class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    demo_mode: str = "taker_only"
    stake_per_trade_usdc: float = 20.0
    min_net_profit_pct: float = 0.85
    max_concurrent_trades: int = 8
    scan_interval_sec: float = 0.5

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

active_markets_meta: Dict[str, dict] = {}
local_books: Dict[str, dict] = {}
latest_markets: List[dict] = []
trade_history: List[dict] = []
activity_logs: List[str] = []
ws_clients: List[WebSocket] = []
ws_tick_age_ms: int = 0
last_ws_msg_ts: float = 0.0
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

def simulate_clob_buy(asks_dict: Dict[str, float], shares_needed: float, fee_rate: float, exponent: float, is_maker: bool) -> Optional[dict]:
    if not asks_dict or shares_needed <= 0:
        return None
    sorted_asks = sorted(((float(p), sz) for p, sz in asks_dict.items() if sz > 0), key=lambda x: x[0])
    if not sorted_asks:
        return None
    rem = shares_needed
    raw_cost = 0.0
    fee_cost = 0.0
    for p, sz in sorted_asks:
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
        "top_price": sorted_asks[0][0],
        "avg_price": raw_cost / shares_needed,
        "raw_cost": raw_cost,
        "fee_cost": fee_cost,
        "total_cost": raw_cost + fee_cost,
    }

def parse_gamma_market(m: dict, slug: str, asset_label: str, tf_label: str) -> Optional[dict]:
    if m.get("closed"):
        return None
    raw_tokens = m.get("clobTokenIds")
    if not raw_tokens:
        return None
    token_ids = json.loads(raw_tokens) if isinstance(raw_tokens, str) else raw_tokens
    if len(token_ids) != 2:
        return None
    fs = m.get("feeSchedule") or {}
    fees_enabled = m.get("feesEnabled", False)
    default_rate = 0.07 if (fees_enabled and tf_label in ("5m", "15m", "1h", "4h")) else (0.04 if fees_enabled else 0.0)
    rate = float(fs.get("rate", default_rate))
    exp = float(fs.get("exponent", 1))
    end_dt = m.get("endDate")
    if not end_dt:
        return None
    secs_left = max(0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time()))
    if secs_left <= 20:
        return None
    return {
        "slug": slug,
        "asset": asset_label,
        "tf": tf_label,
        "up_token": token_ids[0],
        "down_token": token_ids[1],
        "fee_rate": rate,
        "fee_exp": exp,
        "secs_left": secs_left,
        "end_ts": time.time() + secs_left,
        "url": f"https://polymarket.com/event/{slug}",
    }

async def fetch_all_fast_markets(client: httpx.AsyncClient) -> Dict[str, dict]:
    now = int(time.time())
    slug_jobs = []

    # 1. Deterministic 5m & 15m across 7 coins
    for asset in FAST_ASSETS:
        for tf, dur in SHORT_TFS:
            t_start = (now // dur) * dur
            slug_jobs.append((asset.upper(), tf, f"{asset}-updown-{tf}-{t_start}"))

    # 2. Deterministic 4h across top 4 coins
    for asset in ["btc", "eth", "sol", "xrp"]:
        for tf, dur in MID_TFS:
            t_start = (now // dur) * dur
            slug_jobs.append((asset.upper(), tf, f"{asset}-updown-{tf}-{t_start}"))

    # 3. Hourly (1h) ET-formatted slugs
    et_now = datetime.now(ET_TZ)
    month_str = et_now.strftime("%B").lower()
    day_num = et_now.day
    hr_12 = et_now.hour % 12 or 12
    ampm = "am" if et_now.hour < 12 else "pm"
    for ticker, full_name in HOURLY_ASSETS:
        slug_jobs.append((ticker.upper(), "1h", f"{full_name}-up-or-down-{month_str}-{day_num}-{hr_12}{ampm}-et"))

    sem = asyncio.Semaphore(12)

    async def get_event(asset_lbl, tf_lbl, slug):
        async with sem:
            try:
                r = await client.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=6.0)
                arr = r.json()
                if not arr:
                    return None
                ev = arr[0]
                mkts = ev.get("markets") or []
                if not mkts:
                    return None
                return parse_gamma_market(mkts[0], slug, asset_lbl, tf_lbl)
            except Exception:
                return None

    found = await asyncio.gather(*[get_event(a, tf, s) for a, tf, s in slug_jobs])
    result = {x["slug"]: x for x in found if x is not None}

    # 4. Bonus: Top Ending-Soon (<24h) general binary markets (often 0% fee!)
    try:
        r = await client.get(f"{GAMMA_URL}/markets", params={"active": "true", "closed": "false", "limit": 40, "order": "volume24hr", "ascending": "false"}, timeout=6.0)
        added = 0
        for m in (r.json() or []):
            slug = m.get("slug") or ""
            if not slug or slug in result:
                continue
            parsed = parse_gamma_market(m, slug, (m.get("question") or slug)[:12], "<24h")
            if parsed and parsed["secs_left"] <= 86400:
                result[slug] = parsed
                added += 1
                if added >= 8:
                    break
    except Exception:
        pass

    return result

async def seed_initial_books(client: httpx.AsyncClient, token_ids: List[str]):
    sem = asyncio.Semaphore(15)
    async def get_book(tid):
        async with sem:
            try:
                r = await client.get(f"{CLOB_URL}/book", params={"token_id": tid}, timeout=5.0)
                data = r.json()
                local_books[tid] = {
                    "bids": {str(x["price"]): float(x["size"]) for x in (data.get("bids") or [])},
                    "asks": {str(x["price"]): float(x["size"]) for x in (data.get("asks") or [])},
                }
            except Exception:
                pass
    await asyncio.gather(*[get_book(t) for t in token_ids])

def apply_ws_event(msg: dict):
    global last_ws_msg_ts
    last_ws_msg_ts = time.time()
    ev = msg.get("event_type")
    if ev == "book":
        tid = msg.get("asset_id")
        if tid:
            local_books[tid] = {
                "bids": {str(x["price"]): float(x["size"]) for x in (msg.get("bids") or [])},
                "asks": {str(x["price"]): float(x["size"]) for x in (msg.get("asks") or [])},
            }
    elif ev == "price_change":
        for ch in (msg.get("price_changes") or []):
            tid = ch.get("asset_id") or msg.get("asset_id")
            if not tid or tid not in local_books:
                continue
            side_key = "bids" if ch.get("side") == "BUY" else "asks"
            price_str = str(ch.get("price"))
            sz = float(ch.get("size") or 0)
            if sz <= 0:
                local_books[tid][side_key].pop(price_str, None)
            else:
                local_books[tid][side_key][price_str] = sz

def evaluate_all_markets() -> List[dict]:
    now_ts = time.time()
    out = []
    for slug, m in list(active_markets_meta.items()):
        try:
            b_up = local_books.get(m["up_token"])
            b_dn = local_books.get(m["down_token"])
            if not b_up or not b_dn:
                continue
            up_asks_valid = [float(p) for p, sz in b_up["asks"].items() if sz > 0]
            dn_asks_valid = [float(p) for p, sz in b_dn["asks"].items() if sz > 0]
            up_bids_valid = [float(p) for p, sz in b_up["bids"].items() if sz > 0]
            dn_bids_valid = [float(p) for p, sz in b_dn["bids"].items() if sz > 0]
            if not (up_asks_valid and dn_asks_valid and up_bids_valid and dn_bids_valid):
                continue

            up_ask, dn_ask = min(up_asks_valid), min(dn_asks_valid)
            up_bid, dn_bid = max(up_bids_valid), max(dn_bids_valid)
            raw_ask_sum = up_ask + dn_ask
            raw_bid_sum = up_bid + dn_bid
            est_shares = config.stake_per_trade_usdc / max(raw_ask_sum, 0.01)

            t_up = simulate_clob_buy(b_up["asks"], est_shares, m["fee_rate"], m["fee_exp"], is_maker=False)
            t_dn = simulate_clob_buy(b_dn["asks"], est_shares, m["fee_rate"], m["fee_exp"], is_maker=False)

            taker_net_pct, taker_net_usdc, taker_fees, taker_total_cost = -99.0, 0.0, 0.0, 0.0
            if t_up and t_dn:
                taker_total_cost = t_up["total_cost"] + t_dn["total_cost"]
                taker_fees = t_up["fee_cost"] + t_dn["fee_cost"]
                taker_net_usdc = (est_shares * 1.0) - taker_total_cost
                taker_net_pct = (taker_net_usdc / taker_total_cost) * 100

            maker_cost = est_shares * raw_bid_sum
            maker_net_usdc = (est_shares * 1.0) - maker_cost
            maker_net_pct = (maker_net_usdc / max(maker_cost, 0.01)) * 100

            out.append({
                **m,
                "secs_left": max(0, int(m["end_ts"] - now_ts)),
                "up_ask": round(up_ask, 4), "dn_ask": round(dn_ask, 4),
                "up_bid": round(up_bid, 4), "dn_bid": round(dn_bid, 4),
                "raw_ask_sum": round(raw_ask_sum, 4), "raw_bid_sum": round(raw_bid_sum, 4),
                "shares": round(est_shares, 2),
                "taker_fees_usdc": round(taker_fees, 4), "taker_cost_usdc": round(taker_total_cost, 4),
                "taker_net_usdc": round(taker_net_usdc, 4), "taker_net_pct": round(taker_net_pct, 2),
                "maker_net_usdc": round(maker_net_usdc, 4), "maker_net_pct": round(maker_net_pct, 2),
            })
        except Exception:
            continue
    out.sort(key=lambda x: x["taker_net_pct"], reverse=True)
    return out

def update_live_maker_fills(valid_markets: List[dict]):
    mkt_map = {m["slug"]: m for m in valid_markets}
    for pos in demo_state["open_positions"]:
        if pos["type"] != "MAKER BID (0% Fee)":
            continue
        m = mkt_map.get(pos["slug"])
        if not m:
            continue
        if not pos["up_filled"] and m["up_ask"] <= pos["up_price"]:
            pos["up_filled"] = True
            log_event(f"WS MAKER FILL ✅ {pos['asset']} {pos['tf']} UP @ ${pos['up_price']}")
        if not pos["dn_filled"] and m["dn_ask"] <= pos["dn_price"]:
            pos["dn_filled"] = True
            log_event(f"WS MAKER FILL ✅ {pos['asset']} {pos['tf']} DOWN @ ${pos['dn_price']}")

async def check_settlements(client: httpx.AsyncClient):
    now_ts = time.time()
    still_open = []
    for pos in list(demo_state["open_positions"]):
        if now_ts < pos["settle_at"] + 10:
            still_open.append(pos)
            continue
        try:
            url = f"{GAMMA_URL}/events" if pos["tf"] != "<24h" else f"{GAMMA_URL}/markets"
            r = await client.get(url, params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            mkt = None
            if arr:
                mkt = arr[0]["markets"][0] if (pos["tf"] != "<24h" and arr[0].get("markets")) else arr[0]
            if mkt and mkt.get("closed"):
                prices = json.loads(mkt["outcomePrices"]) if isinstance(mkt.get("outcomePrices"), str) else (mkt.get("outcomePrices") or ["0.5", "0.5"])
                up_win, dn_win = float(prices[0]), float(prices[1])
                if not (pos["up_filled"] and pos["dn_filled"]) and max(up_win, dn_win) < 0.99:
                    still_open.append(pos)
                    continue

                if pos["up_filled"] and pos["dn_filled"]:
                    payout, actual_cost, status_lbl = pos["shares"] * 1.0, pos["cost_usdc"], "SETTLED ($1.00/pair)"
                elif pos["up_filled"]:
                    payout = pos["shares"] * (1.0 if up_win >= 0.99 else 0.0)
                    actual_cost = pos["up_cost"]
                    status_lbl = "1-LEG ONLY (UP Won)" if payout > 0 else "1-LEG ONLY (UP Lost)"
                elif pos["dn_filled"]:
                    payout = pos["shares"] * (1.0 if dn_win >= 0.99 else 0.0)
                    actual_cost = pos["dn_cost"]
                    status_lbl = "1-LEG ONLY (DN Won)" if payout > 0 else "1-LEG ONLY (DN Lost)"
                else:
                    payout, actual_cost, status_lbl = 0.0, 0.0, "UNFILLED (0% PnL)"

                pnl = payout - actual_cost
                refund = pos["cost_usdc"] - actual_cost
                async with state_lock:
                    demo_state["locked_usdc"] = max(0.0, demo_state["locked_usdc"] - pos["cost_usdc"])
                    demo_state["free_usdc"] += (payout + refund)
                    demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + pnl, 4)
                    if pnl > 0:
                        demo_state["wins"] += 1
                    elif pnl < 0:
                        demo_state["losses"] += 1
                    demo_state["equity_curve"].append({
                        "time": time.strftime("%H:%M:%S"),
                        "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2)
                    })
                    active_slugs.discard(pos["slug"])

                trade_history.insert(0, {
                    "id": pos["id"], "entered_at": pos["entered_at"], "asset": pos["asset"], "tf": pos["tf"],
                    "type": pos["type"], "shares": pos["shares"], "up_price": pos["up_price"], "dn_price": pos["dn_price"],
                    "fees_usdc": pos["fees_usdc"], "cost_usdc": round(actual_cost, 4),
                    "status": status_lbl, "pnl": round(pnl, 4)
                })
                log_event(f"{status_lbl} | {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
            else:
                still_open.append(pos)
        except Exception:
            still_open.append(pos)
    demo_state["open_positions"] = still_open

async def enter_demo_bundle(mkt: dict):
    slug = mkt["slug"]
    async with state_lock:
        if slug in active_slugs or len(demo_state["open_positions"]) >= config.max_concurrent_trades:
            return
        if config.demo_mode == "taker_only":
            cost = mkt["taker_cost_usdc"]
            fees = mkt["taker_fees_usdc"]
            up_p, dn_p = mkt["up_ask"], mkt["dn_ask"]
            up_c = round(mkt["shares"] * up_p + (fees / 2), 4)
            dn_c = round(cost - up_c, 4)
            up_f, dn_f = True, True
            cheap_first = "UP first" if up_p <= dn_p else "DN first"
            label = f"TAKER WS ({cheap_first})"
        else:
            up_p, dn_p = mkt["up_bid"], mkt["dn_bid"]
            up_c = round(mkt["shares"] * up_p, 4)
            dn_c = round(mkt["shares"] * dn_p, 4)
            cost = round(up_c + dn_c, 4)
            fees = 0.0
            up_f, dn_f = False, False
            label = "MAKER BID (0% Fee)"

        if cost <= 0 or demo_state["free_usdc"] < cost:
            return
        demo_state["free_usdc"] -= cost
        demo_state["locked_usdc"] += cost
        demo_state["total_fees_paid"] = round(demo_state["total_fees_paid"] + fees, 4)
        active_slugs.add(slug)

        pos = {
            "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
            "type": label, "shares": mkt["shares"], "up_price": up_p, "dn_price": dn_p,
            "up_cost": up_c, "dn_cost": dn_c, "cost_usdc": round(cost, 4), "fees_usdc": round(fees, 4),
            "up_filled": up_f, "dn_filled": dn_f,
            "expected_pnl": round((mkt["shares"] * 1.0) - cost, 4),
            "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
        }
        demo_state["open_positions"].append(pos)
    log_event(f"⚡ WS ENTRY {pos['asset']} {pos['tf']} ({label}) | Cost: ${cost:.2f} -> Est +${pos['expected_pnl']:.2f}")

async def process_realtime_edge():
    global latest_markets
    valid = evaluate_all_markets()
    latest_markets = valid
    update_live_maker_fills(valid)
    if config.freestyle_demo_active:
        for m in valid:
            if m["secs_left"] < 25:
                continue
            edge = m["taker_net_pct"] if config.demo_mode == "taker_only" else m["maker_net_pct"]
            if edge >= config.min_net_profit_pct:
                await enter_demo_bundle(m)

async def ws_stream_worker():
    global active_markets_meta, last_ws_msg_ts
    log_event("Starting Multi-Window WebSocket Engine (5m/15m/1h/4h/<24h)...")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                current_window = int(time.time()) // 300
                active_markets_meta = await fetch_all_fast_markets(client)
                token_ids = []
                for m in active_markets_meta.values():
                    token_ids.extend([m["up_token"], m["down_token"]])

                if not token_ids:
                    log_event("Waiting for active markets...")
                    await asyncio.sleep(3)
                    continue

                await seed_initial_books(client, token_ids)
                await process_realtime_edge()

                async with websockets.connect(WS_MARKET_URL, ping_interval=None, open_timeout=10) as ws:
                    await ws.send(json.dumps({"assets_ids": token_ids, "type": "market"}))
                    last_ws_msg_ts = time.time()
                    log_event(f"WS Connected! Streaming {len(active_markets_meta)} markets (5m/15m/1h/4h/<24h).")

                    async def pinger():
                        while True:
                            await asyncio.sleep(10)
                            await ws.send("PING")

                    ping_task = asyncio.create_task(pinger())
                    try:
                        while (int(time.time()) // 300) == current_window:
                            try:
                                raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                            except asyncio.TimeoutError:
                                log_event("WS silent >15s — reconnecting...")
                                break
                            if raw == "PONG":
                                last_ws_msg_ts = time.time()
                                continue
                            data = json.loads(raw)
                            events = data if isinstance(data, list) else [data]
                            for ev in events:
                                if isinstance(ev, dict):
                                    apply_ws_event(ev)
                            await process_realtime_edge()
                    finally:
                        ping_task.cancel()
            except Exception as e:
                log_event(f"WS worker error: {e}")
                await asyncio.sleep(2)

def build_payload() -> dict:
    age = int((time.time() - last_ws_msg_ts) * 1000) if last_ws_msg_ts else 0
    mkts = latest_markets or evaluate_all_markets()
    return {
        "config": config.model_dump(),
        "demo": demo_state,
        "latency_ms": age,
        "markets": mkts[:20],
        "history": trade_history[:50],
        "logs": activity_logs[:30],
    }

async def ui_and_settlement_loop():
    global latest_markets
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await check_settlements(client)
            except Exception as e:
                log_event(f"Settlement check error: {e}")
            try:
                latest_markets = evaluate_all_markets()
                payload = build_payload()
                for ws in list(ws_clients):
                    try:
                        await ws.send_json(payload)
                    except Exception:
                        ws_clients.remove(ws)
            except Exception as e:
                log_event(f"UI broadcast error: {e}")
            await asyncio.sleep(config.scan_interval_sec)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(ws_stream_worker())
    asyncio.create_task(ui_and_settlement_loop())

@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "alive"}

@app.get("/")
async def dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.get("/api/export/csv")
async def export_csv():
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["ID", "Entered_At", "Asset", "Timeframe", "Mode", "Shares", "Up_Price", "Down_Price", "Fees_USDC", "Actual_Cost_USDC", "Status", "Net_PnL_USDC"])
    for h in trade_history:
        writer.writerow([
            h.get("id"), h.get("entered_at"), h.get("asset"), h.get("tf"), h.get("type"),
            h.get("shares"), h.get("up_price"), h.get("dn_price"), h.get("fees_usdc"),
            h.get("cost_usdc"), h.get("status"), h.get("pnl")
        ])
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=polymarket_demo_results.csv"},
    )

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
            "starting_balance": starting_balance, "free_usdc": starting_balance, "locked_usdc": 0.0,
            "realized_pnl": 0.0, "total_fees_paid": 0.0, "wins": 0, "losses": 0,
            "open_positions": [], "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": starting_balance}],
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
        await websocket.send_json(build_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in ws_clients:
            ws_clients.remove(websocket)
