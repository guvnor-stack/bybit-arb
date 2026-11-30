import asyncio
import csv
import io
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

load_dotenv()

try:
    from polymarket import AsyncSecureClient
except ImportError:
    AsyncSecureClient = None

GAMMA_URL = "https://gamma-api.polymarket.com"
CLOB_URL = "https://clob.polymarket.com"
ASSETS = ["btc", "eth", "sol", "xrp"]
TIMEFRAMES = [("5m", 300), ("15m", 900)]

# Safety environment controls (set in Render -> Environment Variables, never hardcode secrets!)
POLY_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
POLY_WALLET_ADDRESS = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip()
ENV_LIVE_UNLOCKED = os.environ.get("POLYMARKET_LIVE", "false").strip().lower() == "true"
MAX_LIVE_STAKE_USDC = float(os.environ.get("MAX_LIVE_STAKE_USDC", "5.0"))


class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    live_trading_active: bool = False  # Double-lock: must also set POLYMARKET_LIVE=true
    demo_mode: str = "taker_only"      # "taker_only" or "maker_sim" (live trading ONLY uses taker_only)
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
live_history: List[dict] = []
activity_logs: List[str] = []
ws_clients: List[WebSocket] = []
poly_latency_ms: int = 0
active_slugs: set = set()
live_active_slugs: set = set()
state_lock = asyncio.Lock()
live_lock = asyncio.Lock()

live_client = None
live_wallet_status = "NOT CONNECTED (DEMO ONLY)"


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


def simulate_clob_buy(
    asks: List[dict], shares_needed: float, fee_rate: float, exponent: float, is_maker: bool
) -> Optional[dict]:
    if not asks or shares_needed <= 0:
        return None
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


async def init_live_client():
    global live_client, live_wallet_status
    if not POLY_PRIVATE_KEY or not POLY_WALLET_ADDRESS:
        live_wallet_status = "NOT CONNECTED (DEMO ONLY)"
        return
    if AsyncSecureClient is None:
        live_wallet_status = "SDK MISSING (RUN pip install polymarket-client)"
        log_event("WARNING: polymarket-client package not installed.")
        return
    try:
        live_client = await AsyncSecureClient.create(
            private_key=POLY_PRIVATE_KEY,
            wallet=POLY_WALLET_ADDRESS,
        )
        if ENV_LIVE_UNLOCKED:
            live_wallet_status = f"READY ({POLY_WALLET_ADDRESS[:6]}...{POLY_WALLET_ADDRESS[-4:]})"
            log_event(f"Live wallet connected & unlocked: {POLY_WALLET_ADDRESS[:6]}...{POLY_WALLET_ADDRESS[-4:]}")
        else:
            live_wallet_status = f"CONNECTED BUT LOCKED (SET POLYMARKET_LIVE=true)"
            log_event("Live wallet connected, but safety lock POLYMARKET_LIVE is false.")
    except Exception as e:
        live_client = None
        live_wallet_status = f"WALLET ERROR: {str(e)[:40]}"
        log_event(f"Failed to connect live wallet: {e}")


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

            raw_ids = m.get("positionIds") or m.get("clobTokenIds")
            token_ids = json.loads(raw_ids) if isinstance(raw_ids, str) else raw_ids
            outcomes = json.loads(m["outcomes"]) if isinstance(m["outcomes"], str) else m["outcomes"]
            if not token_ids or len(token_ids) < 2 or not outcomes or len(outcomes) < 2:
                return None

            # Bug fix: match Up and Down by actual outcome name instead of assuming index 0/1
            up_idx, dn_idx = 0, 1
            for idx, name in enumerate(outcomes):
                low = str(name).strip().lower()
                if low in ("up", "yes"):
                    up_idx = idx
                elif low in ("down", "no"):
                    dn_idx = idx

            fs = m.get("feeSchedule") or {}
            fees_enabled = m.get("feesEnabled", True)
            rate = float(fs.get("rate", 0.05 if fees_enabled else 0.0))
            exp = float(fs.get("exponent", 1))
            end_dt = m.get("endDate") or ev.get("endDate")
            secs_left = 0
            if end_dt:
                secs_left = max(
                    0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time())
                )
            return {
                "slug": slug,
                "asset": asset.upper(),
                "tf": tf,
                "question": m.get("question") or ev.get("title"),
                "up_token": str(token_ids[up_idx]),
                "down_token": str(token_ids[dn_idx]),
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
    """Auto-settle expired 5m/15m Demo bundles safely under state_lock."""
    now_ts = time.time()
    async with state_lock:
        positions_snapshot = list(demo_state["open_positions"])

    for pos in positions_snapshot:
        if now_ts < pos["settle_at"] + 10:
            continue
        try:
            r = await client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            if arr and arr[0].get("markets") and arr[0]["markets"][0].get("closed"):
                payout = pos["shares"] * 1.0
                pnl = payout - pos["cost_usdc"]
                # Bug fix: modify demo_state["open_positions"] ONLY inside state_lock
                async with state_lock:
                    if pos in demo_state["open_positions"]:
                        demo_state["open_positions"].remove(pos)
                        demo_state["locked_usdc"] = max(0.0, demo_state["locked_usdc"] - pos["cost_usdc"])
                        demo_state["free_usdc"] += payout
                        demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + pnl, 4)
                        if pnl >= 0:
                            demo_state["wins"] += 1
                        else:
                            demo_state["losses"] += 1
                        demo_state["equity_curve"].append({
                            "time": time.strftime("%H:%M:%S"),
                            "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2),
                        })
                        active_slugs.discard(pos["slug"])
                        trade_history.insert(0, {**pos, "status": "SETTLED ($1.00/pair)", "pnl": round(pnl, 4)})
                        log_event(f"SETTLED {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


async def enter_demo_bundle(mkt: dict, force_mode: str = None):
    mode = force_mode or config.demo_mode
    slug = mkt["slug"]
    async with state_lock:
        if slug in active_slugs or len(demo_state["open_positions"]) >= config.max_concurrent_trades:
            return
        if mode == "taker_only":
            cost = mkt["taker_cost_usdc"]
            fees = mkt["taker_fees_usdc"]
            label = "TAKER BUNDLE (DEMO)"
        else:
            cost = round(mkt["shares"] * mkt["raw_bid_sum"], 4)
            fees = 0.0
            label = "MAKER BID (DEMO)"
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
    log_event(f"DEMO ENTERED {pos['asset']} {pos['tf']} ({label}) | Cost: ${cost:.2f} -> Payout: ${mkt['shares']:.2f}")


def _resp_filled(resp) -> bool:
    if isinstance(resp, Exception) or resp is None:
        return False
    ok = bool(getattr(resp, "ok", False))
    status = str(getattr(resp, "status", "")).lower()
    return ok and status in ("matched", "filled")


async def emergency_panic_exit(asset_id: str, side_label: str, shares: float, mkt: dict):
    """If only ONE leg bought, immediately sell it back (FAK) to avoid directional risk."""
    log_event(f"[PANIC EXIT] Only {side_label} filled on {mkt['asset']} {mkt['tf']}! Dumping {shares} shares immediately...")
    for attempt in range(1, 4):
        try:
            sell_resp = await live_client.place_market_order(
                asset_id=asset_id,
                side="SELL",
                shares=f"{shares:.2f}",
                min_price="0.01",
                order_type="FAK",
            )
            if getattr(sell_resp, "ok", False):
                log_event(f"[PANIC EXIT OK] {side_label} sold on attempt {attempt} (Order: {getattr(sell_resp, 'order_id', 'n/a')})")
                return "PANIC_EXITED"
            log_event(f"[PANIC EXIT RETRY {attempt}] Rejected: {getattr(sell_resp, 'message', sell_resp)}")
        except Exception as e:
            log_event(f"[PANIC EXIT ERROR {attempt}] {e}")
        await asyncio.sleep(0.15)
    log_event(f"[CRITICAL] PANIC EXIT FAILED on {mkt['asset']} {mkt['tf']} ({side_label}) — check Polymarket UI immediately!")
    return "PANIC_EXIT_FAILED"


async def enter_live_bundle(mkt: dict):
    """Real-money automated execution using polymarket-client + Panic-Exit Rule."""
    if not (ENV_LIVE_UNLOCKED and config.live_trading_active and live_client is not None):
        return
    slug = mkt["slug"]
    async with live_lock:
        if slug in live_active_slugs or len(live_active_slugs) >= config.max_concurrent_trades:
            return
        budget = min(config.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        raw_sum = max(mkt["up_ask"] + mkt["dn_ask"], 0.01)
        target_shares = round(budget / raw_sum, 2)
        up_usdc = round(target_shares * mkt["up_ask"], 2)
        dn_usdc = round(target_shares * mkt["dn_ask"], 2)

        if up_usdc < 1.0 or dn_usdc < 1.0:
            log_event(f"[LIVE SKIP] {mkt['asset']} {mkt['tf']} order leg below $1 minimum (${up_usdc} / ${dn_usdc}).")
            return

        live_active_slugs.add(slug)

    log_event(f"[LIVE FIRING] {mkt['asset']} {mkt['tf']} | Up ${up_usdc:.2f} @ {mkt['up_ask']} & Dn ${dn_usdc:.2f} @ {mkt['dn_ask']}")

    # Fire BOTH legs simultaneously as Fill-Or-Kill (FOK)
    up_resp, dn_resp = await asyncio.gather(
        live_client.place_market_order(
            asset_id=mkt["up_token"],
            side="BUY",
            amount=f"{up_usdc:.2f}",
            max_price=f"{mkt['up_ask']:.2f}",
            order_type="FOK",
        ),
        live_client.place_market_order(
            asset_id=mkt["down_token"],
            side="BUY",
            amount=f"{dn_usdc:.2f}",
            max_price=f"{mkt['dn_ask']:.2f}",
            order_type="FOK",
        ),
        return_exceptions=True,
    )

    up_ok = _resp_filled(up_resp)
    dn_ok = _resp_filled(dn_resp)

    if up_ok and dn_ok:
        status = "LIVE_BOTH_FILLED"
        log_event(f"[LIVE SUCCESS] Both Up & Down filled on {mkt['asset']} {mkt['tf']}!")
    elif not up_ok and not dn_ok:
        status = "LIVE_MISSED_BOTH_SAFE"
        live_active_slugs.discard(slug)
        log_event(f"[LIVE MISSED] Neither leg filled on {mkt['asset']} {mkt['tf']} (FOK cancelled safely, $0 spent).")
    else:
        # ONE LEG FILLED, ONE LEG FAILED -> TRIGGER EMERGENCY PANIC EXIT!
        if up_ok:
            filled_token, filled_label, resp_obj = mkt["up_token"], "UP", up_resp
        else:
            filled_token, filled_label, resp_obj = mkt["down_token"], "DOWN", dn_resp

        filled_shares = float(getattr(resp_obj, "size_matched", None) or getattr(resp_obj, "taking_amount", None) or target_shares)
        status = await emergency_panic_exit(filled_token, filled_label, filled_shares, mkt)
        live_active_slugs.discard(slug)

    live_history.insert(0, {
        "entered_at": time.strftime("%H:%M:%S"),
        "asset": mkt["asset"],
        "tf": mkt["tf"],
        "slug": slug,
        "up_usdc": up_usdc,
        "dn_usdc": dn_usdc,
        "status": status,
    })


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

                for m in valid:
                    if m["secs_left"] < 25:
                        continue
                    edge = m["taker_net_pct"] if config.demo_mode == "taker_only" else m["maker_net_pct"]
                    if config.freestyle_demo_active and edge >= config.min_net_profit_pct:
                        await enter_demo_bundle(m)
                    # Live trades ONLY allowed when taker_net_pct meets threshold (never on maker_sim)
                    if (
                        ENV_LIVE_UNLOCKED
                        and config.live_trading_active
                        and m["taker_net_pct"] >= config.min_net_profit_pct
                    ):
                        await enter_live_bundle(m)

                payload = {
                    "config": config.model_dump(),
                    "live_status": live_wallet_status,
                    "env_live_unlocked": ENV_LIVE_UNLOCKED,
                    "max_live_stake": MAX_LIVE_STAKE_USDC,
                    "demo": demo_state,
                    "latency_ms": poly_latency_ms,
                    "markets": latest_markets,
                    "history": trade_history[:30],
                    "live_history": live_history[:20],
                    "logs": activity_logs[:40],
                }
                for ws in list(ws_clients):
                    try:
                        await ws.send_json(payload)
                    except Exception:
                        if ws in ws_clients:
                            ws_clients.remove(ws)
            except Exception as e:
                log_event(f"Scanner error: {e}")
            await asyncio.sleep(config.scan_interval_sec)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_live_client()
    task = asyncio.create_task(scanner_loop())
    yield
    task.cancel()


app = FastAPI(title="Polymarket 5m & 15m Arbitrage Bot", lifespan=lifespan)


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
    if new_cfg.live_trading_active and not ENV_LIVE_UNLOCKED:
        new_cfg.live_trading_active = False
        log_event("Blocked live trading toggle: set POLYMARKET_LIVE=true in Render Environment first.")
    config = new_cfg
    log_event(
        f"Config updated | Demo: {config.freestyle_demo_active} ({config.demo_mode}) | "
        f"Live: {config.live_trading_active} | Stake: ${config.stake_per_trade_usdc} | MinProfit: {config.min_net_profit_pct}%"
    )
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
            "wins": 0,
            "losses": 0,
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


def rows_to_csv_response(rows: List[dict], filename: str, priority_cols: List[str]) -> StreamingResponse:
    buf = io.StringIO()
    if not rows:
        buf.write("message\nNo records found\n")
    else:
        all_keys = []
        seen = set()
        for col in priority_cols:
            if any(col in r for r in rows) and col not in seen:
                all_keys.append(col)
                seen.add(col)
        for r in rows:
            for k, v in r.items():
                if k not in seen and not isinstance(v, (dict, list)):
                    all_keys.append(k)
                    seen.add(k)

        writer = csv.DictWriter(buf, fieldnames=all_keys, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in all_keys})

    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


@app.get("/api/export/demo.csv")
async def export_demo_csv():
    async with state_lock:
        rows = list(trade_history) + [
            {**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in demo_state["open_positions"]
        ]
    priority = ["entered_at", "asset", "tf", "type", "shares", "cost_usdc", "fees_usdc", "status", "pnl", "slug"]
    return rows_to_csv_response(rows, "polymarket_demo_pnl.csv", priority)


@app.get("/api/export/polymarket.csv")
async def export_polymarket_csv(wallet: str, kind: str = "positions"):
    wallet = wallet.strip()
    if not wallet.startswith("0x") or len(wallet) != 42:
        return JSONResponse({"error": "Invalid wallet address (expected 0x... 42 chars)"}, status_code=400)
    if kind not in ("positions", "trades", "activity"):
        return JSONResponse({"error": "kind must be positions, trades, or activity"}, status_code=400)

    url = f"https://data-api.polymarket.com/v2/{kind}"
    all_rows: List[dict] = []
    cursor: Optional[str] = None

    async with httpx.AsyncClient(timeout=15.0) as client:
        for _ in range(30):
            params = {"user": wallet, "limit": 500}
            if cursor:
                params["cursor"] = cursor
            r = await client.get(url, params=params)
            if r.status_code != 200:
                return JSONResponse(
                    {"error": f"Polymarket API error {r.status_code}", "detail": r.text[:300]}, status_code=502
                )
            payload = r.json()
            batch = payload.get("data") if isinstance(payload, dict) else payload
            if not batch:
                break
            all_rows.extend(batch)
            cursor = payload.get("pagination", {}).get("next_cursor") if isinstance(payload, dict) else None
            if not cursor:
                break

    priority = [
        "timestamp", "created_at", "title", "slug", "outcome", "side",
        "size", "avg_price", "price", "usdc_size", "initial_value",
        "current_value", "cash_pnl", "realized_pnl", "percent_pnl",
        "status", "redeemable", "condition_id", "transaction_hash",
    ]
    return rows_to_csv_response(all_rows, f"polymarket_{kind}_{wallet[:8]}.csv", priority)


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
