import asyncio
import csv
import io
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Dict, List, Optional

import httpx
import websockets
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
WS_MARKET_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

# Strictly 5m and 15m markets only
FAST_ASSETS = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype"]
SHORT_TFS = [("5m", 300), ("15m", 900)]

# Safety environment controls (set inside Render -> Environment Variables, never hardcode!)
POLY_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
POLY_WALLET_ADDRESS = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip()
ENV_LIVE_UNLOCKED = os.environ.get("POLYMARKET_LIVE", "false").strip().lower() == "true"
MAX_LIVE_STAKE_USDC = float(os.environ.get("MAX_LIVE_STAKE_USDC", "5.0"))


class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    live_trading_active: bool = False  # Requires BOTH POLYMARKET_LIVE=true AND this toggle ON
    demo_mode: str = "shadow_live"     # "shadow_live" (realistic dress rehearsal), "taker_only", or "maker_sim"
    stake_per_trade_usdc: float = 10.0
    min_net_profit_pct: float = 0.50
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
live_history: List[dict] = []
activity_logs: List[str] = []
ws_clients: List[WebSocket] = []
last_ws_msg_ts: float = 0.0
active_slugs: set = set()
shadow_cooldown_until: Dict[str, float] = {}
live_active_slugs: Dict[str, float] = {}
live_cooldown_until: Dict[str, float] = {}
state_lock = asyncio.Lock()
live_lock = asyncio.Lock()

live_client = None
live_wallet_status = "NOT CONNECTED (DEMO ONLY)"
shadow_http_client: Optional[httpx.AsyncClient] = None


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
    asks_dict: Dict[str, float],
    shares_needed: float,
    fee_rate: float,
    exponent: float,
    is_maker: bool,
    max_price: Optional[float] = None,
) -> Optional[dict]:
    if not asks_dict or shares_needed <= 0:
        return None
    sorted_asks = sorted(((float(p), sz) for p, sz in asks_dict.items() if sz > 0), key=lambda x: x[0])
    if not sorted_asks:
        return None
    rem = shares_needed
    raw_cost = 0.0
    fee_cost = 0.0
    for p, sz in sorted_asks:
        if max_price is not None and p > max_price + 1e-6:
            break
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


def simulate_clob_sell(
    bids_list: List[dict], shares_to_sell: float, fee_rate: float, exponent: float
) -> dict:
    """Simulates emergency panic selling into live CLOB bids (highest bid first)."""
    sorted_bids = sorted(
        ((float(x["price"]), float(x["size"])) for x in (bids_list or []) if float(x["size"]) > 0),
        key=lambda x: x[0],
        reverse=True,
    )
    rem = shares_to_sell
    gross_proceeds = 0.0
    fee_cost = 0.0
    for p, sz in sorted_bids:
        take = min(rem, sz)
        gross_proceeds += take * p
        fee_cost += calc_taker_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross_proceeds += rem * 0.01
    return {
        "gross_proceeds": gross_proceeds,
        "fee_cost": fee_cost,
        "net_proceeds": max(0.0, gross_proceeds - fee_cost),
        "avg_exit_price": gross_proceeds / max(shares_to_sell, 0.01),
    }


async def init_live_client():
    global live_client, live_wallet_status
    if not POLY_PRIVATE_KEY or not POLY_WALLET_ADDRESS:
        live_wallet_status = "NOT CONNECTED (DEMO ONLY)"
        return
    if AsyncSecureClient is None:
        live_wallet_status = "SDK MISSING (polymarket-client)"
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
            live_wallet_status = "CONNECTED BUT LOCKED (SET POLYMARKET_LIVE=true)"
            log_event("Live wallet connected, but safety lock POLYMARKET_LIVE is false.")
    except Exception as e:
        live_client = None
        live_wallet_status = f"WALLET ERROR: {str(e)[:40]}"
        log_event(f"Failed to connect live wallet: {e}")


def parse_gamma_market(m: dict, slug: str, asset_label: str, tf_label: str) -> Optional[dict]:
    if m.get("closed"):
        return None
    raw_tokens = m.get("positionIds") or m.get("clobTokenIds")
    if not raw_tokens:
        return None
    token_ids = json.loads(raw_tokens) if isinstance(raw_tokens, str) else raw_tokens
    outcomes = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else (m.get("outcomes") or ["Up", "Down"])
    if len(token_ids) != 2 or len(outcomes) < 2:
        return None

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
    min_order_sz = float(m.get("orderMinSize") or 5.0)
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
        "up_token": str(token_ids[up_idx]),
        "down_token": str(token_ids[dn_idx]),
        "fee_rate": rate,
        "fee_exp": exp,
        "min_order_size": min_order_sz,
        "secs_left": secs_left,
        "end_ts": time.time() + secs_left,
        "url": f"https://polymarket.com/event/{slug}",
    }


async def fetch_all_fast_markets(client: httpx.AsyncClient) -> Dict[str, dict]:
    """Strictly scans 5m and 15m markets only."""
    now = int(time.time())
    slug_jobs = []
    for asset in FAST_ASSETS:
        for tf, dur in SHORT_TFS:
            t_start = (now // dur) * dur
            slug_jobs.append((asset.upper(), tf, f"{asset}-updown-{tf}-{t_start}"))

    sem = asyncio.Semaphore(12)

    async def get_event(asset_lbl, tf_lbl, slug):
        async with sem:
            try:
                r = await client.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=6.0)
                arr = r.json()
                if not arr:
                    return None
                mkts = arr[0].get("markets") or []
                if not mkts:
                    return None
                return parse_gamma_market(mkts[0], slug, asset_lbl, tf_lbl)
            except Exception:
                return None

    found = await asyncio.gather(*[get_event(a, tf, s) for a, tf, s in slug_jobs])
    return {x["slug"]: x for x in found if x is not None}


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


async def update_live_maker_fills(valid_markets: List[dict]):
    mkt_map = {m["slug"]: m for m in valid_markets}
    async with state_lock:
        for pos in demo_state["open_positions"]:
            if pos["type"] != "MAKER BID (0% Fee)":
                continue
            m = mkt_map.get(pos["slug"])
            if not m:
                continue
            if not pos["up_filled"] and m["up_ask"] <= pos["up_price"]:
                pos["up_filled"] = True
                log_event(f"WS MAKER FILL: {pos['asset']} {pos['tf']} UP @ ${pos['up_price']}")
            if not pos["dn_filled"] and m["dn_ask"] <= pos["dn_price"]:
                pos["dn_filled"] = True
                log_event(f"WS MAKER FILL: {pos['asset']} {pos['tf']} DOWN @ ${pos['dn_price']}")


async def check_settlements(client: httpx.AsyncClient):
    now_ts = time.time()
    async with state_lock:
        positions_snapshot = list(demo_state["open_positions"])

    for pos in positions_snapshot:
        if now_ts < pos["settle_at"] + 10:
            continue
        try:
            r = await client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            mkt = arr[0]["markets"][0] if (arr and arr[0].get("markets")) else None
            if mkt and mkt.get("closed"):
                prices = (
                    json.loads(mkt["outcomePrices"])
                    if isinstance(mkt.get("outcomePrices"), str)
                    else (mkt.get("outcomePrices") or ["0.5", "0.5"])
                )
                up_win, dn_win = float(prices[0]), float(prices[1])
                if not (pos["up_filled"] and pos["dn_filled"]) and max(up_win, dn_win) < 0.99:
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
                    if pos in demo_state["open_positions"]:
                        demo_state["open_positions"].remove(pos)
                        demo_state["locked_usdc"] = max(0.0, demo_state["locked_usdc"] - pos["cost_usdc"])
                        demo_state["free_usdc"] += (payout + refund)
                        demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + pnl, 4)
                        if pnl > 0:
                            demo_state["wins"] += 1
                        elif pnl < 0:
                            demo_state["losses"] += 1
                        demo_state["equity_curve"].append({
                            "time": time.strftime("%H:%M:%S"),
                            "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2),
                        })
                        active_slugs.discard(pos["slug"])
                        trade_history.insert(0, {
                            "id": pos["id"], "entered_at": pos["entered_at"], "asset": pos["asset"], "tf": pos["tf"],
                            "type": pos["type"], "shares": pos["shares"], "up_price": pos["up_price"], "dn_price": pos["dn_price"],
                            "fees_usdc": pos["fees_usdc"], "cost_usdc": round(actual_cost, 4),
                            "status": status_lbl, "pnl": round(pnl, 4),
                        })
                        log_event(f"{status_lbl} | {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


async def enter_shadow_live_bundle(mkt: dict):
    """
    Real-money dress rehearsal WITHOUT spending real funds:
    1. Checks real Polymarket minimums ($1/leg & min_order_size).
    2. Simulates 25ms travel time, then re-checks LIVE REST book for the LOWER leg first.
    3. If lower leg vanished -> SAFE MISS ($0 spent).
    4. If lower leg filled -> waits 25ms, re-checks LIVE REST book for the HIGHER leg.
    5. If higher leg vanished -> SHADOW PANIC EXIT into live bids (records real slippage + fees!).
    """
    global shadow_http_client
    slug = mkt["slug"]
    now_ts = time.time()

    async with state_lock:
        if slug in active_slugs or len(demo_state["open_positions"]) >= config.max_concurrent_trades:
            return
        if now_ts < shadow_cooldown_until.get(slug, 0):
            return

        target_shares = round(config.stake_per_trade_usdc / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc = round(target_shares * mkt["up_ask"], 2)
        dn_usdc = round(target_shares * mkt["dn_ask"], 2)

        if target_shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            shadow_cooldown_until[slug] = now_ts + 5
            log_event(f"[SHADOW SKIP] {mkt['asset']} {mkt['tf']} below Polymarket min ($1/leg & {mkt.get('min_order_size', 5)} shares).")
            return
        if demo_state["free_usdc"] < config.stake_per_trade_usdc:
            return

        active_slugs.add(slug)

    up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
    dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
    lower_leg, higher_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)

    if shadow_http_client is None:
        shadow_http_client = httpx.AsyncClient(timeout=5.0)

    try:
        # STEP 1: Simulate 25ms travel time, then check live Polymarket book for LOWER leg
        await asyncio.sleep(0.025)
        r_low = await shadow_http_client.get(f"{CLOB_URL}/book", params={"token_id": lower_leg["token"]})
        low_asks = {str(x["price"]): float(x["size"]) for x in (r_low.json().get("asks") or [])}
        low_fill = simulate_clob_buy(
            low_asks, target_shares, mkt["fee_rate"], mkt["fee_exp"], is_maker=False, max_price=lower_leg["price"]
        )

        if not low_fill:
            async with state_lock:
                active_slugs.discard(slug)
                shadow_cooldown_until[slug] = time.time() + 6
                trade_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"),
                    "asset": mkt["asset"], "tf": mkt["tf"], "type": f"SHADOW ({lower_leg['label']} 1st)",
                    "shares": target_shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": 0.0, "cost_usdc": 0.0, "status": "SHADOW SAFE MISS (0% PnL)", "pnl": 0.0,
                })
            log_event(f"[SHADOW MISS] {mkt['asset']} {mkt['tf']} lower leg ({lower_leg['label']}) vanished in 25ms ($0 spent).")
            return

        # STEP 2: Lower leg filled -> simulate 25ms travel time, then check live book for HIGHER leg
        await asyncio.sleep(0.025)
        r_high = await shadow_http_client.get(f"{CLOB_URL}/book", params={"token_id": higher_leg["token"]})
        high_asks = {str(x["price"]): float(x["size"]) for x in (r_high.json().get("asks") or [])}
        high_fill = simulate_clob_buy(
            high_asks, target_shares, mkt["fee_rate"], mkt["fee_exp"], is_maker=False, max_price=higher_leg["price"]
        )

        if high_fill:
            total_cost = round(low_fill["total_cost"] + high_fill["total_cost"], 4)
            total_fees = round(low_fill["fee_cost"] + high_fill["fee_cost"], 4)
            async with state_lock:
                if demo_state["free_usdc"] < total_cost:
                    active_slugs.discard(slug)
                    return
                demo_state["free_usdc"] -= total_cost
                demo_state["locked_usdc"] += total_cost
                demo_state["total_fees_paid"] = round(demo_state["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW LIVE ({lower_leg['label']} 1st)",
                    "shares": target_shares,
                    "up_price": round(low_fill["avg_price"] if lower_leg["label"] == "UP" else high_fill["avg_price"], 4),
                    "dn_price": round(high_fill["avg_price"] if higher_leg["label"] == "DOWN" else low_fill["avg_price"], 4),
                    "up_cost": round(low_fill["total_cost"] if lower_leg["label"] == "UP" else high_fill["total_cost"], 4),
                    "dn_cost": round(high_fill["total_cost"] if higher_leg["label"] == "DOWN" else low_fill["total_cost"], 4),
                    "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "up_filled": True, "dn_filled": True,
                    "expected_pnl": round(target_shares - total_cost, 4),
                    "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                demo_state["open_positions"].append(pos)
            log_event(f"[SHADOW FILLED BOTH] {mkt['asset']} {mkt['tf']} | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        else:
            # STEP 3: Higher leg vanished -> SHADOW PANIC EXIT into live bids!
            await asyncio.sleep(0.025)
            r_exit = await shadow_http_client.get(f"{CLOB_URL}/book", params={"token_id": lower_leg["token"]})
            sell_sim = simulate_clob_sell(r_exit.json().get("bids") or [], target_shares, mkt["fee_rate"], mkt["fee_exp"])
            buy_cost = low_fill["total_cost"]
            panic_pnl = sell_sim["net_proceeds"] - buy_cost
            total_fees = low_fill["fee_cost"] + sell_sim["fee_cost"]

            async with state_lock:
                active_slugs.discard(slug)
                shadow_cooldown_until[slug] = time.time() + 10
                demo_state["free_usdc"] = max(0.0, demo_state["free_usdc"] + panic_pnl)
                demo_state["realized_pnl"] = round(demo_state["realized_pnl"] + panic_pnl, 4)
                demo_state["total_fees_paid"] = round(demo_state["total_fees_paid"] + total_fees, 4)
                if panic_pnl >= 0:
                    demo_state["wins"] += 1
                else:
                    demo_state["losses"] += 1
                demo_state["equity_curve"].append({
                    "time": time.strftime("%H:%M:%S"),
                    "equity": round(demo_state["starting_balance"] + demo_state["realized_pnl"], 2),
                })
                trade_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"),
                    "asset": mkt["asset"], "tf": mkt["tf"], "type": f"SHADOW ({lower_leg['label']} 1st)",
                    "shares": target_shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": round(total_fees, 4), "cost_usdc": round(buy_cost, 4),
                    "status": "SHADOW PANIC EXIT", "pnl": round(panic_pnl, 4),
                })
            log_event(
                f"[SHADOW PANIC EXIT] Higher leg gone on {mkt['asset']} {mkt['tf']}! "
                f"Sold {lower_leg['label']} @ ${sell_sim['avg_exit_price']:.3f} | PnL: {'+' if panic_pnl >= 0 else ''}${panic_pnl:.4f}"
            )
    except Exception as e:
        async with state_lock:
            active_slugs.discard(slug)
            shadow_cooldown_until[slug] = time.time() + 5
        log_event(f"[SHADOW ERROR] {mkt['asset']} {mkt['tf']}: {e}")


async def enter_demo_bundle(mkt: dict):
    if config.demo_mode == "shadow_live":
        await enter_shadow_live_bundle(mkt)
        return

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
            cheap_first = "UP lower 1st" if up_p <= dn_p else "DN lower 1st"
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
    log_event(f"DEMO ENTRY {pos['asset']} {pos['tf']} ({label}) | Cost: ${cost:.2f} -> Est +${pos['expected_pnl']:.2f}")


def _resp_filled(resp) -> bool:
    if isinstance(resp, Exception) or resp is None:
        return False
    ok = bool(getattr(resp, "ok", False))
    status = str(getattr(resp, "status", "")).lower()
    return ok and status in ("matched", "filled")


async def emergency_panic_exit(asset_id: str, side_label: str, shares: float, mkt: dict) -> str:
    """Removes money from the lower-amount leg ASAP if the higher-amount leg could not be placed."""
    log_event(f"[PANIC EXIT] Higher leg failed on {mkt['asset']} {mkt['tf']}! Pulling money out of {side_label} ({shares} sh) ASAP...")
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
                log_event(f"[PANIC EXIT OK] Removed money from {side_label} on attempt {attempt} (Order: {getattr(sell_resp, 'order_id', 'n/a')})")
                return "PANIC_EXITED_LOWER"
            log_event(f"[PANIC EXIT RETRY {attempt}] Rejected: {getattr(sell_resp, 'message', sell_resp)}")
        except Exception as e:
            log_event(f"[PANIC EXIT ERROR {attempt}] {e}")
        await asyncio.sleep(0.1)
    log_event(f"[CRITICAL] PANIC EXIT FAILED on {mkt['asset']} {mkt['tf']} ({side_label}) — check Polymarket UI immediately!")
    return "PANIC_EXIT_FAILED"


async def enter_live_bundle(mkt: dict):
    """Real-money execution: LOWER leg first (FOK), then HIGHER leg (FOK), with Panic Exit if higher fails."""
    if not (ENV_LIVE_UNLOCKED and config.live_trading_active and live_client is not None):
        return

    now_ts = time.time()
    slug = mkt["slug"]

    async with live_lock:
        for s in list(live_active_slugs.keys()):
            if now_ts > live_active_slugs[s] + 20:
                live_active_slugs.pop(s, None)

        if slug in live_active_slugs or len(live_active_slugs) >= config.max_concurrent_trades:
            return
        if now_ts < live_cooldown_until.get(slug, 0):
            return

        budget = min(config.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        raw_sum = max(mkt["up_ask"] + mkt["dn_ask"], 0.01)
        target_shares = round(budget / raw_sum, 2)
        up_usdc = round(target_shares * mkt["up_ask"], 2)
        dn_usdc = round(target_shares * mkt["dn_ask"], 2)

        if target_shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            log_event(f"[LIVE SKIP] {mkt['asset']} {mkt['tf']} under min order rules (${up_usdc}/${dn_usdc}, {target_shares} sh).")
            live_cooldown_until[slug] = now_ts + 5
            return

        up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
        dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
        lower_leg, higher_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)
        live_active_slugs[slug] = mkt["end_ts"]

    log_event(
        f"[LIVE STEP 1 - LOWER FIRST] {mkt['asset']} {mkt['tf']} | "
        f"Buying {lower_leg['label']} (${lower_leg['usdc']:.2f}) first, then {higher_leg['label']} (${higher_leg['usdc']:.2f})"
    )

    try:
        low_resp = await live_client.place_market_order(
            asset_id=lower_leg["token"], side="BUY", amount=f"{lower_leg['usdc']:.2f}",
            max_price=f"{lower_leg['price']:.2f}", order_type="FOK",
        )
    except Exception as e:
        low_resp = e

    if not _resp_filled(low_resp):
        live_active_slugs.pop(slug, None)
        live_cooldown_until[slug] = time.time() + 5
        log_event(f"[LIVE SAFE MISS] Lower leg ({lower_leg['label']}) missed — higher leg not sent ($0 spent).")
        live_history.insert(0, {
            "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
            "slug": slug, "lower_usdc": lower_leg["usdc"], "higher_usdc": higher_leg["usdc"],
            "status": "SAFE_MISS_LOWER",
        })
        return

    try:
        high_resp = await live_client.place_market_order(
            asset_id=higher_leg["token"], side="BUY", amount=f"{higher_leg['usdc']:.2f}",
            max_price=f"{higher_leg['price']:.2f}", order_type="FOK",
        )
    except Exception as e:
        high_resp = e

    if _resp_filled(high_resp):
        status = "LIVE_BOTH_FILLED"
        log_event(f"[LIVE SUCCESS] Both Lower & Higher filled on {mkt['asset']} {mkt['tf']}!")
    else:
        filled_shares = float(
            getattr(low_resp, "size_matched", None)
            or getattr(low_resp, "taking_amount", None)
            or target_shares
        )
        status = await emergency_panic_exit(lower_leg["token"], lower_leg["label"], filled_shares, mkt)
        live_active_slugs.pop(slug, None)
        live_cooldown_until[slug] = time.time() + 10

    live_history.insert(0, {
        "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
        "slug": slug, "lower_usdc": lower_leg["usdc"], "higher_usdc": higher_leg["usdc"],
        "status": status,
    })


async def process_realtime_edge():
    global latest_markets
    valid = evaluate_all_markets()
    latest_markets = valid
    await update_live_maker_fills(valid)
    for m in valid:
        if m["secs_left"] < 25:
            continue
        edge = m["maker_net_pct"] if config.demo_mode == "maker_sim" else m["taker_net_pct"]
        if config.freestyle_demo_active and edge >= config.min_net_profit_pct:
            asyncio.create_task(enter_demo_bundle(m))
        if (
            ENV_LIVE_UNLOCKED
            and config.live_trading_active
            and m["taker_net_pct"] >= config.min_net_profit_pct
        ):
            asyncio.create_task(enter_live_bundle(m))


async def ws_stream_worker():
    global active_markets_meta, last_ws_msg_ts
    log_event("Starting 5m & 15m WebSocket Engine (Shadow Live Dress Rehearsal Ready)...")
    async with httpx.AsyncClient() as client:
        while True:
            try:
                current_window = int(time.time()) // 300
                active_markets_meta = await fetch_all_fast_markets(client)
                token_ids = []
                for m in active_markets_meta.values():
                    token_ids.extend([m["up_token"], m["down_token"]])

                if not token_ids:
                    log_event("Waiting for active 5m & 15m markets...")
                    await asyncio.sleep(3)
                    continue

                await seed_initial_books(client, token_ids)
                await process_realtime_edge()

                async with websockets.connect(WS_MARKET_URL, ping_interval=None, open_timeout=10) as ws:
                    await ws.send(json.dumps({"assets_ids": token_ids, "type": "market"}))
                    last_ws_msg_ts = time.time()
                    log_event(f"WS Connected! Streaming {len(active_markets_meta)} 5m/15m markets.")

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
        "live_status": live_wallet_status,
        "env_live_unlocked": ENV_LIVE_UNLOCKED,
        "max_live_stake": MAX_LIVE_STAKE_USDC,
        "demo": demo_state,
        "latency_ms": age,
        "markets": mkts[:20],
        "history": trade_history[:50],
        "live_history": live_history[:20],
        "logs": activity_logs[:35],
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
                        if ws in ws_clients:
                            ws_clients.remove(ws)
            except Exception as e:
                log_event(f"UI broadcast error: {e}")
            await asyncio.sleep(config.scan_interval_sec)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global shadow_http_client
    shadow_http_client = httpx.AsyncClient(timeout=5.0)
    await init_live_client()
    t1 = asyncio.create_task(ws_stream_worker())
    t2 = asyncio.create_task(ui_and_settlement_loop())
    yield
    t1.cancel()
    t2.cancel()
    if shadow_http_client:
        await shadow_http_client.aclose()


app = FastAPI(title="Polymarket 5m & 15m Shadow Live Bot", lifespan=lifespan)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "alive"}


@app.get("/")
async def dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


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


@app.get("/api/export/csv")
@app.get("/api/export/demo.csv")
async def export_demo_csv():
    async with state_lock:
        rows = list(trade_history) + [
            {**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in demo_state["open_positions"]
        ]
    priority = [
        "id", "entered_at", "asset", "tf", "type", "shares",
        "up_price", "dn_price", "fees_usdc", "cost_usdc", "status", "pnl", "slug"
    ]
    return rows_to_csv_response(rows, "polymarket_5m_15m_shadow_results.csv", priority)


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
            "starting_balance": starting_balance, "free_usdc": starting_balance, "locked_usdc": 0.0,
            "realized_pnl": 0.0, "total_fees_paid": 0.0, "wins": 0, "losses": 0,
            "open_positions": [], "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": starting_balance}],
        })
        active_slugs.clear()
        shadow_cooldown_until.clear()
        trade_history.clear()
    log_event(f"Demo Wallet reset to ${starting_balance:.2f} USDC.")
    return {"status": "ok"}


@app.post("/api/test/{slug}")
async def manual_test(slug: str):
    m = next((x for x in latest_markets if x["slug"] == slug), None)
    if not m:
        return {"status": "error"}
    asyncio.create_task(enter_demo_bundle(m))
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
