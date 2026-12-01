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

FAST_ASSETS = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype"]
SHORT_TFS = [("5m", 300), ("15m", 900)]

POLY_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
POLY_WALLET_ADDRESS = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip()
ENV_LIVE_UNLOCKED = os.environ.get("POLYMARKET_LIVE", "false").strip().lower() == "true"
MAX_LIVE_STAKE_USDC = float(os.environ.get("MAX_LIVE_STAKE_USDC", "5.0"))


class TakerConfig(BaseModel):
    freestyle_demo_active: bool = True
    live_trading_active: bool = False
    demo_mode: str = "shadow_live"     # "shadow_live" or "taker_only"
    stake_per_trade_usdc: float = 10.0
    min_net_profit_pct: float = 0.50
    max_concurrent_trades: int = 8
    scan_interval_sec: float = 0.5


class MakerConfig(BaseModel):
    shadow_maker_active: bool = True
    live_maker_active: bool = False
    stake_per_trade_usdc: float = 10.0
    min_maker_edge_pct: float = 1.00
    max_one_leg_wait_sec: int = 45
    bailout_if_one_legged: bool = True
    max_concurrent_trades: int = 6
    scan_interval_sec: float = 0.5


taker_cfg = TakerConfig()
maker_cfg = MakerConfig()


def new_wallet(bal: float = 100.0) -> dict:
    return {
        "starting_balance": bal, "free_usdc": bal, "locked_usdc": 0.0,
        "realized_pnl": 0.0, "total_fees_paid": 0.0, "wins": 0, "losses": 0,
        "open_positions": [],
        "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": bal}],
    }


taker_demo = new_wallet(100.0)
maker_demo = new_wallet(100.0)

active_markets_meta: Dict[str, dict] = {}
local_books: Dict[str, dict] = {}
latest_markets: List[dict] = []

taker_history: List[dict] = []
maker_history: List[dict] = []
taker_logs: List[str] = []
maker_logs: List[str] = []
taker_ws_clients: List[WebSocket] = []
maker_ws_clients: List[WebSocket] = []

last_ws_msg_ts: float = 0.0
taker_active_slugs: set = set()
maker_active_slugs: set = set()
taker_cooldown: Dict[str, float] = {}
maker_cooldown: Dict[str, float] = {}
live_active_slugs: Dict[str, float] = {}
live_cooldown: Dict[str, float] = {}
live_maker_orders: List[dict] = []
live_maker_cooldown: Dict[str, float] = {}

taker_lock = asyncio.Lock()
maker_lock = asyncio.Lock()
live_lock = asyncio.Lock()

live_client = None
live_wallet_status = "NOT CONNECTED (SHADOW ONLY)"
http_client: Optional[httpx.AsyncClient] = None


def log_taker(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    taker_logs.insert(0, entry)
    if len(taker_logs) > 120:
        taker_logs.pop()
    print(f"[TAKER] {entry}")


def log_maker(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    maker_logs.insert(0, entry)
    if len(maker_logs) > 120:
        maker_logs.pop()
    print(f"[MAKER] {entry}")


def log_both(msg: str):
    log_taker(msg)
    log_maker(msg)


def calc_taker_fee(shares: float, price: float, rate: float, exponent: float) -> float:
    if rate <= 0 or price <= 0 or price >= 1:
        return 0.0
    return shares * rate * ((price * (1.0 - price)) ** exponent)


def simulate_clob_buy(
    asks_dict: Dict[str, float], shares_needed: float, fee_rate: float, exponent: float,
    is_maker: bool, max_price: Optional[float] = None
) -> Optional[dict]:
    if not asks_dict or shares_needed <= 0:
        return None
    sorted_asks = sorted(((float(p), sz) for p, sz in asks_dict.items() if sz > 0), key=lambda x: x[0])
    rem, raw_cost, fee_cost = shares_needed, 0.0, 0.0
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
    if rem > 1e-4 or not sorted_asks:
        return None
    return {"avg_price": raw_cost / shares_needed, "raw_cost": raw_cost, "fee_cost": fee_cost, "total_cost": raw_cost + fee_cost}


def simulate_clob_sell(bids_list: List[dict], shares_to_sell: float, fee_rate: float, exponent: float) -> dict:
    sorted_bids = sorted(
        ((float(x["price"]), float(x["size"])) for x in (bids_list or []) if float(x["size"]) > 0),
        key=lambda x: x[0], reverse=True,
    )
    rem, gross, fee = shares_to_sell, 0.0, 0.0
    for p, sz in sorted_bids:
        take = min(rem, sz)
        gross += take * p
        fee += calc_taker_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross += rem * 0.01
    return {"gross": gross, "fee": fee, "net": max(0.0, gross - fee), "avg_price": gross / max(shares_to_sell, 0.01)}


async def init_live_client():
    global live_client, live_wallet_status
    if not POLY_PRIVATE_KEY or not POLY_WALLET_ADDRESS:
        live_wallet_status = "NOT CONNECTED (SHADOW ONLY)"
        return
    if AsyncSecureClient is None:
        live_wallet_status = "SDK MISSING (polymarket-client)"
        return
    try:
        live_client = await AsyncSecureClient.create(private_key=POLY_PRIVATE_KEY, wallet=POLY_WALLET_ADDRESS)
        if ENV_LIVE_UNLOCKED:
            live_wallet_status = f"READY ({POLY_WALLET_ADDRESS[:6]}...{POLY_WALLET_ADDRESS[-4:]})"
        else:
            live_wallet_status = "CONNECTED BUT LOCKED (SET POLYMARKET_LIVE=true)"
    except Exception as e:
        live_client = None
        live_wallet_status = f"WALLET ERROR: {str(e)[:35]}"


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
    min_sz = float(m.get("orderMinSize") or 5.0)
    tick = float(m.get("orderPriceMinTickSize") or 0.01)
    end_dt = m.get("endDate")
    if not end_dt:
        return None
    secs_left = max(0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time()))
    if secs_left <= 20:
        return None
    return {
        "slug": slug, "asset": asset_label, "tf": tf_label,
        "up_token": str(token_ids[up_idx]), "down_token": str(token_ids[dn_idx]),
        "fee_rate": rate, "fee_exp": exp, "min_order_size": min_sz, "tick": tick,
        "secs_left": secs_left, "end_ts": time.time() + secs_left,
        "url": f"https://polymarket.com/event/{slug}",
    }


async def fetch_all_fast_markets(client: httpx.AsyncClient) -> Dict[str, dict]:
    now = int(time.time())
    jobs = [(a.upper(), tf, f"{a}-updown-{tf}-{(now // d) * d}") for a in FAST_ASSETS for tf, d in SHORT_TFS]
    sem = asyncio.Semaphore(12)

    async def get_ev(a, tf, slug):
        async with sem:
            try:
                r = await client.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=6.0)
                arr = r.json()
                mkts = arr[0].get("markets") if arr else None
                return parse_gamma_market(mkts[0], slug, a, tf) if mkts else None
            except Exception:
                return None

    found = await asyncio.gather(*[get_ev(a, tf, s) for a, tf, s in jobs])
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


async def handle_maker_trade_fill(tid: str, price: float, size: float, side: str):
    if side.upper() != "SELL" or size <= 0:
        return
    async with maker_lock:
        for pos in maker_demo["open_positions"]:
            if not pos["up_filled"] and pos["up_token"] == tid and price <= pos["up_price"] + 1e-6:
                pos["up_queue"] -= size
                if pos["up_queue"] <= 0:
                    pos["up_filled"] = True
                    pos["first_fill_ts"] = pos["first_fill_ts"] or time.time()
                    log_maker(f"[SHADOW MAKER FILL] {pos['asset']} {pos['tf']} UP filled via trade @ ${pos['up_price']}")
            if not pos["dn_filled"] and pos["down_token"] == tid and price <= pos["dn_price"] + 1e-6:
                pos["dn_queue"] -= size
                if pos["dn_queue"] <= 0:
                    pos["dn_filled"] = True
                    pos["first_fill_ts"] = pos["first_fill_ts"] or time.time()
                    log_maker(f"[SHADOW MAKER FILL] {pos['asset']} {pos['tf']} DOWN filled via trade @ ${pos['dn_price']}")


async def apply_ws_event(msg: dict):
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
    elif ev == "last_trade_price":
        tid = msg.get("asset_id")
        if tid and msg.get("price") and msg.get("size"):
            await handle_maker_trade_fill(tid, float(msg["price"]), float(msg["size"]), str(msg.get("side") or ""))


def evaluate_all_markets() -> List[dict]:
    now_ts = time.time()
    out = []
    for slug, m in list(active_markets_meta.items()):
        try:
            b_up, b_dn = local_books.get(m["up_token"]), local_books.get(m["down_token"])
            if not b_up or not b_dn:
                continue
            up_asks = [float(p) for p, sz in b_up["asks"].items() if sz > 0]
            dn_asks = [float(p) for p, sz in b_dn["asks"].items() if sz > 0]
            up_bids = [float(p) for p, sz in b_up["bids"].items() if sz > 0]
            dn_bids = [float(p) for p, sz in b_dn["bids"].items() if sz > 0]
            if not (up_asks and dn_asks and up_bids and dn_bids):
                continue

            up_ask, dn_ask = min(up_asks), min(dn_asks)
            up_bid, dn_bid = max(up_bids), max(dn_bids)
            raw_ask_sum = up_ask + dn_ask

            # Taker math
            taker_shares = taker_cfg.stake_per_trade_usdc / max(raw_ask_sum, 0.01)
            t_up = simulate_clob_buy(b_up["asks"], taker_shares, m["fee_rate"], m["fee_exp"], is_maker=False)
            t_dn = simulate_clob_buy(b_dn["asks"], taker_shares, m["fee_rate"], m["fee_exp"], is_maker=False)
            taker_net_pct, taker_net_usdc, taker_fees, taker_cost = -99.0, 0.0, 0.0, 0.0
            if t_up and t_dn:
                taker_cost = t_up["total_cost"] + t_dn["total_cost"]
                taker_fees = t_up["fee_cost"] + t_dn["fee_cost"]
                taker_net_usdc = taker_shares - taker_cost
                taker_net_pct = (taker_net_usdc / taker_cost) * 100

            # Maker 0%-fee post-only math
            tick = m["tick"]
            safe_up_bid = round(min(up_bid, up_ask - tick), 4)
            safe_dn_bid = round(min(dn_bid, dn_ask - tick), 4)
            bid_sum = max(safe_up_bid + safe_dn_bid, 0.02)
            maker_shares = maker_cfg.stake_per_trade_usdc / bid_sum
            maker_cost = maker_shares * bid_sum
            maker_net_usdc = maker_shares - maker_cost
            maker_net_pct = (maker_net_usdc / max(maker_cost, 0.01)) * 100 if (safe_up_bid > 0.01 and safe_dn_bid > 0.01) else -99.0

            out.append({
                **m,
                "secs_left": max(0, int(m["end_ts"] - now_ts)),
                "up_ask": round(up_ask, 4), "dn_ask": round(dn_ask, 4),
                "up_bid": safe_up_bid, "dn_bid": safe_dn_bid,
                "raw_ask_sum": round(raw_ask_sum, 4), "bid_sum": round(bid_sum, 4),
                "shares": round(taker_shares, 2), "maker_shares": round(maker_shares, 2),
                "taker_fees_usdc": round(taker_fees, 4), "taker_cost_usdc": round(taker_cost, 4),
                "taker_net_usdc": round(taker_net_usdc, 4), "taker_net_pct": round(taker_net_pct, 2),
                "maker_net_usdc": round(maker_net_usdc, 4), "maker_net_pct": round(maker_net_pct, 2),
            })
        except Exception:
            continue
    out.sort(key=lambda x: x["taker_net_pct"], reverse=True)
    return out


# ======================== TAKER SHADOW + LIVE ========================

async def enter_taker_shadow(mkt: dict):
    slug, now_ts = mkt["slug"], time.time()
    if taker_cfg.demo_mode != "shadow_live":
        async with taker_lock:
            if slug in taker_active_slugs or len(taker_demo["open_positions"]) >= taker_cfg.max_concurrent_trades:
                return
            cost, fees = mkt["taker_cost_usdc"], mkt["taker_fees_usdc"]
            if cost <= 0 or taker_demo["free_usdc"] < cost:
                return
            taker_demo["free_usdc"] -= cost
            taker_demo["locked_usdc"] += cost
            taker_demo["total_fees_paid"] = round(taker_demo["total_fees_paid"] + fees, 4)
            taker_active_slugs.add(slug)
            pos = {
                "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                "type": "TAKER INSTANT", "shares": mkt["shares"], "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                "cost_usdc": round(cost, 4), "fees_usdc": round(fees, 4),
                "expected_pnl": round(mkt["shares"] - cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
            }
            taker_demo["open_positions"].append(pos)
        log_taker(f"DEMO ENTRY {mkt['asset']} {mkt['tf']} | Cost: ${cost:.2f}")
        return

    async with taker_lock:
        if slug in taker_active_slugs or len(taker_demo["open_positions"]) >= taker_cfg.max_concurrent_trades:
            return
        if now_ts < taker_cooldown.get(slug, 0):
            return
        shares = round(taker_cfg.stake_per_trade_usdc / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            taker_cooldown[slug] = now_ts + 5
            return
        if taker_demo["free_usdc"] < taker_cfg.stake_per_trade_usdc:
            return
        taker_active_slugs.add(slug)

    up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
    dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
    low_leg, high_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)

    try:
        await asyncio.sleep(0.025)
        r_low = await http_client.get(f"{CLOB_URL}/book", params={"token_id": low_leg["token"]})
        low_asks = {str(x["price"]): float(x["size"]) for x in (r_low.json().get("asks") or [])}
        low_fill = simulate_clob_buy(low_asks, shares, mkt["fee_rate"], mkt["fee_exp"], False, low_leg["price"])
        if not low_fill:
            async with taker_lock:
                taker_active_slugs.discard(slug)
                taker_cooldown[slug] = time.time() + 6
                taker_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW ({low_leg['label']} 1st)", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": 0.0, "cost_usdc": 0.0, "status": "SHADOW SAFE MISS (0% PnL)", "pnl": 0.0, "slug": slug,
                })
            log_taker(f"[SHADOW MISS] {mkt['asset']} {mkt['tf']} lower ({low_leg['label']}) vanished ($0 spent).")
            return

        await asyncio.sleep(0.025)
        r_high = await http_client.get(f"{CLOB_URL}/book", params={"token_id": high_leg["token"]})
        high_asks = {str(x["price"]): float(x["size"]) for x in (r_high.json().get("asks") or [])}
        high_fill = simulate_clob_buy(high_asks, shares, mkt["fee_rate"], mkt["fee_exp"], False, high_leg["price"])

        if high_fill:
            total_cost = round(low_fill["total_cost"] + high_fill["total_cost"], 4)
            total_fees = round(low_fill["fee_cost"] + high_fill["fee_cost"], 4)
            async with taker_lock:
                if taker_demo["free_usdc"] < total_cost:
                    taker_active_slugs.discard(slug)
                    return
                taker_demo["free_usdc"] -= total_cost
                taker_demo["locked_usdc"] += total_cost
                taker_demo["total_fees_paid"] = round(taker_demo["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW LIVE ({low_leg['label']} 1st)", "shares": shares,
                    "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "expected_pnl": round(shares - total_cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                taker_demo["open_positions"].append(pos)
            log_taker(f"[SHADOW FILLED BOTH] {mkt['asset']} {mkt['tf']} | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        else:
            await asyncio.sleep(0.025)
            r_exit = await http_client.get(f"{CLOB_URL}/book", params={"token_id": low_leg["token"]})
            sell = simulate_clob_sell(r_exit.json().get("bids") or [], shares, mkt["fee_rate"], mkt["fee_exp"])
            buy_cost = low_fill["total_cost"]
            pnl = sell["net"] - buy_cost
            fees = low_fill["fee_cost"] + sell["fee"]
            async with taker_lock:
                taker_active_slugs.discard(slug)
                taker_cooldown[slug] = time.time() + 10
                taker_demo["free_usdc"] = max(0.0, taker_demo["free_usdc"] + pnl)
                taker_demo["realized_pnl"] = round(taker_demo["realized_pnl"] + pnl, 4)
                taker_demo["total_fees_paid"] = round(taker_demo["total_fees_paid"] + fees, 4)
                if pnl >= 0:
                    taker_demo["wins"] += 1
                else:
                    taker_demo["losses"] += 1
                taker_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(taker_demo["starting_balance"] + taker_demo["realized_pnl"], 2)})
                taker_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": f"SHADOW ({low_leg['label']} 1st)", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": round(fees, 4), "cost_usdc": round(buy_cost, 4), "status": "SHADOW PANIC EXIT", "pnl": round(pnl, 4), "slug": slug,
                })
            log_taker(f"[SHADOW PANIC EXIT] Sold {low_leg['label']} @ ${sell['avg_price']:.3f} | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
    except Exception as e:
        async with taker_lock:
            taker_active_slugs.discard(slug)
            taker_cooldown[slug] = time.time() + 5
        log_taker(f"[SHADOW ERR] {e}")


async def check_taker_settlements():
    now_ts = time.time()
    async with taker_lock:
        snap = list(taker_demo["open_positions"])
    for pos in snap:
        if now_ts < pos["settle_at"] + 10:
            continue
        try:
            r = await http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            if arr and arr[0].get("markets") and arr[0]["markets"][0].get("closed"):
                payout = pos["shares"]
                pnl = payout - pos["cost_usdc"]
                async with taker_lock:
                    if pos in taker_demo["open_positions"]:
                        taker_demo["open_positions"].remove(pos)
                        taker_demo["locked_usdc"] = max(0.0, taker_demo["locked_usdc"] - pos["cost_usdc"])
                        taker_demo["free_usdc"] += payout
                        taker_demo["realized_pnl"] = round(taker_demo["realized_pnl"] + pnl, 4)
                        if pnl >= 0:
                            taker_demo["wins"] += 1
                        else:
                            taker_demo["losses"] += 1
                        taker_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(taker_demo["starting_balance"] + taker_demo["realized_pnl"], 2)})
                        taker_active_slugs.discard(pos["slug"])
                        taker_history.insert(0, {**pos, "status": "SETTLED ($1.00/pair)", "pnl": round(pnl, 4)})
                        log_taker(f"SETTLED {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


def _resp_filled(resp) -> bool:
    if isinstance(resp, Exception) or resp is None:
        return False
    return bool(getattr(resp, "ok", False) and str(getattr(resp, "status", "")).lower() in ("matched", "filled"))


async def enter_live_taker(mkt: dict):
    if not (ENV_LIVE_UNLOCKED and taker_cfg.live_trading_active and live_client is not None):
        return
    now_ts, slug = time.time(), mkt["slug"]
    async with live_lock:
        for s in [k for k, v in live_active_slugs.items() if now_ts > v + 20]:
            live_active_slugs.pop(s, None)
        if slug in live_active_slugs or len(live_active_slugs) >= taker_cfg.max_concurrent_trades or now_ts < live_cooldown.get(slug, 0):
            return
        budget = min(taker_cfg.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        shares = round(budget / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            live_cooldown[slug] = now_ts + 5
            return
        up_leg = {"label": "UP", "token": mkt["up_token"], "usdc": up_usdc, "price": mkt["up_ask"]}
        dn_leg = {"label": "DOWN", "token": mkt["down_token"], "usdc": dn_usdc, "price": mkt["dn_ask"]}
        low_leg, high_leg = (up_leg, dn_leg) if up_usdc <= dn_usdc else (dn_leg, up_leg)
        live_active_slugs[slug] = mkt["end_ts"]

    try:
        r1 = await live_client.place_market_order(asset_id=low_leg["token"], side="BUY", amount=f"{low_leg['usdc']:.2f}", max_price=f"{low_leg['price']:.2f}", order_type="FOK")
    except Exception as e:
        r1 = e
    if not _resp_filled(r1):
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 5
        log_taker(f"[LIVE SAFE MISS] Lower ({low_leg['label']}) missed ($0 spent).")
        return
    try:
        r2 = await live_client.place_market_order(asset_id=high_leg["token"], side="BUY", amount=f"{high_leg['usdc']:.2f}", max_price=f"{high_leg['price']:.2f}", order_type="FOK")
    except Exception as e:
        r2 = e
    if _resp_filled(r2):
        log_taker(f"[LIVE SUCCESS] Both legs filled on {mkt['asset']} {mkt['tf']}!")
    else:
        sh = float(getattr(r1, "size_matched", None) or getattr(r1, "taking_amount", None) or shares)
        for attempt in range(1, 4):
            try:
                sr = await live_client.place_market_order(asset_id=low_leg["token"], side="SELL", shares=f"{sh:.2f}", min_price="0.01", order_type="FAK")
                if getattr(sr, "ok", False):
                    log_taker(f"[LIVE PANIC EXIT OK] Sold {low_leg['label']} on attempt {attempt}!")
                    break
            except Exception:
                pass
            await asyncio.sleep(0.1)
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 10


# ======================== MAKER SHADOW + LIVE ========================

async def enter_maker_shadow(mkt: dict):
    slug, now_ts = mkt["slug"], time.time()
    async with maker_lock:
        if slug in maker_active_slugs or len(maker_demo["open_positions"]) >= maker_cfg.max_concurrent_trades:
            return
        if now_ts < maker_cooldown.get(slug, 0):
            return
        shares = round(maker_cfg.stake_per_trade_usdc / max(mkt["bid_sum"], 0.01), 2)
        up_c, dn_c = round(shares * mkt["up_bid"], 4), round(shares * mkt["dn_bid"], 4)
        total_cost = round(up_c + dn_c, 4)
        if shares < mkt.get("min_order_size", 5.0) or up_c < 1.0 or dn_c < 1.0 or maker_demo["free_usdc"] < total_cost:
            maker_cooldown[slug] = now_ts + 5
            return
        maker_active_slugs.add(slug)

    await asyncio.sleep(0.025)
    try:
        r_up, r_dn = await asyncio.gather(
            http_client.get(f"{CLOB_URL}/book", params={"token_id": mkt["up_token"]}),
            http_client.get(f"{CLOB_URL}/book", params={"token_id": mkt["down_token"]}),
        )
        b_up, b_dn = r_up.json(), r_dn.json()
        up_asks = [float(x["price"]) for x in (b_up.get("asks") or []) if float(x["size"]) > 0]
        dn_asks = [float(x["price"]) for x in (b_dn.get("asks") or []) if float(x["size"]) > 0]
        if not up_asks or not dn_asks or mkt["up_bid"] >= min(up_asks) or mkt["dn_bid"] >= min(dn_asks):
            async with maker_lock:
                maker_active_slugs.discard(slug)
                maker_cooldown[slug] = time.time() + 4
            return
        q_up = sum(float(x["size"]) for x in (b_up.get("bids") or []) if float(x["price"]) >= mkt["up_bid"] - 1e-6)
        q_dn = sum(float(x["size"]) for x in (b_dn.get("bids") or []) if float(x["price"]) >= mkt["dn_bid"] - 1e-6)
    except Exception:
        async with maker_lock:
            maker_active_slugs.discard(slug)
            maker_cooldown[slug] = time.time() + 4
        return

    async with maker_lock:
        if maker_demo["free_usdc"] < total_cost:
            maker_active_slugs.discard(slug)
            return
        maker_demo["free_usdc"] -= total_cost
        maker_demo["locked_usdc"] += total_cost
        pos = {
            "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
            "up_token": mkt["up_token"], "down_token": mkt["down_token"],
            "fee_rate": mkt["fee_rate"], "fee_exp": mkt["fee_exp"],
            "type": "SHADOW MAKER (0% Fee)", "shares": shares,
            "up_price": mkt["up_bid"], "dn_price": mkt["dn_bid"],
            "up_cost": up_c, "dn_cost": dn_c, "cost_usdc": total_cost,
            "up_queue": round(q_up, 2), "dn_queue": round(q_dn, 2),
            "up_filled": False, "dn_filled": False, "first_fill_ts": None, "bailing": False,
            "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
            "expected_pnl": round(shares - total_cost, 4),
        }
        maker_demo["open_positions"].append(pos)
    log_maker(f"[SHADOW MAKER POSTED] {mkt['asset']} {mkt['tf']} | Bids ${mkt['up_bid']}+${mkt['dn_bid']} | Q: {q_up:.0f}/{q_dn:.0f}sh")


async def bailout_maker_pos(pos: dict, reason: str):
    tok = pos["up_token"] if pos["up_filled"] else pos["down_token"]
    lbl = "UP" if pos["up_filled"] else "DOWN"
    buy_cost = pos["up_cost"] if pos["up_filled"] else pos["dn_cost"]
    await asyncio.sleep(0.025)
    try:
        r = await http_client.get(f"{CLOB_URL}/book", params={"token_id": tok})
        sell = simulate_clob_sell(r.json().get("bids") or [], pos["shares"], pos["fee_rate"], pos["fee_exp"])
        pnl, fee = sell["net"] - buy_cost, sell["fee"]
    except Exception:
        pnl, fee = -buy_cost * 0.15, 0.0

    async with maker_lock:
        if pos not in maker_demo["open_positions"]:
            return
        maker_demo["open_positions"].remove(pos)
        maker_demo["locked_usdc"] = max(0.0, maker_demo["locked_usdc"] - pos["cost_usdc"])
        maker_demo["free_usdc"] += max(0.0, pos["cost_usdc"] + pnl)
        maker_demo["realized_pnl"] = round(maker_demo["realized_pnl"] + pnl, 4)
        maker_demo["total_fees_paid"] = round(maker_demo["total_fees_paid"] + fee, 4)
        if pnl >= 0:
            maker_demo["wins"] += 1
        else:
            maker_demo["losses"] += 1
        maker_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(maker_demo["starting_balance"] + maker_demo["realized_pnl"], 2)})
        maker_active_slugs.discard(pos["slug"])
        maker_cooldown[pos["slug"]] = time.time() + 10
        maker_history.insert(0, {
            "id": pos["id"], "entered_at": pos["entered_at"], "asset": pos["asset"], "tf": pos["tf"],
            "type": pos["type"], "shares": pos["shares"], "up_price": pos["up_price"], "dn_price": pos["dn_price"],
            "fees_usdc": round(fee, 4), "cost_usdc": round(buy_cost, 4), "status": f"MAKER PANIC EXIT ({lbl} {reason})", "pnl": round(pnl, 4), "slug": pos["slug"],
        })
    log_maker(f"[MAKER PANIC EXIT] {pos['asset']} {pos['tf']} sold {lbl} ({reason}) | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")


async def check_maker_fills_and_settlements(valid_markets: List[dict]):
    mkt_map = {m["slug"]: m for m in valid_markets}
    now_ts = time.time()
    to_bail, to_cancel, to_settle = [], [], []

    async with maker_lock:
        for pos in maker_demo["open_positions"]:
            m = mkt_map.get(pos["slug"])
            if m:
                if not pos["up_filled"] and m["up_ask"] <= pos["up_price"]:
                    pos["up_filled"] = True
                    pos["first_fill_ts"] = pos["first_fill_ts"] or now_ts
                    log_maker(f"[SHADOW MAKER FILL] {pos['asset']} {pos['tf']} UP filled (ask ${m['up_ask']})")
                if not pos["dn_filled"] and m["dn_ask"] <= pos["dn_price"]:
                    pos["dn_filled"] = True
                    pos["first_fill_ts"] = pos["first_fill_ts"] or now_ts
                    log_maker(f"[SHADOW MAKER FILL] {pos['asset']} {pos['tf']} DOWN filled (ask ${m['dn_ask']})")

            secs_left = pos["settle_at"] - now_ts
            both = pos["up_filled"] and pos["dn_filled"]
            one_only = pos["up_filled"] != pos["dn_filled"]
            if not pos["up_filled"] and not pos["dn_filled"] and secs_left <= 25:
                to_cancel.append(pos)
            elif one_only and maker_cfg.bailout_if_one_legged and not pos["bailing"]:
                waited = now_ts - (pos["first_fill_ts"] or now_ts)
                if waited >= maker_cfg.max_one_leg_wait_sec or secs_left <= 30:
                    pos["bailing"] = True
                    to_bail.append((pos, "timeout" if waited >= maker_cfg.max_one_leg_wait_sec else "near expiry"))
            elif now_ts >= pos["settle_at"] + 10 and (both or not maker_cfg.bailout_if_one_legged):
                to_settle.append(pos)

    for p in to_cancel:
        async with maker_lock:
            if p in maker_demo["open_positions"]:
                maker_demo["open_positions"].remove(p)
                maker_demo["locked_usdc"] = max(0.0, maker_demo["locked_usdc"] - p["cost_usdc"])
                maker_demo["free_usdc"] += p["cost_usdc"]
                maker_active_slugs.discard(p["slug"])
                maker_history.insert(0, {
                    "id": p["id"], "entered_at": p["entered_at"], "asset": p["asset"], "tf": p["tf"], "type": p["type"],
                    "shares": p["shares"], "up_price": p["up_price"], "dn_price": p["dn_price"], "fees_usdc": 0.0,
                    "cost_usdc": 0.0, "status": "CANCELLED UNFILLED ($0)", "pnl": 0.0, "slug": p["slug"],
                })
        log_maker(f"[MAKER CANCELLED] {p['asset']} {p['tf']} unfilled ($0 spent).")

    for p, rsn in to_bail:
        asyncio.create_task(bailout_maker_pos(p, rsn))

    for pos in to_settle:
        try:
            r = await http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            mkt = arr[0]["markets"][0] if (arr and arr[0].get("markets")) else None
            if not (mkt and mkt.get("closed")):
                continue
            prices = json.loads(mkt["outcomePrices"]) if isinstance(mkt.get("outcomePrices"), str) else (mkt.get("outcomePrices") or ["0.5", "0.5"])
            up_win, dn_win = float(prices[0]), float(prices[1])
            if not (pos["up_filled"] and pos["dn_filled"]) and max(up_win, dn_win) < 0.99:
                continue

            if pos["up_filled"] and pos["dn_filled"]:
                payout, actual_cost, lbl = pos["shares"], pos["cost_usdc"], "SETTLED ($1.00/pair, 0% Fee)"
            elif pos["up_filled"]:
                payout, actual_cost = (pos["shares"] if up_win >= 0.99 else 0.0), pos["up_cost"]
                lbl = "1-LEG ONLY (UP Won)" if payout > 0 else "1-LEG ONLY (UP Lost)"
            else:
                payout, actual_cost = (pos["shares"] if dn_win >= 0.99 else 0.0), pos["dn_cost"]
                lbl = "1-LEG ONLY (DN Won)" if payout > 0 else "1-LEG ONLY (DN Lost)"

            pnl = payout - actual_cost
            refund = pos["cost_usdc"] - actual_cost
            async with maker_lock:
                if pos in maker_demo["open_positions"]:
                    maker_demo["open_positions"].remove(pos)
                    maker_demo["locked_usdc"] = max(0.0, maker_demo["locked_usdc"] - pos["cost_usdc"])
                    maker_demo["free_usdc"] += (payout + refund)
                    maker_demo["realized_pnl"] = round(maker_demo["realized_pnl"] + pnl, 4)
                    if pnl > 0:
                        maker_demo["wins"] += 1
                    elif pnl < 0:
                        maker_demo["losses"] += 1
                    maker_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(maker_demo["starting_balance"] + maker_demo["realized_pnl"], 2)})
                    maker_active_slugs.discard(pos["slug"])
                    maker_history.insert(0, {
                        "id": pos["id"], "entered_at": pos["entered_at"], "asset": pos["asset"], "tf": pos["tf"], "type": pos["type"],
                        "shares": pos["shares"], "up_price": pos["up_price"], "dn_price": pos["dn_price"], "fees_usdc": 0.0,
                        "cost_usdc": round(actual_cost, 4), "status": lbl, "pnl": round(pnl, 4), "slug": pos["slug"],
                    })
                    log_maker(f"{lbl} | {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


async def enter_live_maker(mkt: dict):
    if not (ENV_LIVE_UNLOCKED and maker_cfg.live_maker_active and live_client is not None):
        return
    now_ts, slug = time.time(), mkt["slug"]
    async with live_lock:
        if any(o["slug"] == slug for o in live_maker_orders) or len(live_maker_orders) >= maker_cfg.max_concurrent_trades or now_ts < live_maker_cooldown.get(slug, 0):
            return
        budget = min(maker_cfg.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        shares = round(budget / max(mkt["bid_sum"], 0.01), 2)
        if shares < mkt.get("min_order_size", 5.0) or shares * mkt["up_bid"] < 1.0 or shares * mkt["dn_bid"] < 1.0:
            live_maker_cooldown[slug] = now_ts + 5
            return
        live_maker_cooldown[slug] = now_ts + 15

    up_leg = ("UP", mkt["up_token"], mkt["up_bid"])
    dn_leg = ("DOWN", mkt["down_token"], mkt["dn_bid"])
    low_leg, high_leg = (up_leg, dn_leg) if mkt["up_bid"] <= mkt["dn_bid"] else (dn_leg, up_leg)
    try:
        r1 = await live_client.place_limit_order(asset_id=low_leg[1], side="BUY", price=f"{low_leg[2]:.2f}", size=f"{shares:.2f}", post_only=True)
        if not getattr(r1, "ok", False):
            return
        r2 = await live_client.place_limit_order(asset_id=high_leg[1], side="BUY", price=f"{high_leg[2]:.2f}", size=f"{shares:.2f}", post_only=True)
        if not getattr(r2, "ok", False):
            await live_client.cancel_order(order_id=r1.order_id)
            return
        async with live_lock:
            live_maker_orders.append({
                "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"], "end_ts": mkt["end_ts"],
                "low_id": r1.order_id, "low_token": low_leg[1], "high_id": r2.order_id, "high_token": high_leg[1],
                "shares": shares, "first_fill_ts": None,
            })
        log_maker(f"[LIVE MAKER POSTED] {mkt['asset']} {mkt['tf']} @ ${mkt['up_bid']}+${mkt['dn_bid']}")
    except Exception as e:
        log_maker(f"[LIVE MAKER ERR] {e}")


async def monitor_live_maker_orders():
    if not (ENV_LIVE_UNLOCKED and maker_cfg.live_maker_active and live_client is not None):
        return
    now_ts = time.time()
    for item in list(live_maker_orders):
        try:
            o1 = await live_client.get_order(order_id=item["low_id"])
            o2 = await live_client.get_order(order_id=item["high_id"])
            f1 = float(getattr(o1, "size_matched", 0) or 0) >= item["shares"] * 0.99
            f2 = float(getattr(o2, "size_matched", 0) or 0) >= item["shares"] * 0.99
            if (f1 or f2) and not item["first_fill_ts"]:
                item["first_fill_ts"] = now_ts
            secs_left = item["end_ts"] - now_ts
            if f1 and f2:
                live_maker_orders.remove(item)
                log_maker(f"[LIVE MAKER BOTH FILLED] {item['asset']} {item['tf']}!")
            elif not f1 and not f2 and secs_left <= 25:
                await asyncio.gather(live_client.cancel_order(order_id=item["low_id"]), live_client.cancel_order(order_id=item["high_id"]), return_exceptions=True)
                live_maker_orders.remove(item)
            elif (f1 != f2) and maker_cfg.bailout_if_one_legged:
                waited = now_ts - (item["first_fill_ts"] or now_ts)
                if waited >= maker_cfg.max_one_leg_wait_sec or secs_left <= 30:
                    unfilled_id = item["high_id"] if f1 else item["low_id"]
                    filled_tok = item["low_token"] if f1 else item["high_token"]
                    matched = float(getattr(o1 if f1 else o2, "size_matched", item["shares"]))
                    await live_client.cancel_order(order_id=unfilled_id)
                    await live_client.place_market_order(asset_id=filled_tok, side="SELL", shares=f"{matched:.2f}", min_price="0.01", order_type="FAK")
                    live_maker_orders.remove(item)
                    log_maker(f"[LIVE MAKER PANIC EXIT] {item['asset']} {item['tf']} exited!")
        except Exception:
            pass


# ======================== SHARED WS & FASTAPI ROUTES ========================

async def process_realtime_edge():
    global latest_markets
    valid = evaluate_all_markets()
    latest_markets = valid
    for m in valid:
        if m["secs_left"] >= 25 and m["taker_net_pct"] >= taker_cfg.min_net_profit_pct:
            if taker_cfg.freestyle_demo_active:
                asyncio.create_task(enter_taker_shadow(m))
            if ENV_LIVE_UNLOCKED and taker_cfg.live_trading_active:
                asyncio.create_task(enter_live_taker(m))
        if m["secs_left"] >= 40 and m["maker_net_pct"] >= maker_cfg.min_maker_edge_pct:
            if maker_cfg.shadow_maker_active:
                asyncio.create_task(enter_maker_shadow(m))
            if ENV_LIVE_UNLOCKED and maker_cfg.live_maker_active:
                asyncio.create_task(enter_live_maker(m))


async def ws_stream_worker():
    global active_markets_meta, last_ws_msg_ts
    log_both("Starting Shared 5m & 15m WebSocket Engine (Taker + 0% Maker)...")
    while True:
        try:
            current_window = int(time.time()) // 300
            active_markets_meta = await fetch_all_fast_markets(http_client)
            token_ids = [t for m in active_markets_meta.values() for t in (m["up_token"], m["down_token"])]
            if not token_ids:
                await asyncio.sleep(3)
                continue
            await seed_initial_books(http_client, token_ids)
            await process_realtime_edge()

            async with websockets.connect(WS_MARKET_URL, ping_interval=15, ping_timeout=10, open_timeout=10) as ws:
                await ws.send(json.dumps({"assets_ids": token_ids, "type": "market"}))
                last_ws_msg_ts = time.time()
                log_both(f"WS Connected! Streaming {len(active_markets_meta)} 5m/15m markets.")

                async def pinger():
                    while True:
                        await asyncio.sleep(10)
                        await ws.send("PING")

                ping_task = asyncio.create_task(pinger())
                try:
                    while (int(time.time()) // 300) == current_window:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=20.0)
                        except asyncio.TimeoutError:
                            break
                        if raw == "PONG":
                            last_ws_msg_ts = time.time()
                            continue
                        data = json.loads(raw)
                        for ev in (data if isinstance(data, list) else [data]):
                            if isinstance(ev, dict):
                                await apply_ws_event(ev)
                        await process_realtime_edge()
                finally:
                    ping_task.cancel()
        except websockets.ConnectionClosed:
            log_both("WS reconnecting (Polymarket reset the line)...")
            await asyncio.sleep(0.5)
        except Exception as e:
            log_both(f"WS worker error: {e}")
            await asyncio.sleep(2)


def build_taker_payload() -> dict:
    age = int((time.time() - last_ws_msg_ts) * 1000) if last_ws_msg_ts else 0
    return {
        "config": taker_cfg.model_dump(), "live_status": live_wallet_status,
        "env_live_unlocked": ENV_LIVE_UNLOCKED, "max_live_stake": MAX_LIVE_STAKE_USDC,
        "demo": taker_demo, "latency_ms": age, "markets": (latest_markets or evaluate_all_markets())[:20],
        "history": taker_history[:50], "logs": taker_logs[:35],
    }


def build_maker_payload() -> dict:
    age = int((time.time() - last_ws_msg_ts) * 1000) if last_ws_msg_ts else 0
    mkts = sorted(latest_markets or evaluate_all_markets(), key=lambda x: x["maker_net_pct"], reverse=True)
    return {
        "config": maker_cfg.model_dump(), "live_status": live_wallet_status,
        "env_live_unlocked": ENV_LIVE_UNLOCKED, "max_live_stake": MAX_LIVE_STAKE_USDC,
        "demo": maker_demo, "latency_ms": age, "markets": mkts[:20],
        "history": maker_history[:50], "logs": maker_logs[:35],
    }


async def ui_and_settlement_loop():
    global latest_markets
    while True:
        try:
            latest_markets = evaluate_all_markets()
            await check_taker_settlements()
            await check_maker_fills_and_settlements(latest_markets)
            await monitor_live_maker_orders()

            t_pay = build_taker_payload()
            for ws in list(taker_ws_clients):
                try:
                    await ws.send_json(t_pay)
                except Exception:
                    if ws in taker_ws_clients:
                        taker_ws_clients.remove(ws)

            m_pay = build_maker_payload()
            for ws in list(maker_ws_clients):
                try:
                    await ws.send_json(m_pay)
                except Exception:
                    if ws in maker_ws_clients:
                        maker_ws_clients.remove(ws)
        except Exception as e:
            log_both(f"Loop error: {e}")
        await asyncio.sleep(0.5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(timeout=6.0)
    await init_live_client()
    t1 = asyncio.create_task(ws_stream_worker())
    t2 = asyncio.create_task(ui_and_settlement_loop())
    yield
    t1.cancel()
    t2.cancel()
    await http_client.aclose()


app = FastAPI(title="Polymarket 5m & 15m Dual Engine (Taker + Maker)", lifespan=lifespan)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "alive"}


@app.get("/")
async def taker_dashboard():
    with open("templates/index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/maker")
async def maker_dashboard():
    with open("templates/maker.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


def rows_to_csv_response(rows: List[dict], filename: str, priority_cols: List[str]) -> StreamingResponse:
    buf = io.StringIO()
    if not rows:
        buf.write("message\nNo records found\n")
    else:
        all_keys, seen = [], set()
        for c in priority_cols:
            if any(c in r for r in rows) and c not in seen:
                all_keys.append(c)
                seen.add(c)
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
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.get("/api/export/csv")
@app.get("/api/export/demo.csv")
async def export_taker_csv():
    async with taker_lock:
        rows = list(taker_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in taker_demo["open_positions"]]
    return rows_to_csv_response(rows, "polymarket_taker_shadow.csv", ["id", "entered_at", "asset", "tf", "type", "shares", "up_price", "dn_price", "fees_usdc", "cost_usdc", "status", "pnl", "slug"])


@app.get("/api/maker/export/demo.csv")
async def export_maker_csv():
    async with maker_lock:
        rows = list(maker_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in maker_demo["open_positions"]]
    return rows_to_csv_response(rows, "polymarket_maker_shadow.csv", ["id", "entered_at", "asset", "tf", "type", "shares", "up_price", "dn_price", "fees_usdc", "cost_usdc", "status", "pnl", "slug"])


@app.get("/api/export/polymarket.csv")
async def export_polymarket_csv(wallet: str, kind: str = "positions"):
    wallet = wallet.strip()
    if not wallet.startswith("0x") or len(wallet) != 42 or kind not in ("positions", "trades", "activity"):
        return JSONResponse({"error": "Invalid wallet or kind"}, status_code=400)
    url, all_rows, cursor = f"https://data-api.polymarket.com/v2/{kind}", [], None
    async with httpx.AsyncClient(timeout=15.0) as client:
        for _ in range(30):
            params = {"user": wallet, "limit": 500}
            if cursor:
                params["cursor"] = cursor
            r = await client.get(url, params=params)
            if r.status_code != 200:
                return JSONResponse({"error": f"API error {r.status_code}"}, status_code=502)
            payload = r.json()
            batch = payload.get("data") if isinstance(payload, dict) else payload
            if not batch:
                break
            all_rows.extend(batch)
            cursor = payload.get("pagination", {}).get("next_cursor") if isinstance(payload, dict) else None
            if not cursor:
                break
    return rows_to_csv_response(all_rows, f"polymarket_{kind}_{wallet[:8]}.csv", ["timestamp", "created_at", "title", "slug", "outcome", "side", "size", "avg_price", "price", "realized_pnl", "cash_pnl", "status"])


@app.post("/api/config")
async def update_taker_cfg(new_cfg: TakerConfig):
    global taker_cfg
    if new_cfg.live_trading_active and not ENV_LIVE_UNLOCKED:
        new_cfg.live_trading_active = False
    taker_cfg = new_cfg
    return {"status": "ok"}


@app.post("/api/maker/config")
async def update_maker_cfg(new_cfg: MakerConfig):
    global maker_cfg
    if new_cfg.live_maker_active and not ENV_LIVE_UNLOCKED:
        new_cfg.live_maker_active = False
    maker_cfg = new_cfg
    return {"status": "ok"}


@app.post("/api/demo/reset")
async def reset_taker(starting_balance: float = 100.0):
    async with taker_lock:
        taker_demo.update(new_wallet(starting_balance))
        taker_active_slugs.clear()
        taker_cooldown.clear()
        taker_history.clear()
    return {"status": "ok"}


@app.post("/api/maker/reset")
async def reset_maker(starting_balance: float = 100.0):
    async with maker_lock:
        maker_demo.update(new_wallet(starting_balance))
        maker_active_slugs.clear()
        maker_cooldown.clear()
        maker_history.clear()
    return {"status": "ok"}


@app.post("/api/test/{slug}")
async def test_taker(slug: str):
    m = next((x for x in latest_markets if x["slug"] == slug), None)
    if m:
        asyncio.create_task(enter_taker_shadow(m))
    return {"status": "ok" if m else "error"}


@app.post("/api/maker/test/{slug}")
async def test_maker(slug: str):
    m = next((x for x in latest_markets if x["slug"] == slug), None)
    if m:
        asyncio.create_task(enter_maker_shadow(m))
    return {"status": "ok" if m else "error"}


@app.websocket("/ws")
async def ws_taker(websocket: WebSocket):
    await websocket.accept()
    taker_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_taker_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in taker_ws_clients:
            taker_ws_clients.remove(websocket)


@app.websocket("/ws/maker")
async def ws_maker(websocket: WebSocket):
    await websocket.accept()
    maker_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_maker_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in maker_ws_clients:
            maker_ws_clients.remove(websocket)
