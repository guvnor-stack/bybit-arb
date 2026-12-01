import asyncio
import csv
import io
import json
import math
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Dict, List, Optional, Tuple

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
KALSHI_API_URLS = [
    "https://api.elections.kalshi.com/trade-api/v2",
    "https://external-api.kalshi.com/trade-api/v2",
]

FAST_ASSETS = ["btc", "eth", "sol", "xrp", "doge", "bnb", "hype"]
SHORT_TFS = [("5m", 300), ("15m", 900)]
KALSHI_15M_SERIES = {"BTC": "KXBTC15M", "ETH": "KXETH15M", "SOL": "KXSOL15M", "XRP": "KXXRP15M"}

POLY_PRIVATE_KEY = os.environ.get("POLYMARKET_PRIVATE_KEY", "").strip()
POLY_WALLET_ADDRESS = os.environ.get("POLYMARKET_WALLET_ADDRESS", "").strip()
ENV_LIVE_UNLOCKED = os.environ.get("POLYMARKET_LIVE", "false").strip().lower() == "true"
MAX_LIVE_STAKE_USDC = float(os.environ.get("MAX_LIVE_STAKE_USDC", "5.0"))


class PolyConfig(BaseModel):
    freestyle_demo_active: bool = True
    live_trading_active: bool = False
    demo_mode: str = "shadow_live"
    stake_per_trade_usdc: float = 10.0
    min_net_profit_pct: float = 0.50
    max_concurrent_trades: int = 8
    scan_interval_sec: float = 0.5


class KalshiArbConfig(BaseModel):
    shadow_active: bool = True
    stake_per_trade_usdc: float = 20.0
    min_net_profit_pct: float = 1.00
    max_concurrent_trades: int = 6
    scan_interval_sec: float = 2.0


poly_cfg = PolyConfig()
kalshi_cfg = KalshiArbConfig()


def new_wallet(bal: float = 100.0) -> dict:
    return {
        "starting_balance": bal, "free_usdc": bal, "locked_usdc": 0.0,
        "realized_pnl": 0.0, "total_fees_paid": 0.0, "wins": 0, "losses": 0,
        "open_positions": [],
        "equity_curve": [{"time": time.strftime("%H:%M:%S"), "equity": bal}],
    }


poly_demo = new_wallet(100.0)
kalshi_demo = new_wallet(100.0)

active_markets_meta: Dict[str, dict] = {}
local_books: Dict[str, dict] = {}
latest_poly_markets: List[dict] = []
kalshi_markets_cache: Dict[str, dict] = {}
latest_kalshi_pairs: List[dict] = []

poly_history: List[dict] = []
kalshi_history: List[dict] = []
poly_logs: List[str] = []
kalshi_logs: List[str] = []
poly_ws_clients: List[WebSocket] = []
kalshi_ws_clients: List[WebSocket] = []

last_ws_msg_ts: float = 0.0
kalshi_latency_ms: int = 0
kalshi_base_url: str = KALSHI_API_URLS[0]
poly_active_slugs: set = set()
kalshi_active_pairs: set = set()
poly_cooldown: Dict[str, float] = {}
kalshi_cooldown: Dict[str, float] = {}
live_active_slugs: Dict[str, float] = {}
live_cooldown: Dict[str, float] = {}

poly_lock = asyncio.Lock()
kalshi_lock = asyncio.Lock()
live_lock = asyncio.Lock()

live_client = None
live_wallet_status = "NOT CONNECTED (SHADOW ONLY)"
http_client: Optional[httpx.AsyncClient] = None


def log_poly(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    poly_logs.insert(0, entry)
    if len(poly_logs) > 120:
        poly_logs.pop()
    print(f"[POLY] {entry}")


def log_kalshi(msg: str):
    entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
    kalshi_logs.insert(0, entry)
    if len(kalshi_logs) > 120:
        kalshi_logs.pop()
    print(f"[KALSHI-ARB] {entry}")


def calc_poly_fee(shares: float, price: float, rate: float, exponent: float) -> float:
    if rate <= 0 or price <= 0 or price >= 1:
        return 0.0
    return shares * rate * ((price * (1.0 - price)) ** exponent)


def calc_kalshi_fee(contracts: float, price: float) -> float:
    if contracts <= 0 or price <= 0 or price >= 1:
        return 0.0
    raw = 0.07 * contracts * price * (1.0 - price)
    return math.ceil(raw * 100.0 - 1e-9) / 100.0


def simulate_poly_buy(
    asks_dict: Dict[str, float], shares: float, fee_rate: float, exponent: float, max_price: Optional[float] = None
) -> Optional[dict]:
    if not asks_dict or shares <= 0:
        return None
    lvls = sorted(((float(p), sz) for p, sz in asks_dict.items() if sz > 0), key=lambda x: x[0])
    rem, raw_cost, fee_cost = shares, 0.0, 0.0
    for p, sz in lvls:
        if max_price is not None and p > max_price + 1e-6:
            break
        take = min(rem, sz)
        raw_cost += take * p
        fee_cost += calc_poly_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4 or not lvls:
        return None
    return {"avg_price": raw_cost / shares, "raw_cost": raw_cost, "fee_cost": fee_cost, "total_cost": raw_cost + fee_cost}


def simulate_poly_sell(bids_list: List[dict], shares: float, fee_rate: float, exponent: float) -> dict:
    lvls = sorted(
        ((float(x["price"]), float(x["size"])) for x in (bids_list or []) if float(x["size"]) > 0),
        key=lambda x: x[0], reverse=True,
    )
    rem, gross, fee = shares, 0.0, 0.0
    for p, sz in lvls:
        take = min(rem, sz)
        gross += take * p
        fee += calc_poly_fee(take, p, fee_rate, exponent)
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross += rem * 0.01
    return {"gross": gross, "fee": fee, "net": max(0.0, gross - fee), "avg_price": gross / max(shares, 0.01)}


def parse_kalshi_book(raw_json: dict) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]], List[Tuple[float, float]], List[Tuple[float, float]]]:
    fp = raw_json.get("orderbook_fp") or {}
    yb_raw = fp.get("yes_dollars") or []
    nb_raw = fp.get("no_dollars") or []
    if not yb_raw and not nb_raw and raw_json.get("orderbook"):
        ob = raw_json["orderbook"]
        yb_raw = [[float(p) / 100.0, float(sz)] for p, sz in (ob.get("yes") or [])]
        nb_raw = [[float(p) / 100.0, float(sz)] for p, sz in (ob.get("no") or [])]

    yes_bids = sorted(((float(p), float(sz)) for p, sz in yb_raw if float(sz) > 0), key=lambda x: x[0], reverse=True)
    no_bids = sorted(((float(p), float(sz)) for p, sz in nb_raw if float(sz) > 0), key=lambda x: x[0], reverse=True)
    yes_asks = sorted(((round(1.0 - float(p), 4), float(sz)) for p, sz in nb_raw if float(sz) > 0), key=lambda x: x[0])
    no_asks = sorted(((round(1.0 - float(p), 4), float(sz)) for p, sz in yb_raw if float(sz) > 0), key=lambda x: x[0])
    return yes_asks, no_asks, yes_bids, no_bids


def simulate_kalshi_buy(asks: List[Tuple[float, float]], contracts: float, max_price: Optional[float] = None) -> Optional[dict]:
    if not asks or contracts <= 0:
        return None
    rem, raw_cost = contracts, 0.0
    for p, sz in asks:
        if max_price is not None and p > max_price + 1e-6:
            break
        take = min(rem, sz)
        raw_cost += take * p
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        return None
    avg_p = raw_cost / contracts
    fee = calc_kalshi_fee(contracts, avg_p)
    return {"avg_price": avg_p, "raw_cost": raw_cost, "fee_cost": fee, "total_cost": raw_cost + fee}


def simulate_kalshi_sell(bids: List[Tuple[float, float]], contracts: float) -> dict:
    rem, gross = contracts, 0.0
    for p, sz in bids:
        take = min(rem, sz)
        gross += take * p
        rem -= take
        if rem <= 1e-6:
            break
    if rem > 1e-4:
        gross += rem * 0.01
    avg_p = gross / max(contracts, 0.01)
    fee = calc_kalshi_fee(contracts, avg_p)
    return {"gross": gross, "fee": fee, "net": max(0.0, gross - fee), "avg_price": avg_p}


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
        live_wallet_status = (
            f"READY ({POLY_WALLET_ADDRESS[:6]}...{POLY_WALLET_ADDRESS[-4:]})"
            if ENV_LIVE_UNLOCKED else "CONNECTED BUT LOCKED (SET POLYMARKET_LIVE=true)"
        )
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
    end_dt = m.get("endDate")
    if not end_dt:
        return None
    secs_left = max(0, int(datetime.fromisoformat(end_dt.replace("Z", "+00:00")).timestamp() - time.time()))
    if secs_left <= 20:
        return None
    return {
        "slug": slug, "asset": asset_label, "tf": tf_label,
        "up_token": str(token_ids[up_idx]), "down_token": str(token_ids[dn_idx]),
        "fee_rate": rate, "fee_exp": exp, "min_order_size": min_sz,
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
                if r.status_code != 200:
                    return None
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
                if r.status_code != 200:
                    return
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


def evaluate_poly_markets() -> List[dict]:
    now_ts = time.time()
    out = []
    for slug, m in list(active_markets_meta.items()):
        try:
            b_up, b_dn = local_books.get(m["up_token"]), local_books.get(m["down_token"])
            if not b_up or not b_dn:
                continue
            up_asks = [float(p) for p, sz in b_up["asks"].items() if sz > 0]
            dn_asks = [float(p) for p, sz in b_dn["asks"].items() if sz > 0]
            if not (up_asks and dn_asks):
                continue

            up_ask, dn_ask = min(up_asks), min(dn_asks)
            raw_ask_sum = up_ask + dn_ask
            shares = poly_cfg.stake_per_trade_usdc / max(raw_ask_sum, 0.01)
            t_up = simulate_poly_buy(b_up["asks"], shares, m["fee_rate"], m["fee_exp"])
            t_dn = simulate_poly_buy(b_dn["asks"], shares, m["fee_rate"], m["fee_exp"])
            taker_net_pct, taker_net_usdc, taker_fees, taker_cost = -99.0, 0.0, 0.0, 0.0
            if t_up and t_dn:
                taker_cost = t_up["total_cost"] + t_dn["total_cost"]
                taker_fees = t_up["fee_cost"] + t_dn["fee_cost"]
                taker_net_usdc = shares - taker_cost
                taker_net_pct = (taker_net_usdc / taker_cost) * 100

            out.append({
                **m, "secs_left": max(0, int(m["end_ts"] - now_ts)),
                "up_ask": round(up_ask, 4), "dn_ask": round(dn_ask, 4),
                "raw_ask_sum": round(raw_ask_sum, 4), "shares": round(shares, 2),
                "taker_fees_usdc": round(taker_fees, 4), "taker_cost_usdc": round(taker_cost, 4),
                "taker_net_usdc": round(taker_net_usdc, 4), "taker_net_pct": round(taker_net_pct, 2),
            })
        except Exception:
            continue
    out.sort(key=lambda x: x["taker_net_pct"], reverse=True)
    return out


async def enter_poly_shadow(mkt: dict):
    slug, now_ts = mkt["slug"], time.time()
    if poly_cfg.demo_mode != "shadow_live":
        async with poly_lock:
            if slug in poly_active_slugs or len(poly_demo["open_positions"]) >= poly_cfg.max_concurrent_trades:
                return
            cost, fees = mkt["taker_cost_usdc"], mkt["taker_fees_usdc"]
            if cost <= 0 or poly_demo["free_usdc"] < cost:
                return
            poly_demo["free_usdc"] -= cost
            poly_demo["locked_usdc"] += cost
            poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + fees, 4)
            poly_active_slugs.add(slug)
            pos = {
                "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                "type": "TAKER INSTANT", "shares": mkt["shares"], "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                "cost_usdc": round(cost, 4), "fees_usdc": round(fees, 4),
                "expected_pnl": round(mkt["shares"] - cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
            }
            poly_demo["open_positions"].append(pos)
        log_poly(f"DEMO ENTRY {mkt['asset']} {mkt['tf']} | Cost: ${cost:.2f}")
        return

    async with poly_lock:
        if slug in poly_active_slugs or len(poly_demo["open_positions"]) >= poly_cfg.max_concurrent_trades or now_ts < poly_cooldown.get(slug, 0):
            return
        shares = round(poly_cfg.stake_per_trade_usdc / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0 or poly_demo["free_usdc"] < poly_cfg.stake_per_trade_usdc:
            poly_cooldown[slug] = now_ts + 5
            return
        poly_active_slugs.add(slug)

    async def check_leg(token: str, max_p: float):
        r = await http_client.get(f"{CLOB_URL}/book", params={"token_id": token})
        asks = {str(x["price"]): float(x["size"]) for x in (r.json().get("asks") or [])}
        return simulate_poly_buy(asks, shares, mkt["fee_rate"], mkt["fee_exp"], max_p)

    try:
        await asyncio.sleep(0.025)
        up_fill, dn_fill = await asyncio.gather(check_leg(mkt["up_token"], mkt["up_ask"]), check_leg(mkt["down_token"], mkt["dn_ask"]))

        if up_fill and dn_fill:
            total_cost = round(up_fill["total_cost"] + dn_fill["total_cost"], 4)
            total_fees = round(up_fill["fee_cost"] + dn_fill["fee_cost"], 4)
            async with poly_lock:
                if poly_demo["free_usdc"] < total_cost:
                    poly_active_slugs.discard(slug)
                    return
                poly_demo["free_usdc"] -= total_cost
                poly_demo["locked_usdc"] += total_cost
                poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "slug": slug, "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": "SHADOW BOTH-AT-ONCE", "shares": shares,
                    "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"], "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "expected_pnl": round(shares - total_cost, 4), "settle_at": mkt["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                poly_demo["open_positions"].append(pos)
            log_poly(f"[SHADOW BOTH FILLED] {mkt['asset']} {mkt['tf']} | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        elif not up_fill and not dn_fill:
            async with poly_lock:
                poly_active_slugs.discard(slug)
                poly_cooldown[slug] = time.time() + 5
                poly_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": "SHADOW BOTH-AT-ONCE", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": 0.0, "cost_usdc": 0.0, "status": "SHADOW SAFE MISS (0% PnL)", "pnl": 0.0, "slug": slug,
                })
            log_poly(f"[SHADOW SAFE MISS] {mkt['asset']} {mkt['tf']} both vanished ($0 spent).")
        else:
            filled_lbl = "UP" if up_fill else "DOWN"
            filled_tok = mkt["up_token"] if up_fill else mkt["down_token"]
            filled_obj = up_fill or dn_fill
            await asyncio.sleep(0.025)
            r_exit = await http_client.get(f"{CLOB_URL}/book", params={"token_id": filled_tok})
            sell = simulate_poly_sell(r_exit.json().get("bids") or [], shares, mkt["fee_rate"], mkt["fee_exp"])
            buy_cost = filled_obj["total_cost"]
            pnl = sell["net"] - buy_cost
            fees = filled_obj["fee_cost"] + sell["fee"]
            async with poly_lock:
                poly_active_slugs.discard(slug)
                poly_cooldown[slug] = time.time() + 10
                poly_demo["free_usdc"] = max(0.0, poly_demo["free_usdc"] + pnl)
                poly_demo["realized_pnl"] = round(poly_demo["realized_pnl"] + pnl, 4)
                poly_demo["total_fees_paid"] = round(poly_demo["total_fees_paid"] + fees, 4)
                if pnl >= 0:
                    poly_demo["wins"] += 1
                else:
                    poly_demo["losses"] += 1
                poly_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(poly_demo["starting_balance"] + poly_demo["realized_pnl"], 2)})
                poly_history.insert(0, {
                    "id": str(uuid.uuid4())[:6], "entered_at": time.strftime("%H:%M:%S"), "asset": mkt["asset"], "tf": mkt["tf"],
                    "type": "SHADOW BOTH-AT-ONCE", "shares": shares, "up_price": mkt["up_ask"], "dn_price": mkt["dn_ask"],
                    "fees_usdc": round(fees, 4), "cost_usdc": round(buy_cost, 4), "status": f"SHADOW PANIC EXIT ({filled_lbl})", "pnl": round(pnl, 4), "slug": slug,
                })
            log_poly(f"[SHADOW PANIC EXIT] Sold {filled_lbl} @ ${sell['avg_price']:.3f} | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
    except Exception as e:
        async with poly_lock:
            poly_active_slugs.discard(slug)
            poly_cooldown[slug] = time.time() + 5
        log_poly(f"[SHADOW ERR] {e}")


async def check_poly_settlements():
    now_ts = time.time()
    async with poly_lock:
        snap = list(poly_demo["open_positions"])
    for pos in snap:
        if now_ts < pos["settle_at"] + 10:
            continue
        try:
            r = await http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["slug"]}, timeout=5.0)
            arr = r.json()
            if arr and arr[0].get("markets") and arr[0]["markets"][0].get("closed"):
                payout = pos["shares"]
                pnl = payout - pos["cost_usdc"]
                async with poly_lock:
                    if pos in poly_demo["open_positions"]:
                        poly_demo["open_positions"].remove(pos)
                        poly_demo["locked_usdc"] = max(0.0, poly_demo["locked_usdc"] - pos["cost_usdc"])
                        poly_demo["free_usdc"] += payout
                        poly_demo["realized_pnl"] = round(poly_demo["realized_pnl"] + pnl, 4)
                        if pnl >= 0:
                            poly_demo["wins"] += 1
                        else:
                            poly_demo["losses"] += 1
                        poly_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(poly_demo["starting_balance"] + poly_demo["realized_pnl"], 2)})
                        poly_active_slugs.discard(pos["slug"])
                        poly_history.insert(0, {**pos, "status": "SETTLED ($1.00/pair)", "pnl": round(pnl, 4)})
                        log_poly(f"SETTLED {pos['asset']} {pos['tf']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


def _resp_filled(resp) -> bool:
    if isinstance(resp, Exception) or resp is None:
        return False
    return bool(getattr(resp, "ok", False) and str(getattr(resp, "status", "")).lower() in ("matched", "filled"))


async def enter_live_poly(mkt: dict):
    if not (ENV_LIVE_UNLOCKED and poly_cfg.live_trading_active and live_client is not None):
        return
    now_ts, slug = time.time(), mkt["slug"]
    async with live_lock:
        for s in [k for k, v in live_active_slugs.items() if now_ts > v + 20]:
            live_active_slugs.pop(s, None)
        if slug in live_active_slugs or len(live_active_slugs) >= poly_cfg.max_concurrent_trades or now_ts < live_cooldown.get(slug, 0):
            return
        budget = min(poly_cfg.stake_per_trade_usdc, MAX_LIVE_STAKE_USDC)
        shares = round(budget / max(mkt["raw_ask_sum"], 0.01), 2)
        up_usdc, dn_usdc = round(shares * mkt["up_ask"], 2), round(shares * mkt["dn_ask"], 2)
        if shares < mkt.get("min_order_size", 5.0) or up_usdc < 1.0 or dn_usdc < 1.0:
            live_cooldown[slug] = now_ts + 5
            return
        live_active_slugs[slug] = mkt["end_ts"]

    up_resp, dn_resp = await asyncio.gather(
        live_client.place_market_order(asset_id=mkt["up_token"], side="BUY", amount=f"{up_usdc:.2f}", max_price=f"{mkt['up_ask']:.2f}", order_type="FOK"),
        live_client.place_market_order(asset_id=mkt["down_token"], side="BUY", amount=f"{dn_usdc:.2f}", max_price=f"{mkt['dn_ask']:.2f}", order_type="FOK"),
        return_exceptions=True,
    )
    up_ok, dn_ok = _resp_filled(up_resp), _resp_filled(dn_resp)
    if up_ok and dn_ok:
        log_poly(f"[LIVE BOTH FILLED] {mkt['asset']} {mkt['tf']}!")
    elif not up_ok and not dn_ok:
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 5
        log_poly(f"[LIVE SAFE MISS] Neither leg filled on {mkt['asset']} {mkt['tf']} ($0 spent).")
    else:
        tok = mkt["up_token"] if up_ok else mkt["down_token"]
        lbl = "UP" if up_ok else "DOWN"
        resp_obj = up_resp if up_ok else dn_resp
        sh = float(getattr(resp_obj, "size_matched", None) or getattr(resp_obj, "taking_amount", None) or shares)
        for attempt in range(1, 4):
            try:
                sr = await live_client.place_market_order(asset_id=tok, side="SELL", shares=f"{sh:.2f}", min_price="0.01", order_type="FAK")
                if getattr(sr, "ok", False):
                    log_poly(f"[LIVE PANIC EXIT OK] Sold {lbl} on attempt {attempt}!")
                    break
            except Exception:
                pass
            await asyncio.sleep(0.1)
        live_active_slugs.pop(slug, None)
        live_cooldown[slug] = time.time() + 10


async def refresh_kalshi_15m_markets():
    global kalshi_markets_cache, kalshi_base_url
    new_cache = {}
    for asset, series in KALSHI_15M_SERIES.items():
        for base in KALSHI_API_URLS:
            try:
                r = await http_client.get(f"{base}/markets", params={"series_ticker": series, "status": "open", "limit": 4}, timeout=5.0)
                if r.status_code != 200:
                    continue
                kalshi_base_url = base
                mkts = r.json().get("markets") or []
                if mkts:
                    mkts.sort(key=lambda x: x.get("close_time") or "")
                    m = mkts[0]
                    close_dt = m.get("close_time")
                    end_ts = datetime.fromisoformat(close_dt.replace("Z", "+00:00")).timestamp() if close_dt else 0
                    if end_ts - time.time() > 20:
                        new_cache[asset] = {
                            "asset": asset, "ticker": m["ticker"], "title": m.get("title") or f"{asset} 15m",
                            "end_ts": end_ts, "url": f"https://kalshi.com/markets/{series.lower()}",
                        }
                break
            except Exception:
                continue
    kalshi_markets_cache = new_cache
    if not new_cache:
        log_kalshi("No open Kalshi 15m markets found yet (retrying)...")


async def scan_kalshi_poly_pairs():
    global latest_kalshi_pairs, kalshi_latency_ms
    if not kalshi_markets_cache or any(time.time() > v["end_ts"] - 15 for v in kalshi_markets_cache.values()):
        await refresh_kalshi_15m_markets()

    poly_15m_map = {m["asset"]: m for m in latest_poly_markets if m["tf"] == "15m"}
    if not poly_15m_map:
        return

    t0 = time.time()

    async def eval_pair(asset: str, km: dict) -> Optional[dict]:
        pm = poly_15m_map.get(asset)
        if not pm or abs(km["end_ts"] - pm["end_ts"]) > 180:
            return None
        try:
            r = await http_client.get(f"{kalshi_base_url}/markets/{km['ticker']}/orderbook", timeout=5.0)
            if r.status_code != 200:
                return None
            k_yes_asks, k_no_asks, _, _ = parse_kalshi_book(r.json())
            if not (k_yes_asks and k_no_asks):
                return None
            b_up, b_dn = local_books.get(pm["up_token"]), local_books.get(pm["down_token"])
            if not b_up or not b_dn:
                return None

            k_yes_ask, k_no_ask = k_yes_asks[0][0], k_no_asks[0][0]
            p_up_ask, p_dn_ask = pm["up_ask"], pm["dn_ask"]

            raw_a = k_yes_ask + p_dn_ask
            sh_a = max(5.0, round(kalshi_cfg.stake_per_trade_usdc / max(raw_a, 0.01), 2))
            ka_sim, pa_sim = simulate_kalshi_buy(k_yes_asks, sh_a), simulate_poly_buy(b_dn["asks"], sh_a, pm["fee_rate"], pm["fee_exp"])
            net_pct_a, net_usdc_a, cost_a, fee_a = -99.0, 0.0, 0.0, 0.0
            if ka_sim and pa_sim:
                cost_a, fee_a = ka_sim["total_cost"] + pa_sim["total_cost"], ka_sim["fee_cost"] + pa_sim["fee_cost"]
                net_usdc_a = sh_a - cost_a
                net_pct_a = (net_usdc_a / cost_a) * 100

            raw_b = p_up_ask + k_no_ask
            sh_b = max(5.0, round(kalshi_cfg.stake_per_trade_usdc / max(raw_b, 0.01), 2))
            pb_sim, kb_sim = simulate_poly_buy(b_up["asks"], sh_b, pm["fee_rate"], pm["fee_exp"]), simulate_kalshi_buy(k_no_asks, sh_b)
            net_pct_b, net_usdc_b, cost_b, fee_b = -99.0, 0.0, 0.0, 0.0
            if pb_sim and kb_sim:
                cost_b, fee_b = pb_sim["total_cost"] + kb_sim["total_cost"], pb_sim["fee_cost"] + kb_sim["fee_cost"]
                net_usdc_b = sh_b - cost_b
                net_pct_b = (net_usdc_b / cost_b) * 100

            best_a = net_pct_a >= net_pct_b
            return {
                "asset": asset, "kalshi_ticker": km["ticker"], "poly_slug": pm["slug"],
                "poly_up_token": pm["up_token"], "poly_dn_token": pm["down_token"],
                "poly_fee_rate": pm["fee_rate"], "poly_fee_exp": pm["fee_exp"],
                "secs_left": max(0, int(min(km["end_ts"], pm["end_ts"]) - time.time())),
                "end_ts": min(km["end_ts"], pm["end_ts"]),
                "k_yes_ask": round(k_yes_ask, 4), "k_no_ask": round(k_no_ask, 4),
                "p_up_ask": round(p_up_ask, 4), "p_dn_ask": round(p_dn_ask, 4),
                "sum_a": round(raw_a, 4), "sum_b": round(raw_b, 4),
                "best_dir": "K_YES + P_DN" if best_a else "P_UP + K_NO",
                "best_pct": round(net_pct_a if best_a else net_pct_b, 2),
                "best_usdc": round(net_usdc_a if best_a else net_usdc_b, 4),
                "best_cost": round(cost_a if best_a else cost_b, 4),
                "best_fee": round(fee_a if best_a else fee_b, 4),
                "best_shares": round(sh_a if best_a else sh_b, 2),
                "kalshi_url": km["url"], "poly_url": pm["url"],
            }
        except Exception:
            return None

    res = await asyncio.gather(*[eval_pair(a, km) for a, km in list(kalshi_markets_cache.items())])
    kalshi_latency_ms = int((time.time() - t0) * 1000)
    valid = [x for x in res if x is not None]
    valid.sort(key=lambda x: x["best_pct"], reverse=True)
    latest_kalshi_pairs = valid

    if kalshi_cfg.shadow_active:
        for pair in valid:
            if pair["secs_left"] >= 25 and pair["best_pct"] >= kalshi_cfg.min_net_profit_pct:
                asyncio.create_task(enter_kalshi_poly_shadow(pair))


async def enter_kalshi_poly_shadow(pair: dict):
    pair_key, now_ts = f"{pair['kalshi_ticker']}|{pair['poly_slug']}", time.time()
    async with kalshi_lock:
        if pair_key in kalshi_active_pairs or len(kalshi_demo["open_positions"]) >= kalshi_cfg.max_concurrent_trades or now_ts < kalshi_cooldown.get(pair_key, 0):
            return
        shares = round(pair["best_shares"], 2)
        if pair["best_dir"] == "K_YES + P_DN":
            k_leg = {"venue": "KALSHI", "side": "YES", "price": pair["k_yes_ask"], "usdc": round(shares * pair["k_yes_ask"], 2)}
            p_leg = {"venue": "POLY", "side": "DOWN", "token": pair["poly_dn_token"], "price": pair["p_dn_ask"], "usdc": round(shares * pair["p_dn_ask"], 2)}
        else:
            k_leg = {"venue": "KALSHI", "side": "NO", "price": pair["k_no_ask"], "usdc": round(shares * pair["k_no_ask"], 2)}
            p_leg = {"venue": "POLY", "side": "UP", "token": pair["poly_up_token"], "price": pair["p_up_ask"], "usdc": round(shares * pair["p_up_ask"], 2)}
        if shares < 5.0 or k_leg["usdc"] < 1.0 or p_leg["usdc"] < 1.0 or kalshi_demo["free_usdc"] < kalshi_cfg.stake_per_trade_usdc:
            kalshi_cooldown[pair_key] = now_ts + 5
            return
        kalshi_active_pairs.add(pair_key)

    async def check_kalshi():
        r = await http_client.get(f"{kalshi_base_url}/markets/{pair['kalshi_ticker']}/orderbook")
        y_asks, n_asks, _, _ = parse_kalshi_book(r.json())
        return simulate_kalshi_buy(y_asks if k_leg["side"] == "YES" else n_asks, shares, k_leg["price"])

    async def check_poly():
        r = await http_client.get(f"{CLOB_URL}/book", params={"token_id": p_leg["token"]})
        asks = {str(x["price"]): float(x["size"]) for x in (r.json().get("asks") or [])}
        return simulate_poly_buy(asks, shares, pair["poly_fee_rate"], pair["poly_fee_exp"], p_leg["price"])

    try:
        await asyncio.sleep(0.025)
        k_fill, p_fill = await asyncio.gather(check_kalshi(), check_poly())
        if k_fill and p_fill:
            total_cost = round(k_fill["total_cost"] + p_fill["total_cost"], 4)
            total_fees = round(k_fill["fee_cost"] + p_fill["fee_cost"], 4)
            async with kalshi_lock:
                if kalshi_demo["free_usdc"] < total_cost:
                    kalshi_active_pairs.discard(pair_key)
                    return
                kalshi_demo["free_usdc"] -= total_cost
                kalshi_demo["locked_usdc"] += total_cost
                kalshi_demo["total_fees_paid"] = round(kalshi_demo["total_fees_paid"] + total_fees, 4)
                pos = {
                    "id": str(uuid.uuid4())[:6], "pair_key": pair_key, "asset": pair["asset"],
                    "kalshi_ticker": pair["kalshi_ticker"], "poly_slug": pair["poly_slug"],
                    "dir": pair["best_dir"], "shares": shares, "cost_usdc": total_cost, "fees_usdc": total_fees,
                    "expected_pnl": round(shares - total_cost, 4), "settle_at": pair["end_ts"], "entered_at": time.strftime("%H:%M:%S"),
                }
                kalshi_demo["open_positions"].append(pos)
            log_kalshi(f"[BOTH FILLED SIMULTANEOUSLY] {pair['asset']} ({pair['best_dir']}) | Cost: ${total_cost:.2f} -> Est +${pos['expected_pnl']:.2f}")
        elif not k_fill and not p_fill:
            async with kalshi_lock:
                kalshi_active_pairs.discard(pair_key)
                kalshi_cooldown[pair_key] = time.time() + 5
                kalshi_history.insert(0, {"entered_at": time.strftime("%H:%M:%S"), "asset": pair["asset"], "dir": pair["best_dir"], "shares": shares, "fees_usdc": 0.0, "cost_usdc": 0.0, "status": "SAFE MISS (BOTH)", "pnl": 0.0})
            log_kalshi(f"[SAFE MISS] {pair['asset']} both moved before arrival ($0 spent).")
        else:
            await asyncio.sleep(0.025)
            if k_fill:
                filled_leg, fill_obj = k_leg, k_fill
                r_ex = await http_client.get(f"{kalshi_base_url}/markets/{pair['kalshi_ticker']}/orderbook")
                _, _, y_bids, n_bids = parse_kalshi_book(r_ex.json())
                sell = simulate_kalshi_sell(y_bids if k_leg["side"] == "YES" else n_bids, shares)
            else:
                filled_leg, fill_obj = p_leg, p_fill
                r_ex = await http_client.get(f"{CLOB_URL}/book", params={"token_id": p_leg["token"]})
                sell = simulate_poly_sell(r_ex.json().get("bids") or [], shares, pair["poly_fee_rate"], pair["poly_fee_exp"])
            buy_cost = fill_obj["total_cost"]
            pnl = sell["net"] - buy_cost
            fees = fill_obj["fee_cost"] + sell["fee"]
            async with kalshi_lock:
                kalshi_active_pairs.discard(pair_key)
                kalshi_cooldown[pair_key] = time.time() + 10
                kalshi_demo["free_usdc"] = max(0.0, kalshi_demo["free_usdc"] + pnl)
                kalshi_demo["realized_pnl"] = round(kalshi_demo["realized_pnl"] + pnl, 4)
                kalshi_demo["total_fees_paid"] = round(kalshi_demo["total_fees_paid"] + fees, 4)
                if pnl >= 0:
                    kalshi_demo["wins"] += 1
                else:
                    kalshi_demo["losses"] += 1
                kalshi_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(kalshi_demo["starting_balance"] + kalshi_demo["realized_pnl"], 2)})
                kalshi_history.insert(0, {"entered_at": time.strftime("%H:%M:%S"), "asset": pair["asset"], "dir": pair["best_dir"], "shares": shares, "fees_usdc": round(fees, 4), "cost_usdc": round(buy_cost, 4), "status": f"PANIC EXIT ({filled_leg['venue']})", "pnl": round(pnl, 4)})
            log_kalshi(f"[PANIC EXIT] Sold {filled_leg['venue']} @ ${sell['avg_price']:.3f} | PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
    except Exception as e:
        async with kalshi_lock:
            kalshi_active_pairs.discard(pair_key)
            kalshi_cooldown[pair_key] = time.time() + 5
        log_kalshi(f"[SHADOW ERR] {e}")


async def check_kalshi_settlements():
    now_ts = time.time()
    async with kalshi_lock:
        snap = list(kalshi_demo["open_positions"])
    for pos in snap:
        if now_ts < pos["settle_at"] + 20:
            continue
        try:
            rk, rp = await asyncio.gather(
                http_client.get(f"{kalshi_base_url}/markets/{pos['kalshi_ticker']}", timeout=5.0),
                http_client.get(f"{GAMMA_URL}/events", params={"slug": pos["poly_slug"]}, timeout=5.0),
            )
            km = rk.json().get("market") or {}
            parr = rp.json()
            pm = parr[0]["markets"][0] if (parr and parr[0].get("markets")) else None
            k_res = str(km.get("result") or "").lower()
            if k_res not in ("yes", "no") or not (pm and pm.get("closed")):
                continue
            prices = json.loads(pm["outcomePrices"]) if isinstance(pm.get("outcomePrices"), str) else (pm.get("outcomePrices") or ["0.5", "0.5"])
            p_up_won, p_dn_won = float(prices[0]) >= 0.99, float(prices[1]) >= 0.99
            if not (p_up_won or p_dn_won):
                continue
            legs_won = ((1 if k_res == "yes" else 0) + (1 if p_dn_won else 0)) if pos["dir"] == "K_YES + P_DN" else ((1 if k_res == "no" else 0) + (1 if p_up_won else 0))
            payout = pos["shares"] * legs_won
            pnl = payout - pos["cost_usdc"]
            status_lbl = "SETTLED ($1.00/pair)" if legs_won == 2 else f"ORACLE SPLIT ({legs_won}/2 WON!)"
            async with kalshi_lock:
                if pos in kalshi_demo["open_positions"]:
                    kalshi_demo["open_positions"].remove(pos)
                    kalshi_demo["locked_usdc"] = max(0.0, kalshi_demo["locked_usdc"] - pos["cost_usdc"])
                    kalshi_demo["free_usdc"] += payout
                    kalshi_demo["realized_pnl"] = round(kalshi_demo["realized_pnl"] + pnl, 4)
                    if pnl >= 0:
                        kalshi_demo["wins"] += 1
                    else:
                        kalshi_demo["losses"] += 1
                    kalshi_demo["equity_curve"].append({"time": time.strftime("%H:%M:%S"), "equity": round(kalshi_demo["starting_balance"] + kalshi_demo["realized_pnl"], 2)})
                    kalshi_active_pairs.discard(pos["pair_key"])
                    kalshi_history.insert(0, {"entered_at": pos["entered_at"], "asset": pos["asset"], "dir": pos["dir"], "shares": pos["shares"], "fees_usdc": pos["fees_usdc"], "cost_usdc": pos["cost_usdc"], "status": status_lbl, "pnl": round(pnl, 4)})
                    log_kalshi(f"{status_lbl} | {pos['asset']} | Net PnL: {'+' if pnl >= 0 else ''}${pnl:.4f}")
        except Exception:
            pass


async def process_realtime_edge():
    global latest_poly_markets
    valid = evaluate_poly_markets()
    latest_poly_markets = valid
    for m in valid:
        if m["secs_left"] < 25 or m["taker_net_pct"] < poly_cfg.min_net_profit_pct:
            continue
        if poly_cfg.freestyle_demo_active:
            asyncio.create_task(enter_poly_shadow(m))
        if ENV_LIVE_UNLOCKED and poly_cfg.live_trading_active:
            asyncio.create_task(enter_live_poly(m))


async def ws_stream_worker():
    global active_markets_meta, last_ws_msg_ts
    log_poly("Starting 5m & 15m WebSocket Engine...")
    while True:
        try:
            current_window = int(time.time()) // 300
            active_markets_meta = await fetch_all_fast_markets(http_client)
            token_ids = [t for m in active_markets_meta.values() for t in (m["up_token"], m["down_token"])]
            if not token_ids:
                log_poly("No active 5m/15m Polymarket windows found — retrying in 3s...")
                await asyncio.sleep(3)
                continue
            await seed_initial_books(http_client, token_ids)
            last_ws_msg_ts = time.time()
            await process_realtime_edge()

            async with websockets.connect(WS_MARKET_URL, ping_interval=15, ping_timeout=10, open_timeout=10) as ws:
                await ws.send(json.dumps({"assets_ids": token_ids, "type": "market"}))
                last_ws_msg_ts = time.time()
                log_poly(f"WS Connected! Streaming {len(active_markets_meta)} 5m/15m Polymarket books.")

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
                                apply_ws_event(ev)
                        await process_realtime_edge()
                finally:
                    ping_task.cancel()
        except websockets.ConnectionClosed:
            log_poly("WS reconnecting (Polymarket reset the line)...")
            await asyncio.sleep(0.5)
        except Exception as e:
            log_poly(f"WS fallback REST tick ({e})")
            await asyncio.sleep(2)


def build_poly_payload() -> dict:
    age = int((time.time() - last_ws_msg_ts) * 1000) if last_ws_msg_ts else 0
    return {
        "config": poly_cfg.model_dump(), "live_status": live_wallet_status,
        "env_live_unlocked": ENV_LIVE_UNLOCKED, "max_live_stake": MAX_LIVE_STAKE_USDC,
        "demo": poly_demo, "latency_ms": age, "markets": (latest_poly_markets or evaluate_poly_markets())[:20],
        "history": poly_history[:50], "logs": poly_logs[:35],
    }


def build_kalshi_payload() -> dict:
    return {
        "config": kalshi_cfg.model_dump(), "demo": kalshi_demo, "latency_ms": kalshi_latency_ms,
        "pairs": latest_kalshi_pairs, "history": kalshi_history[:50], "logs": kalshi_logs[:35],
    }


async def ui_and_settlement_loop():
    global latest_poly_markets
    while True:
        try:
            latest_poly_markets = evaluate_poly_markets()
            await check_poly_settlements()
            p_pay = build_poly_payload()
            for ws in list(poly_ws_clients):
                try:
                    await ws.send_json(p_pay)
                except Exception:
                    if ws in poly_ws_clients:
                        poly_ws_clients.remove(ws)
        except Exception as e:
            log_poly(f"UI loop error: {e}")
        await asyncio.sleep(poly_cfg.scan_interval_sec)


async def kalshi_scanner_loop():
    log_kalshi("Started Kalshi x Polymarket 15m Scanner (BTC, ETH, SOL, XRP)...")
    while True:
        try:
            await check_kalshi_settlements()
            await scan_kalshi_poly_pairs()
            k_pay = build_kalshi_payload()
            for ws in list(kalshi_ws_clients):
                try:
                    await ws.send_json(k_pay)
                except Exception:
                    if ws in kalshi_ws_clients:
                        kalshi_ws_clients.remove(ws)
        except Exception as e:
            log_kalshi(f"Scanner error: {e}")
        await asyncio.sleep(kalshi_cfg.scan_interval_sec)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    http_client = httpx.AsyncClient(timeout=6.0)
    await init_live_client()
    t1 = asyncio.create_task(ws_stream_worker())
    t2 = asyncio.create_task(ui_and_settlement_loop())
    t3 = asyncio.create_task(kalshi_scanner_loop())
    yield
    t1.cancel()
    t2.cancel()
    t3.cancel()
    await http_client.aclose()


app = FastAPI(title="Polymarket + Kalshi Arbitrage Engine", lifespan=lifespan)


def load_template(filename: str) -> HTMLResponse:
    for path in (f"templates/{filename}", filename):
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return HTMLResponse(f.read())
    return HTMLResponse(f"<h3>Missing file: templates/{filename}</h3>", status_code=404)


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "alive"}


@app.get("/")
async def poly_dashboard():
    return load_template("index.html")


@app.get("/kalshi")
async def kalshi_dashboard():
    return load_template("kalshi.html")


@app.get("/api/state")
async def get_poly_state():
    return build_poly_payload()


@app.get("/api/kalshi/state")
async def get_kalshi_state():
    return build_kalshi_payload()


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
async def export_poly_csv():
    async with poly_lock:
        rows = list(poly_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in poly_demo["open_positions"]]
    return rows_to_csv_response(rows, "polymarket_5m_15m_shadow.csv", ["id", "entered_at", "asset", "tf", "type", "shares", "up_price", "dn_price", "fees_usdc", "cost_usdc", "status", "pnl", "slug"])


@app.get("/api/kalshi/export/demo.csv")
async def export_kalshi_csv():
    async with kalshi_lock:
        rows = list(kalshi_history) + [{**p, "status": "OPEN", "pnl": p.get("expected_pnl")} for p in kalshi_demo["open_positions"]]
    return rows_to_csv_response(rows, "kalshi_x_polymarket_shadow.csv", ["entered_at", "asset", "dir", "shares", "fees_usdc", "cost_usdc", "status", "pnl"])


@app.get("/api/export/polymarket.csv")
async def export_real_poly_csv(wallet: str, kind: str = "positions"):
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
async def update_poly_cfg(new_cfg: PolyConfig):
    global poly_cfg
    if new_cfg.live_trading_active and not ENV_LIVE_UNLOCKED:
        new_cfg.live_trading_active = False
    poly_cfg = new_cfg
    return {"status": "ok"}


@app.post("/api/kalshi/config")
async def update_kalshi_cfg(new_cfg: KalshiArbConfig):
    global kalshi_cfg
    kalshi_cfg = new_cfg
    log_kalshi(f"Config updated | Stake: ${kalshi_cfg.stake_per_trade_usdc} | MinProfit: {kalshi_cfg.min_net_profit_pct}%")
    return {"status": "ok"}


@app.post("/api/demo/reset")
async def reset_poly(starting_balance: float = 100.0):
    async with poly_lock:
        poly_demo.update(new_wallet(starting_balance))
        poly_active_slugs.clear()
        poly_cooldown.clear()
        poly_history.clear()
    return {"status": "ok"}


@app.post("/api/kalshi/reset")
async def reset_kalshi(starting_balance: float = 100.0):
    async with kalshi_lock:
        kalshi_demo.update(new_wallet(starting_balance))
        kalshi_active_pairs.clear()
        kalshi_cooldown.clear()
        kalshi_history.clear()
    log_kalshi(f"Kalshi x Poly wallet reset to ${starting_balance:.2f}")
    return {"status": "ok"}


@app.post("/api/test/{slug}")
async def test_poly(slug: str):
    m = next((x for x in latest_poly_markets if x["slug"] == slug), None)
    if m:
        asyncio.create_task(enter_poly_shadow(m))
    return {"status": "ok" if m else "error"}


@app.post("/api/kalshi/test/{asset}")
async def test_kalshi(asset: str):
    p = next((x for x in latest_kalshi_pairs if x["asset"] == asset.upper()), None)
    if p:
        asyncio.create_task(enter_kalshi_poly_shadow(p))
    return {"status": "ok" if p else "error"}


@app.websocket("/ws")
async def ws_poly(websocket: WebSocket):
    await websocket.accept()
    poly_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_poly_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in poly_ws_clients:
            poly_ws_clients.remove(websocket)


@app.websocket("/ws/kalshi")
async def ws_kalshi(websocket: WebSocket):
    await websocket.accept()
    kalshi_ws_clients.append(websocket)
    try:
        await websocket.send_json(build_kalshi_payload())
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in kalshi_ws_clients:
            kalshi_ws_clients.remove(websocket)
