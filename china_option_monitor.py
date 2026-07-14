#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""中国市场期权异常净增仓监控。

公开数据主链：
1. 东方财富 futsseapi：中金所、上期所、能源中心、大商所、郑商所、广期所。
2. 上交所/深交所当日合约表 + 新浪逐合约行情：ETF 期权。
3. 新浪现货/期货行情：精确标的价格；缺失时用同执行价看涨看跌平价估算。

监控只识别“异常净增仓”，不能仅凭 OI 判断主动买卖方或方向。
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time as dtime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from typing import Any, Iterable, Sequence

import pandas as pd
import requests

try:
    import akshare as ak
except ImportError:  # pragma: no cover - startup guard
    print("请先运行: python -m pip install -r requirements.txt")
    raise SystemExit(2)


def configure_console() -> None:
    """让 Windows 终端可安全输出中文和符号。"""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure:
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except (AttributeError, ValueError):
                pass


configure_console()

BEIJING_TZ = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "option_monitor_state.json"
ALERT_LOG_FILE = BASE_DIR / "option_alerts.csv"

# ----------------------- 可调配置 -----------------------
POLL_INTERVAL_SECONDS = 60
WINDOW_SECONDS = 300
MAX_WINDOW_SECONDS = 900
MIN_DTE = 3
MAX_DTE = 120
TRACK_MIN_MONEYNESS = -0.02  # 为刚跨入虚值的合约提前保留基线
MIN_OTM = 0.0025      # 至少虚值 0.25%
DEEP_OTM = 0.12       # 12% 以上仅报高等级
MAX_OTM = 0.20        # 超过 20% 暂不监测
MIN_OPENING_SHARE = 0.25
ALERT_COOLDOWN_SECONDS = 30 * 60
MAX_QUOTE_AGE_SECONDS = 20 * 60
ENABLE_DESKTOP_NOTIFY = True
ABSOLUTE_OI_FLOORS = {"etf": 200.0, "index": 20.0, "commodity": 10.0}
# -------------------------------------------------------

HTTP_TIMEOUT = (4, 12)
MAX_WORKERS = 8
STATE_VERSION = 2
SINA_HEADERS = {
    "Referer": "https://stock.finance.sina.com.cn/",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}
FUTURES_SINA_HEADERS = {
    "Referer": "https://vip.stock.finance.sina.com.cn/",
    "User-Agent": SINA_HEADERS["User-Agent"],
}
EASTMONEY_HEADERS = {
    "Referer": "https://quote.eastmoney.com/center/qqsc.html",
    "User-Agent": SINA_HEADERS["User-Agent"],
}

FUTURES_MARKETS = {
    140: "DCE",
    141: "CZCE",
    151: "SHFE",
    163: "INE",
    221: "CFFEX",
    226: "GFEX",
}
INDEX_UNDERLYINGS = {
    "HO": "000016",
    "IO": "000300",
    "MO": "000852",
}

HYPHEN_OPTION_RE = re.compile(
    r"^([A-Z]+)(\d{3,4})-([CP])-(\d+(?:\.\d+)?)$", re.IGNORECASE
)
COMPACT_OPTION_RE = re.compile(
    r"^([A-Z]+?)(\d{3,4})([CP])(\d+(?:\.\d+)?)$", re.IGNORECASE
)
SINA_OPTION_RE = re.compile(r'var hq_str_CON_OP_(\d+)="([^"]*)"')
SINA_QUOTE_RE = re.compile(r'var hq_str_([A-Za-z0-9_]+)="([^"]*)"')

_ETF_UNIVERSE_CACHE: tuple[float, list[dict[str, Any]]] | None = None
_NOTIFY_WARNING_SHOWN = False


def to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def positive_number(*values: Any) -> float | None:
    for value in values:
        number = to_float(value)
        if number is not None and number > 0:
            return number
    return None


def chunks(values: Sequence[Any], size: int) -> Iterable[Sequence[Any]]:
    for index in range(0, len(values), size):
        yield values[index : index + size]


def percentile(values: Sequence[float], quantile: float) -> float | None:
    clean = sorted(float(item) for item in values if math.isfinite(float(item)))
    if not clean:
        return None
    position = (len(clean) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return clean[lower]
    weight = position - lower
    return clean[lower] * (1 - weight) + clean[upper] * weight


def next_weekday(value: date) -> date:
    result = value
    while result.weekday() >= 5:
        result += timedelta(days=1)
    return result


def logical_trade_context(now: datetime) -> tuple[str, str]:
    """返回逻辑交易日和短窗口时段，避免跨休市段计算差分。"""
    current = now.astimezone(BEIJING_TZ)
    clock = current.time()
    # 周五夜盘可延续至周六凌晨；周六夜间、周日和周一凌晨没有常规夜盘。
    if current.weekday() == 6 or (current.weekday() == 0 and clock <= dtime(2, 35)):
        trade_day = current.date().isoformat()
        return trade_day, f"closed-{trade_day}"
    if current.weekday() == 5 and clock > dtime(2, 35):
        trade_day = current.date().isoformat()
        return trade_day, f"closed-{trade_day}"
    if clock >= dtime(20, 55):
        trade_day = next_weekday(current.date() + timedelta(days=1))
        return trade_day.isoformat(), f"night-{trade_day.isoformat()}"
    if clock <= dtime(2, 35):
        trade_day = next_weekday(current.date())
        return trade_day.isoformat(), f"night-{trade_day.isoformat()}"
    trade_day = current.date().isoformat()
    # 金融期权在商品期货 10:15-10:30 休市期间仍交易，保持上午连续扫描。
    if dtime(8, 55) <= clock <= dtime(11, 35):
        return trade_day, f"day-am-{trade_day}"
    if dtime(12, 55) <= clock <= dtime(15, 15):
        return trade_day, f"day-pm-{trade_day}"
    return trade_day, f"closed-{trade_day}"


def is_monitoring_time(now: datetime) -> bool:
    return not logical_trade_context(now)[1].startswith("closed-")


def is_etf_trading_time(now: datetime) -> bool:
    current = now.astimezone(BEIJING_TZ)
    if current.weekday() >= 5:
        return False
    clock = current.time()
    return dtime(9, 25) <= clock <= dtime(11, 35) or dtime(12, 55) <= clock <= dtime(15, 5)


def parse_future_option_code(code: str, name: str = "") -> dict[str, str] | None:
    normalized = str(code).strip().upper()
    match = HYPHEN_OPTION_RE.match(normalized) or COMPACT_OPTION_RE.match(normalized)
    if match:
        product, month, side, _strike = match.groups()
    else:
        # 大商所/郑商所另有月均、系列期权，例如 c2609msc2320、SR611MSP4900。
        product_match = re.match(r"^([A-Z]+?)(?=\d)", normalized)
        month_match = re.search(r"(\d{3,4})", normalized)
        side_match = re.search(r"([CP])-?(\d+(?:\.\d+)?)$", normalized)
        if not product_match or not month_match or not side_match:
            return None
        product = product_match.group(1)
        month = month_match.group(1)
        side = side_match.group(1)
    if "购" in name:
        side = "C"
    elif "沽" in name:
        side = "P"
    return {
        "product": product.upper(),
        "underlying_code": f"{product}{month}".upper(),
        "option_type": "CALL" if side.upper() == "C" else "PUT",
    }


def _fetch_future_market(market_id: int) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    exchange = FUTURES_MARKETS[market_id]
    params = {
        "orderBy": "zdf",
        "sort": "desc",
        "pageSize": "20000",
        "pageIndex": "0",
        "field": "dm,sc,name,p,zsjd,zde,zdf,vol,cje,ccl,xqj,syr,rz,zjsj,o,bddqj,dqr,utime,spsj,zccl",
    }
    last_error = "unknown error"
    for scheme in ("https", "http"):
        url = f"{scheme}://futsseapi.eastmoney.com/list/option/{market_id}"
        for attempt in range(2 if scheme == "https" else 1):
            try:
                response = requests.get(
                    url,
                    params=params,
                    headers=EASTMONEY_HEADERS,
                    timeout=HTTP_TIMEOUT,
                )
                response.raise_for_status()
                payload = response.json()
                raw_rows = payload.get("list") or []
                rows: list[dict[str, Any]] = []
                for raw in raw_rows:
                    raw_code = str(raw.get("dm", "")).strip()
                    raw_name = str(raw.get("name") or raw_code)
                    parsed = parse_future_option_code(raw_code, raw_name)
                    oi = to_float(raw.get("ccl"))
                    volume = to_float(raw.get("vol"))
                    strike = to_float(raw.get("xqj"))
                    if not parsed or oi is None or volume is None or strike is None:
                        continue
                    asset_class = "index" if parsed["product"] in INDEX_UNDERLYINGS else "commodity"
                    rows.append(
                        {
                            "code": raw_code,
                            "state_key": f"{market_id}:{raw_code}",
                            "name": raw_name,
                            "exchange": exchange,
                            "asset_class": asset_class,
                            "product": parsed["product"],
                            "underlying_code": parsed["underlying_code"],
                            "expiry_group": str(raw.get("dqr") or parsed["underlying_code"]),
                            "option_type": parsed["option_type"],
                            "strike": strike,
                            "days_left": to_float(raw.get("syr")),
                            "last": to_float(raw.get("p")),
                            "open_interest": oi,
                            "volume": volume,
                            "amount": to_float(raw.get("cje")),
                            "daily_oi_change": to_float(raw.get("rz")),
                            "previous_day_oi": to_float(raw.get("zccl")),
                            "vendor_underlying_price": to_float(raw.get("bddqj")),
                            "expiry": raw.get("dqr"),
                            "quote_epoch": to_float(raw.get("utime")),
                            "settlement_time": raw.get("spsj"),
                            "source": f"eastmoney_{exchange.lower()}",
                        }
                    )
                total = int(payload.get("total") or len(raw_rows))
                if total and not rows:
                    raise RuntimeError(f"returned total={total} but no valid rows")
                return rows, {
                    "source": exchange,
                    "rows": len(rows),
                    "expected": total,
                    "transport": scheme,
                    "error": None,
                }
            except Exception as exc:  # noqa: BLE001 - public source isolation
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt == 0 and scheme == "https":
                    time.sleep(0.4)
    return [], {"source": exchange, "rows": 0, "expected": None, "transport": None, "error": last_error}


def fetch_futures_option_quotes() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    health: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as executor:
        futures = {executor.submit(_fetch_future_market, market): market for market in FUTURES_MARKETS}
        for future in as_completed(futures):
            market_rows, item_health = future.result()
            rows.extend(market_rows)
            health.append(item_health)
    return rows, sorted(health, key=lambda item: item["source"])


def _code_string(value: Any) -> str:
    text = str(value).strip()
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    return text


def _underlying_from_label(value: Any) -> str | None:
    match = re.search(r"\((\d{6})\)", str(value))
    return match.group(1) if match else None


def _normalize_sse_universe(frame: pd.DataFrame, trade_day: date) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw in frame.to_dict("records"):
        underlying = _underlying_from_label(raw.get("标的券名称及代码"))
        expiry = pd.to_datetime(raw.get("到期日"), errors="coerce")
        start_date = pd.to_datetime(raw.get("开始日期"), errors="coerce")
        strike = to_float(raw.get("行权价"))
        if not underlying or pd.isna(expiry) or strike is None:
            continue
        if not pd.isna(start_date) and start_date.date() > trade_day:
            continue
        rows.append(
            {
                "code": _code_string(raw.get("合约编码")),
                "name": str(raw.get("合约简称") or raw.get("合约交易代码")),
                "exchange": "SSE",
                "asset_class": "etf",
                "product": underlying,
                "underlying_code": underlying,
                "expiry_group": f"{underlying}-{expiry.date().isoformat()}",
                "option_type": "CALL" if str(raw.get("类型")) == "认购" else "PUT",
                "strike": strike,
                "expiry": expiry.date().isoformat(),
                "days_left": max((expiry.date() - trade_day).days, 0),
            }
        )
    return rows


def _normalize_szse_universe(frame: pd.DataFrame, trade_day: date) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw in frame.to_dict("records"):
        underlying = _underlying_from_label(raw.get("标的证券简称(代码)"))
        expiry = pd.to_datetime(raw.get("到期日"), errors="coerce")
        strike = to_float(raw.get("行权价"))
        if not underlying or pd.isna(expiry) or strike is None:
            continue
        rows.append(
            {
                "code": _code_string(raw.get("合约编码")),
                "name": str(raw.get("合约简称") or raw.get("合约代码")),
                "exchange": "SZSE",
                "asset_class": "etf",
                "product": underlying,
                "underlying_code": underlying,
                "expiry_group": f"{underlying}-{expiry.date().isoformat()}",
                "option_type": "CALL" if str(raw.get("合约类型")) == "认购" else "PUT",
                "strike": strike,
                "expiry": expiry.date().isoformat(),
                "days_left": max((expiry.date() - trade_day).days, 0),
            }
        )
    return rows


def _fetch_szse_contract_table() -> pd.DataFrame:
    """直连深交所 XLSX；规避部分 AkShare 版本使用的旧域名。"""
    url = "https://www.szse.cn/api/report/ShowReport"
    params = {"SHOWTYPE": "xlsx", "CATALOGID": "option_drhy", "TABKEY": "tab1"}
    headers = {
        "Referer": "https://www.szse.cn/option/quotation/contract/daycontract/index.html",
        "User-Agent": SINA_HEADERS["User-Agent"],
    }
    last_error: Exception | None = None
    for trust_env in (True, False):
        session = requests.Session()
        session.trust_env = trust_env
        try:
            response = session.get(url, params=params, headers=headers, timeout=HTTP_TIMEOUT)
            response.raise_for_status()
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                return pd.read_excel(BytesIO(response.content))
        except Exception as exc:  # noqa: BLE001
            last_error = exc
    raise RuntimeError(f"SZSE contract table failed: {last_error}")


def fetch_etf_universe(trade_day: date, force: bool = False) -> tuple[list[dict[str, Any]], list[str]]:
    global _ETF_UNIVERSE_CACHE
    now_epoch = time.time()
    if not force and _ETF_UNIVERSE_CACHE and now_epoch - _ETF_UNIVERSE_CACHE[0] < 30 * 60:
        return _ETF_UNIVERSE_CACHE[1], []

    frames: dict[str, pd.DataFrame] = {}
    errors: list[str] = []
    calls = {"SSE": ak.option_current_day_sse, "SZSE": _fetch_szse_contract_table}
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {executor.submit(func): name for name, func in calls.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                frames[name] = future.result()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{name}: {type(exc).__name__}: {exc}")

    universe: list[dict[str, Any]] = []
    if "SSE" in frames:
        universe.extend(_normalize_sse_universe(frames["SSE"], trade_day))
    if "SZSE" in frames:
        universe.extend(_normalize_szse_universe(frames["SZSE"], trade_day))
    # 只有沪深两边都成功时才缓存，避免单边失败被静默缓存成“全市场”。
    if universe and "SSE" in frames and "SZSE" in frames and not errors:
        _ETF_UNIVERSE_CACHE = (now_epoch, universe)
    return universe, errors


def _fetch_sina_etf_batch(
    contracts: Sequence[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str | None]:
    metadata = {item["code"]: item for item in contracts}
    query = ",".join(f"CON_OP_{code}" for code in metadata)
    try:
        response = None
        for attempt in range(2):
            try:
                response = requests.get(
                    f"https://hq.sinajs.cn/list={query}",
                    headers=SINA_HEADERS,
                    timeout=HTTP_TIMEOUT,
                )
                response.raise_for_status()
                break
            except Exception:
                if attempt:
                    raise
                time.sleep(0.4)
        assert response is not None
        text = response.content.decode("gbk", "replace")
        rows: list[dict[str, Any]] = []
        for match in SINA_OPTION_RE.finditer(text):
            code, payload = match.groups()
            base = metadata.get(code)
            values = payload.split(",")
            if not base or len(values) < 43:
                continue
            oi = to_float(values[5])
            volume = to_float(values[41])
            if oi is None or volume is None:
                continue
            quote_time = values[32] if len(values) > 32 else None
            quote_epoch = None
            if quote_time:
                try:
                    quote_epoch = datetime.fromisoformat(quote_time).replace(tzinfo=BEIJING_TZ).timestamp()
                except ValueError:
                    pass
            row = dict(base)
            row.update(
                {
                    "last": to_float(values[2]),
                    "bid": to_float(values[1]),
                    "ask": to_float(values[3]),
                    "open_interest": oi,
                    "volume": to_float(values[41]),
                    "amount": to_float(values[42]),
                    "daily_oi_change": None,
                    "source_time": quote_time,
                    "quote_epoch": quote_epoch,
                    "adjusted": values[43] if len(values) > 43 else None,
                    "source": "sina_etf_option",
                }
            )
            rows.append(row)
        return rows, None
    except Exception as exc:  # noqa: BLE001
        return [], f"{type(exc).__name__}: {exc}"


def fetch_etf_option_quotes(trade_day: date) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    universe, universe_errors = fetch_etf_universe(trade_day)
    if not universe:
        return [], {
            "source": "ETF",
            "rows": 0,
            "expected": 0,
            "transport": "sina",
            "error": "; ".join(universe_errors) or "empty contract universe",
        }

    rows: list[dict[str, Any]] = []
    batch_errors: list[str] = []
    batches = list(chunks(universe, 200))
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [executor.submit(_fetch_sina_etf_batch, batch) for batch in batches]
        for future in as_completed(futures):
            batch_rows, error = future.result()
            rows.extend(batch_rows)
            if error:
                batch_errors.append(error)
    errors = universe_errors + batch_errors
    return rows, {
        "source": "ETF",
        "rows": len(rows),
        "expected": len(universe),
        "transport": "sina",
        "error": "; ".join(errors[:3]) if errors else None,
    }


def _sina_text(query: str, headers: dict[str, str]) -> str:
    response = requests.get(
        f"https://hq.sinajs.cn/list={query}",
        headers=headers,
        timeout=HTTP_TIMEOUT,
    )
    response.raise_for_status()
    return response.content.decode("gbk", "replace")


def fetch_index_and_etf_spots(etf_codes: Sequence[str]) -> dict[str, float]:
    symbols = ["s_sh000016", "s_sh000300", "s_sh000852"]
    symbols.extend(("sh" if code.startswith(("5", "6")) else "sz") + code for code in sorted(set(etf_codes)))
    try:
        text = _sina_text(",".join(symbols), FUTURES_SINA_HEADERS)
    except Exception:
        return {}
    result: dict[str, float] = {}
    for match in SINA_QUOTE_RE.finditer(text):
        symbol, payload = match.groups()
        values = payload.split(",")
        if symbol.startswith("s_sh") and len(values) > 1:
            price = positive_number(values[1])
            code = symbol.removeprefix("s_sh")
        elif symbol.startswith(("sh", "sz")) and len(values) > 3:
            price = positive_number(values[3], values[2])
            code = symbol[2:]
        else:
            continue
        if price is not None:
            result[code] = price
    return result


def _fetch_futures_spot_batch(codes: Sequence[str]) -> tuple[dict[str, float], str | None]:
    query = ",".join(f"nf_{code}" for code in codes)
    try:
        text = _sina_text(query, FUTURES_SINA_HEADERS)
        result: dict[str, float] = {}
        for match in SINA_QUOTE_RE.finditer(text):
            symbol, payload = match.groups()
            if not symbol.startswith("nf_"):
                continue
            values = payload.split(",")
            if len(values) < 11:
                continue
            bid = positive_number(values[6])
            ask = positive_number(values[7])
            midpoint = (bid + ask) / 2 if bid is not None and ask is not None else None
            price = positive_number(values[8], midpoint, bid, ask, values[10])
            if price is not None:
                result[symbol.removeprefix("nf_").upper()] = price
        return result, None
    except Exception as exc:  # noqa: BLE001
        return {}, f"{type(exc).__name__}: {exc}"


def fetch_futures_spots(codes: Sequence[str]) -> tuple[dict[str, float], list[str]]:
    result: dict[str, float] = {}
    errors: list[str] = []
    batches = list(chunks(sorted(set(codes)), 60))
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(_fetch_futures_spot_batch, batch) for batch in batches]
        for future in as_completed(futures):
            batch_result, error = future.result()
            result.update(batch_result)
            if error:
                errors.append(error)
    return result, errors


def parity_spot_estimates(rows: Sequence[dict[str, Any]]) -> dict[str, float]:
    pairs: dict[tuple[str, float], dict[str, float]] = {}
    for row in rows:
        if row.get("asset_class") != "commodity":
            continue
        last = positive_number(row.get("last"))
        strike = positive_number(row.get("strike"))
        if last is None or strike is None:
            continue
        pair = pairs.setdefault((str(row["underlying_code"]), strike), {})
        pair[str(row["option_type"])] = last
    estimates: dict[str, list[float]] = {}
    for (underlying, strike), pair in pairs.items():
        if "CALL" not in pair or "PUT" not in pair:
            continue
        estimate = strike + pair["CALL"] - pair["PUT"]
        if 0.5 * strike <= estimate <= 1.5 * strike:
            estimates.setdefault(underlying, []).append(estimate)
    return {
        underlying: float(percentile(values, 0.5))
        for underlying, values in estimates.items()
        if values
    }


def attach_underlying_prices(rows: list[dict[str, Any]]) -> dict[str, int]:
    etf_codes = [str(row["underlying_code"]) for row in rows if row.get("asset_class") == "etf"]
    cash_spots = fetch_index_and_etf_spots(etf_codes)
    commodity_codes = [
        str(row["underlying_code"])
        for row in rows
        if row.get("asset_class") == "commodity"
        and positive_number(row.get("vendor_underlying_price")) is None
    ]
    futures_spots, futures_errors = fetch_futures_spots(commodity_codes) if commodity_codes else ({}, [])
    parity_spots = parity_spot_estimates(rows)

    exact = parity = missing = 0
    for row in rows:
        asset_class = row.get("asset_class")
        vendor_spot = positive_number(row.get("vendor_underlying_price"))
        if vendor_spot is not None:
            spot = vendor_spot
            source = "eastmoney_underlying"
        elif asset_class == "index":
            code = INDEX_UNDERLYINGS.get(str(row.get("product")))
            spot = cash_spots.get(code or "")
            source = "sina_index"
        elif asset_class == "etf":
            spot = cash_spots.get(str(row.get("underlying_code")))
            source = "sina_etf"
        else:
            underlying = str(row.get("underlying_code"))
            spot = futures_spots.get(underlying)
            source = "sina_exact_future"
            if spot is None:
                spot = parity_spots.get(underlying)
                source = "call_put_parity"
        row["underlying_price"] = spot
        row["spot_source"] = source if spot is not None else None
        if spot is None:
            missing += 1
        elif source == "call_put_parity":
            parity += 1
        else:
            exact += 1
    return {"exact_rows": exact, "parity_rows": parity, "missing_rows": missing, "spot_errors": len(futures_errors)}


def empty_state() -> dict[str, Any]:
    return {"version": STATE_VERSION, "updated_at": None, "contracts": {}}


def load_state(path: Path = STATE_FILE) -> dict[str, Any]:
    if not path.exists():
        return empty_state()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("version") != STATE_VERSION or not isinstance(data.get("contracts"), dict):
            raise ValueError("state version mismatch")
        return data
    except Exception as exc:  # noqa: BLE001
        print(f"[WARN] 状态文件不可读，将重新建基线: {type(exc).__name__}: {exc}")
        return empty_state()


def save_state(state: dict[str, Any], path: Path = STATE_FILE) -> None:
    state["updated_at"] = datetime.now(BEIJING_TZ).isoformat(timespec="seconds")
    temp_path = path.with_suffix(path.suffix + ".tmp")
    temp_path.write_text(
        json.dumps(state, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(temp_path, path)


def option_moneyness(option_type: str, strike: float, spot: float) -> float | None:
    if strike <= 0 or spot <= 0:
        return None
    if option_type == "CALL":
        return strike / spot - 1
    if option_type == "PUT":
        return 1 - strike / spot
    return None


def _find_baseline(
    samples: Sequence[Sequence[Any]],
    now_epoch: float,
    trade_day: str,
    session_id: str,
) -> Sequence[Any] | None:
    candidates = [
        sample
        for sample in samples
        if len(sample) >= 5
        and sample[1] == trade_day
        and sample[2] == session_id
        and WINDOW_SECONDS <= now_epoch - float(sample[0]) <= MAX_WINDOW_SECONDS
    ]
    return max(candidates, key=lambda item: float(item[0])) if candidates else None


def _append_sample(
    entry: dict[str, Any],
    sample: list[Any],
    sample_epoch: float,
    local_now_epoch: float,
) -> None:
    samples = entry.setdefault("samples", [])
    samples.append(sample)
    entry["samples"] = [item for item in samples if sample_epoch - float(item[0]) <= 30 * 60][-20:]
    entry["updated_at"] = local_now_epoch


def build_window_metrics(
    rows: Sequence[dict[str, Any]],
    state: dict[str, Any],
    now: datetime,
    trade_day: str,
    session_id: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    contracts = state.setdefault("contracts", {})
    now_epoch = now.timestamp()
    metrics: list[dict[str, Any]] = []
    eligible = fresh_eligible = seeded = volume_resets = stale_quotes = duplicate_quotes = 0

    for row in rows:
        dte = to_float(row.get("days_left"))
        strike = to_float(row.get("strike"))
        spot = to_float(row.get("underlying_price"))
        oi = to_float(row.get("open_interest"))
        volume = to_float(row.get("volume"))
        if None in (dte, strike, spot, oi, volume):
            continue
        if not MIN_DTE <= dte <= MAX_DTE:
            continue
        moneyness = option_moneyness(str(row.get("option_type")), strike, spot)
        if moneyness is None or not TRACK_MIN_MONEYNESS <= moneyness <= MAX_OTM:
            continue

        is_currently_otm = moneyness >= MIN_OTM
        if is_currently_otm:
            eligible += 1
        code = str(row["code"])
        state_key = str(row.get("state_key") or code)
        quote_epoch = to_float(row.get("quote_epoch"))
        if quote_epoch is not None:
            quote_age = now_epoch - quote_epoch
            if quote_age > MAX_QUOTE_AGE_SECONDS or quote_age < -5 * 60:
                stale_quotes += 1
                continue
        if is_currently_otm:
            fresh_eligible += 1
        sample_epoch = quote_epoch if quote_epoch is not None else now_epoch
        entry = contracts.setdefault(state_key, {"samples": [], "deltas": [], "cold_hits": 0})
        samples = entry.get("samples", [])
        last_same_session = next(
            (item for item in reversed(samples) if len(item) >= 5 and item[1] == trade_day and item[2] == session_id),
            None,
        )
        if last_same_session is not None and sample_epoch <= float(last_same_session[0]):
            entry["updated_at"] = now_epoch
            duplicate_quotes += 1
            continue
        baseline = _find_baseline(samples, sample_epoch, trade_day, session_id)
        sample = [sample_epoch, trade_day, session_id, oi, volume]
        _append_sample(entry, sample, sample_epoch, now_epoch)
        if entry.get("last_alert_trade_date") == trade_day:
            prior_low = to_float(entry.get("post_alert_min_oi"))
            entry["post_alert_min_oi"] = min(prior_low, oi) if prior_low is not None else oi
        if baseline is None:
            if is_currently_otm:
                seeded += 1
            continue
        if not is_currently_otm:
            continue

        delta_oi = oi - float(baseline[3])
        delta_volume = volume - float(baseline[4])
        if delta_volume < 0:
            entry["samples"] = [sample]
            entry["cold_hits"] = 0
            volume_resets += 1
            continue
        metric = dict(row)
        metric.update(
            {
                "trade_date": trade_day,
                "session_id": session_id,
                "window_seconds": int(sample_epoch - float(baseline[0])),
                "previous_oi": float(baseline[3]),
                "delta_oi": delta_oi,
                "delta_volume": delta_volume,
                "moneyness": moneyness,
                "state_entry": entry,
            }
        )
        metrics.append(metric)

    cutoff = now_epoch - 3 * 86400
    stale = [code for code, entry in contracts.items() if float(entry.get("updated_at", 0)) < cutoff]
    for code in stale:
        contracts.pop(code, None)
    return metrics, {
        "eligible": eligible,
        "fresh_eligible": fresh_eligible,
        "seeded": seeded,
        "volume_resets": volume_resets,
        "stale_quotes": stale_quotes,
        "duplicate_quotes": duplicate_quotes,
        "stale_pruned": len(stale),
    }


def _metric_group(metric: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(metric.get("asset_class")),
        str(metric.get("product")),
        str(metric.get("expiry_group")),
        str(metric.get("option_type")),
    )


def should_emit_alert(
    entry: dict[str, Any],
    severity: str,
    current_oi: float,
    delta_oi: float,
    floor: float,
    trade_day: str,
    now_epoch: float,
) -> bool:
    last_day = entry.get("last_alert_trade_date")
    last_ts = to_float(entry.get("last_alert_ts"))
    last_severity = str(entry.get("last_severity") or "")
    rank = {"": 0, "NORMAL": 1, "HIGH": 2}
    if last_day == trade_day and last_ts is not None:
        elapsed = now_epoch - last_ts
        if elapsed < ALERT_COOLDOWN_SECONDS:
            if rank.get(severity, 0) <= rank.get(last_severity, 0):
                return False
        else:
            local_low = to_float(entry.get("post_alert_min_oi"))
            if local_low is not None and current_oi - local_low < floor:
                return False
    entry.update(
        {
            "last_alert_trade_date": trade_day,
            "last_alert_ts": now_epoch,
            "last_alert_oi": current_oi,
            "last_alert_delta": delta_oi,
            "last_severity": severity,
            "post_alert_min_oi": current_oi,
        }
    )
    return True


def classify_anomalies(metrics: Sequence[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    peer_map: dict[tuple[str, str, str, str], list[float]] = {}
    for metric in metrics:
        delta_oi = float(metric["delta_oi"])
        delta_volume = float(metric["delta_volume"])
        baseline_valid = delta_oi >= 0 and delta_volume >= 0 and delta_oi <= 1.05 * delta_volume
        if baseline_valid:
            peer_map.setdefault(_metric_group(metric), []).append(delta_oi)

    alerts: list[dict[str, Any]] = []
    now_epoch = now.timestamp()
    for metric in metrics:
        entry = metric["state_entry"]
        asset_class = str(metric["asset_class"])
        floor = ABSOLUTE_OI_FLOORS[asset_class]
        delta_oi = float(metric["delta_oi"])
        delta_volume = float(metric["delta_volume"])
        previous_oi = float(metric["previous_oi"])
        current_oi = float(metric["open_interest"])
        moneyness = float(metric["moneyness"])
        opening_share = delta_oi / delta_volume if delta_volume > 0 else 0.0
        growth = delta_oi / max(previous_oi, floor)
        baseline_valid = delta_oi >= 0 and delta_volume >= 0 and delta_oi <= 1.05 * delta_volume
        valid = baseline_valid and delta_oi > 0 and delta_volume > 0

        if entry.get("last_alert_trade_date") == metric.get("trade_date"):
            prior_low = to_float(entry.get("post_alert_min_oi"))
            entry["post_alert_min_oi"] = min(prior_low, current_oi) if prior_low is not None else current_oi

        history = [float(value) for value in entry.get("deltas", []) if to_float(value) is not None]
        peers = peer_map.get(_metric_group(metric), [])
        hist_p97 = percentile(history, 0.97) if len(history) >= 20 else None
        peer_p90 = percentile(peers, 0.90) if len(peers) >= 8 else None
        warm = hist_p97 is not None and peer_p90 is not None

        candidate = high = extreme = False
        threshold = floor
        if valid and opening_share >= MIN_OPENING_SHARE and delta_oi >= floor:
            if warm:
                threshold = max(floor, hist_p97 or floor, peer_p90 or floor)
                candidate = delta_oi >= threshold and (growth >= 0.05 or delta_oi >= 2 * floor)
                high = candidate and (
                    delta_oi >= 2 * threshold
                    or (opening_share >= 0.50 and (growth >= 0.20 or delta_oi >= 3 * floor))
                )
            else:
                peer_p98 = percentile(peers, 0.98) if len(peers) >= 8 else None
                peer_p99 = percentile(peers, 0.99) if len(peers) >= 8 else None
                threshold = max(2 * floor, peer_p98 or 0.0)
                candidate = (
                    delta_oi >= threshold
                    and opening_share >= 0.35
                    and (growth >= 0.15 or delta_oi >= 3 * floor)
                )
                extreme_threshold = max(3 * floor, peer_p99 or 5 * floor)
                extreme = (
                    delta_oi >= extreme_threshold
                    and opening_share >= 0.50
                    and (growth >= 0.30 or delta_oi >= 6 * floor)
                )
                high = extreme or (
                    candidate and delta_oi >= 2 * threshold and opening_share >= 0.50
                )

        last_candidate = to_float(entry.get("last_candidate_ts"))
        if candidate:
            if last_candidate is not None and now_epoch - last_candidate <= MAX_WINDOW_SECONDS:
                entry["cold_hits"] = int(entry.get("cold_hits", 0)) + 1
            else:
                entry["cold_hits"] = 1
            entry["last_candidate_ts"] = now_epoch
        else:
            entry["cold_hits"] = 0

        confirmed = candidate and (warm or extreme or int(entry.get("cold_hits", 0)) >= 2)
        if moneyness > DEEP_OTM and not high:
            confirmed = False

        if baseline_valid:
            entry["deltas"] = (history + [max(delta_oi, 0.0)])[-100:]

        if not confirmed:
            continue
        severity = "HIGH" if high else "NORMAL"
        if not should_emit_alert(
            entry,
            severity,
            current_oi,
            delta_oi,
            floor,
            str(metric["trade_date"]),
            now_epoch,
        ):
            continue

        ratio = delta_oi / max(threshold, 1.0)
        score = min(99.0, 70 + min(15, max(ratio - 1, 0) * 10) + min(8, opening_share * 10) + (6 if high else 0))
        if high:
            score = max(score, 85.0)
        alerts.append(
            {
                "timestamp": now.astimezone(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S"),
                "trade_date": metric["trade_date"],
                "severity": severity,
                "score": round(score, 1),
                "code": metric["code"],
                "name": metric["name"],
                "exchange": metric["exchange"],
                "asset_class": asset_class,
                "product": metric["product"],
                "option_type": metric["option_type"],
                "strike": metric["strike"],
                "underlying_price": metric["underlying_price"],
                "moneyness_pct": round(moneyness * 100, 2),
                "open_interest": int(current_oi),
                "delta_oi": int(delta_oi),
                "delta_volume": int(delta_volume),
                "opening_share_pct": round(opening_share * 100, 1),
                "oi_growth_pct": round(growth * 100, 1),
                "window_seconds": metric["window_seconds"],
                "daily_oi_change": metric.get("daily_oi_change"),
                "last": metric.get("last"),
                "spot_source": metric.get("spot_source"),
                "source": metric.get("source"),
                "reason": f"{metric['window_seconds']//60}分钟净增仓{int(delta_oi)}手，占区间成交{opening_share:.0%}",
            }
        )
    return sorted(alerts, key=lambda item: (item["severity"] == "HIGH", item["score"], item["delta_oi"]), reverse=True)


def append_alert_log(alerts: Sequence[dict[str, Any]], path: Path = ALERT_LOG_FILE) -> None:
    if not alerts:
        return
    fieldnames = list(alerts[0].keys())
    exists = path.exists() and path.stat().st_size > 0
    with path.open("a", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerows(alerts)


def desktop_notify(alerts: Sequence[dict[str, Any]], enabled: bool = ENABLE_DESKTOP_NOTIFY) -> bool:
    global _NOTIFY_WARNING_SHOWN
    if not enabled or not alerts:
        return False
    top = alerts[0]
    title = f"期权异常净增仓：{len(alerts)}个事件（最高 {top['severity']}）"
    lines = [
        f"{item['name']}  ΔOI {item['delta_oi']}手  虚值{item['moneyness_pct']}%"
        for item in alerts[:3]
    ]
    if len(alerts) > 3:
        lines.append(f"另有 {len(alerts) - 3} 个，详见终端和CSV")
    message = "\n".join(lines)
    try:
        from windows_toasts import Toast, WindowsToaster

        toaster = WindowsToaster("China Option Monitor")
        toast = Toast()
        toast.text_fields = [title, message]
        toaster.show_toast(toast)
        return True
    except Exception as exc:  # noqa: BLE001 - notification is best effort
        if not _NOTIFY_WARNING_SHOWN:
            print(f"[WARN] Windows 通知不可用，继续使用终端提示: {type(exc).__name__}: {exc}")
            _NOTIFY_WARNING_SHOWN = True
        try:
            import winsound

            winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
        except Exception:
            pass
        return False


def print_health(health: Sequence[dict[str, Any]]) -> None:
    parts = []
    degraded = []
    for item in health:
        expected = item.get("expected")
        text = f"{item['source']} {item['rows']}"
        if expected is not None:
            text += f"/{expected}"
        parts.append(text)
        if item.get("error") or (expected and int(item["rows"]) < int(expected) * 0.95):
            degraded.append(f"{item['source']}: {item.get('error') or 'returned too few rows'}")
    print("  数据覆盖: " + " | ".join(parts))
    for warning in degraded:
        print(f"  [WARN] 覆盖降级: {warning}")


def print_alerts(alerts: Sequence[dict[str, Any]]) -> None:
    if not alerts:
        print("  本轮未发现达到确认条件的异常净增仓")
        return
    print("\n" + "=" * 96)
    print(f"[ALERT] 发现 {len(alerts)} 个期权异常净增仓事件")
    print("=" * 96)
    display = pd.DataFrame(alerts[:20])[
        [
            "severity",
            "name",
            "option_type",
            "strike",
            "underlying_price",
            "moneyness_pct",
            "delta_oi",
            "delta_volume",
            "opening_share_pct",
            "score",
        ]
    ].rename(
        columns={
            "severity": "等级",
            "name": "合约",
            "option_type": "方向",
            "strike": "行权价",
            "underlying_price": "标的价",
            "moneyness_pct": "虚值%",
            "delta_oi": "净增仓",
            "delta_volume": "区间成交",
            "opening_share_pct": "开仓占比%",
            "score": "分数",
        }
    )
    print(display.to_string(index=False))
    print("提示：OI 只能说明未平仓合约净增加，不能据此断定主动买入或行情方向。")
    print("=" * 96)


def run_cycle(
    state: dict[str, Any],
    *,
    now: datetime | None = None,
    include_etf: bool = True,
    notify_enabled: bool = ENABLE_DESKTOP_NOTIFY,
) -> bool:
    now = now or datetime.now(BEIJING_TZ)
    trade_day, session_id = logical_trade_context(now)
    print(f"\n[{now.strftime('%Y-%m-%d %H:%M:%S')}] 拉取期权全市场快照...")
    started = time.time()

    futures_rows, health = fetch_futures_option_quotes()
    rows = futures_rows
    if include_etf:
        etf_rows, etf_health = fetch_etf_option_quotes(now.astimezone(BEIJING_TZ).date())
        rows.extend(etf_rows)
        health.append(etf_health)
    print_health(health)
    if not rows:
        print("[ERROR] 所有数据源均无有效数据，本轮不写状态、不生成告警。")
        return False

    spot_stats = attach_underlying_prices(rows)
    print(
        "  标的映射: "
        f"精确 {spot_stats['exact_rows']} | 平价回退 {spot_stats['parity_rows']} | "
        f"缺失 {spot_stats['missing_rows']}"
    )
    metrics, metric_stats = build_window_metrics(rows, state, now, trade_day, session_id)
    alerts = classify_anomalies(metrics, now)
    try:
        append_alert_log(alerts)
    except Exception as exc:  # noqa: BLE001 - notification must still proceed
        print(f"  [WARN] 告警CSV写入失败: {type(exc).__name__}: {exc}")
    print(
        f"  OTM候选 {metric_stats['eligible']}（新鲜 {metric_stats['fresh_eligible']}） | "
        f"已形成约5分钟窗口 {len(metrics)} | "
        f"新基线 {metric_stats['seeded']} | 耗时 {time.time() - started:.1f}s"
    )
    if metrics and sum(1 for item in metrics if float(item["delta_volume"]) > 0) == 0 and is_monitoring_time(now):
        print("  [WARN] 本轮所有区间成交量均未变化：可能休市，也可能公开行情停更。")
    print_alerts(alerts)
    desktop_notify(alerts, notify_enabled)
    try:
        save_state(state)
    except Exception as exc:  # noqa: BLE001 - in-memory cooldown still works
        print(f"  [WARN] 状态保存失败，本进程继续运行: {type(exc).__name__}: {exc}")
    return True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="中国市场期权异常净增仓监控")
    parser.add_argument("--once", action="store_true", help="只拉取和分析一轮后退出")
    parser.add_argument("--interval", type=int, default=POLL_INTERVAL_SECONDS, help="轮询秒数，默认60")
    parser.add_argument("--no-notify", action="store_true", help="关闭 Windows 桌面通知")
    parser.add_argument("--reset-state", action="store_true", help="删除旧基线并重新冷启动")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.interval < 30:
        print("轮询间隔不能低于30秒，避免给公开接口造成过大压力。")
        return 2
    if args.reset_state and STATE_FILE.exists():
        STATE_FILE.unlink()
        print(f"已清除状态: {STATE_FILE}")
    state = load_state()
    print(
        "中国期权异常净增仓 Monitor v2\n"
        f"窗口≈{WINDOW_SECONDS // 60}分钟 | 轮询={args.interval}秒 | "
        f"OTM={MIN_OTM:.2%}~{MAX_OTM:.0%} | 状态={STATE_FILE.name}\n"
        "按 Ctrl+C 退出。首次启动只建立基线，约5分钟后开始判断。"
    )

    first = True
    try:
        while True:
            now = datetime.now(BEIJING_TZ)
            if first or args.once or is_monitoring_time(now):
                include_etf = args.once or is_etf_trading_time(now)
                succeeded = run_cycle(
                    state,
                    now=now,
                    include_etf=include_etf,
                    notify_enabled=not args.no_notify,
                )
                first = False
                if args.once:
                    return 0 if succeeded else 1
            else:
                print(f"[{now.strftime('%H:%M:%S')}] 非期权交易时段，等待下一轮...", end="\r")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n监控已停止。")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
