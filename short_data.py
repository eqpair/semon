#!/usr/bin/env python3
"""
short_data.py — Short 시스템의 데이터 기반층 (대차현황 MASTER, 1차: KRX 공매도)

저장 위치: data/short/
  trade/YYYY.parquet    종목별 공매도 거래 (long: date, ticker, mkt, short_vol, short_val, vol, val)
                        vol·val = 그날 전체 거래량·거래대금 (KRX 공매도 화면의 총거래)
  balance/YYYY.parquet  종목별 공매도 잔고 (long: date, ticker, mkt, bal_qty, shares, bal_val, cap)
                        KRX는 잔고를 D+2에 공시 → 최근 2거래일은 비어 있는 게 정상
  investor.parquet      시장별 투자자 구분 공매도 거래대금 (date, mkt, inst, retail, foreign, etc, total)

KSD(SEIBro) 대차잔고는 수집 경로가 정해지면 lending/ 으로 추가 예정.

사용법:
  python short_data.py trade    [--start YYYY-MM-DD] [--end YYYY-MM-DD]   # 이어받기 지원
  python short_data.py balance  [--start YYYY-MM-DD] [--end YYYY-MM-DD]
  python short_data.py investor [--start YYYY-MM-DD] [--end YYYY-MM-DD]
  python short_data.py daily                                              # 최근 10거래일 (cron용)

KRX 로그인·호출 간격은 reflex_data.py와 같은 방식(~/.krx_env, 날짜 사이 대기, 연속 실패 시 중단).
"""
import os
import sys
import time
import json
import argparse
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

import reflex_data as rd

KST = ZoneInfo("Asia/Seoul")
BASE = Path(__file__).resolve().parent
OUT = BASE / "data" / "short"
TRADE_DIR = OUT / "trade"
BAL_DIR = OUT / "balance"
INVESTOR = OUT / "investor.parquet"
SKIP_PATH = OUT / "skip.json"
START_DEFAULT = "2023-01-01"
MARKETS = ("KOSPI", "KOSDAQ")
PAUSE = 1.2           # 날짜 사이 대기(초) — KRX 호출 제한 회피
MAX_FAIL_STREAK = 5   # 연속 실패 시 중단 (차단 상태에서 계속 두드리지 않음)
BAL_LAG = 2           # 잔고 공시 지연(거래일)


def log(*a):
    print(datetime.now(KST).strftime("%m-%d %H:%M:%S"), *a, flush=True)


def ensure_dirs():
    for d in (OUT, TRADE_DIR, BAL_DIR):
        d.mkdir(parents=True, exist_ok=True)


# ── 날짜 ────────────────────────────────────────────────────────────
def trading_days(start, end):
    """reflex_data가 쌓은 KRX 실제 거래일. 없으면 평일로 대체."""
    days = set()
    for f in sorted(rd.KRX_DIR.glob("*.parquet")):
        try:
            days.update(pd.read_parquet(f, columns=["date"])["date"].unique())
        except Exception as e:
            log(f"거래일: {f.name} 읽기 실패 {e!r}")
    idx = pd.DatetimeIndex(sorted(days)) if days else pd.bdate_range(start, end)
    idx = idx[(idx >= pd.Timestamp(start)) & (idx <= pd.Timestamp(end))]
    return [d.strftime("%Y%m%d") for d in idx]


def last_closed_day():
    return rd._last_closed_day()


def _existing(d, col="date"):
    have = set()
    for f in d.glob("*.parquet"):
        try:
            have.update(pd.Timestamp(x).strftime("%Y%m%d")
                        for x in pd.read_parquet(f, columns=[col])[col].unique())
        except Exception as e:
            log(f"{d.name}: {f.name} 읽기 실패 {e!r}")
    return have


def _load_skip():
    return json.loads(SKIP_PATH.read_text()) if SKIP_PATH.exists() else {}


def _save_skip(skip):
    SKIP_PATH.write_text(json.dumps(skip, indent=0, sort_keys=True))


def _flush(buf, d):
    if not buf:
        return
    new = pd.concat(buf, ignore_index=True)
    for y, part in new.groupby(new["date"].dt.year):
        f = d / f"{y}.parquet"
        if f.exists():
            part = pd.concat([pd.read_parquet(f), part], ignore_index=True)
        part = (part.drop_duplicates(["date", "ticker"], keep="last")
                    .sort_values(["date", "ticker"]).reset_index(drop=True))
        rd.atomic_parquet(part, f)
    buf.clear()


def _retry(fn, *a, **k):
    for attempt in range(3):
        try:
            return fn(*a, **k)
        except Exception as e:
            log(f"재시도 {attempt + 1} — {fn.__name__} {a} {e!r}"[:200])
            time.sleep(3 * (attempt + 1))
    return None


# ── 1. 종목별 공매도 거래 ────────────────────────────────────────────
def _fetch_trade(stock, d):
    frames = []
    for mkt in MARKETS:
        v = _retry(stock.get_shorting_volume_by_ticker, d, market=mkt)
        time.sleep(0.3)
        a = _retry(stock.get_shorting_value_by_ticker, d, market=mkt)
        time.sleep(0.3)
        if v is None or a is None or v.empty or a.empty or "공매도" not in v.columns:
            return None
        # pykrx 컬럼: 공매도 / 매수(=전체 거래) / 비중
        df = pd.DataFrame({
            "short_vol": v["공매도"], "vol": v["매수"],
            "short_val": a["공매도"].reindex(v.index), "val": a["매수"].reindex(v.index),
        })
        df.index.name = "ticker"
        df = df.reset_index()
        df["mkt"] = mkt
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    if out[["short_vol", "vol"]].sum().sum() == 0:
        return None
    out["date"] = pd.Timestamp(d)
    return out[["date", "ticker", "mkt", "short_vol", "short_val", "vol", "val"]]


# ── 2. 종목별 공매도 잔고 (D+2 공시) ─────────────────────────────────
def _fetch_balance(stock, d):
    frames = []
    for mkt in MARKETS:
        b = _retry(stock.get_shorting_balance_by_ticker, d, market=mkt)
        time.sleep(0.3)
        if b is None or b.empty or "공매도잔고" not in b.columns:
            return None
        df = b.rename(columns={"공매도잔고": "bal_qty", "상장주식수": "shares",
                               "공매도금액": "bal_val", "시가총액": "cap"})
        df = df[["bal_qty", "shares", "bal_val", "cap"]].copy()
        df.index.name = "ticker"
        df = df.reset_index()
        df["mkt"] = mkt
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    if out["bal_qty"].sum() == 0:
        return None
    out["date"] = pd.Timestamp(d)
    return out[["date", "ticker", "mkt", "bal_qty", "shares", "bal_val", "cap"]]


def _collect(kind, fetch, d_dir, days, record_skip):
    stock = rd.get_stock()
    ensure_dirs()
    have, skip = _existing(d_dir), _load_skip()
    skip_k = set(skip.get(kind, []))
    todo = [d for d in days if d not in have and d not in skip_k]
    log(f"{kind}: 대상 {len(days)}일 / 수집 필요 {len(todo)}일")
    buf, got, fails = [], 0, 0
    for i, d in enumerate(todo, 1):
        df = fetch(stock, d)
        if df is None:
            fails += 1
            if record_skip:
                skip_k.add(d)
            log(f"{kind}: {d} 데이터 없음")
            if fails >= MAX_FAIL_STREAK and not record_skip:
                log(f"{kind}: 연속 {fails}회 실패 — 중단 (KRX 차단 의심)")
                break
            continue
        fails = 0
        buf.append(df)
        got += 1
        if len(buf) >= 20:
            _flush(buf, d_dir)
            skip[kind] = sorted(skip_k)
            _save_skip(skip)
            log(f"{kind}: {i}/{len(todo)} ({d})")
        time.sleep(PAUSE)
    _flush(buf, d_dir)
    skip[kind] = sorted(skip_k)
    _save_skip(skip)
    log(f"{kind}: 완료 — 신규 {got}일")
    return got


def cmd_trade(start=None, end=None, recent=False):
    if recent:
        days, rec = rd._recent_weekdays(10), False
    else:
        days, rec = trading_days(start or START_DEFAULT, end or last_closed_day()), True
    return _collect("trade", _fetch_trade, TRADE_DIR, days, rec)


def cmd_balance(start=None, end=None, recent=False):
    if recent:
        # 잔고는 D+2 공시 — 최근 날짜는 아직 없을 수 있으니 skip에 기록하지 않음
        days, rec = rd._recent_weekdays(12), False
    else:
        end = end or last_closed_day()
        days = trading_days(start or START_DEFAULT, end)
        days, rec = days[:-BAL_LAG] if len(days) > BAL_LAG else [], True
    return _collect("balance", _fetch_balance, BAL_DIR, days, rec)


# ── 3. 투자자별 공매도 거래대금 (시장 단위) ──────────────────────────
def cmd_investor(start=None, end=None, recent=False):
    stock = rd.get_stock()
    ensure_dirs()
    end = pd.Timestamp(end or last_closed_day())
    if recent:
        start = end - timedelta(days=20)
    elif start is None and INVESTOR.exists():
        start = pd.read_parquet(INVESTOR, columns=["date"])["date"].max() - timedelta(days=7)
    start = pd.Timestamp(start or START_DEFAULT)
    cols = {"기관": "inst", "개인": "retail", "외국인": "foreign", "기타": "etc", "합계": "total"}
    frames = []
    # KRX 조회 기간 제한을 피하려고 1년씩 끊어서 받음
    for s in pd.date_range(start, end, freq="365D"):
        e = min(s + timedelta(days=364), end)
        for mkt in MARKETS:
            df = _retry(stock.get_shorting_investor_value_by_date, rd.ymd(s), rd.ymd(e), market=mkt)
            time.sleep(PAUSE)
            if df is None or df.empty:
                log(f"investor: {mkt} {s:%Y-%m-%d}~{e:%Y-%m-%d} 데이터 없음")
                continue
            df = df.rename(columns=cols)
            df = df[[c for c in cols.values() if c in df.columns]]
            df.index.name = "date"
            df = df.reset_index()
            df["date"] = pd.to_datetime(df["date"])
            df["mkt"] = mkt
            frames.append(df)
    if not frames:
        log("investor: 신규 없음")
        return 0
    new = pd.concat(frames, ignore_index=True)
    if INVESTOR.exists():
        new = pd.concat([pd.read_parquet(INVESTOR), new], ignore_index=True)
    new = (new.drop_duplicates(["date", "mkt"], keep="last")
              .sort_values(["date", "mkt"]).reset_index(drop=True))
    rd.atomic_parquet(new, INVESTOR)
    log(f"investor: 완료 — {len(new)}행")
    return len(frames)


def cmd_daily():
    cmd_trade(recent=True)
    cmd_balance(recent=True)
    cmd_investor(recent=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["trade", "balance", "investor", "daily"])
    ap.add_argument("--start")
    ap.add_argument("--end")
    a = ap.parse_args()
    if a.cmd == "daily":
        cmd_daily()
    else:
        {"trade": cmd_trade, "balance": cmd_balance, "investor": cmd_investor}[a.cmd](a.start, a.end)


if __name__ == "__main__":
    main()
