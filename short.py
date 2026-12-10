#!/usr/bin/env python3
"""
short.py — Short 시스템 분석 (화이트보드 short1 구조)

  SHORT MKT ANALYSIS → SECTOR SHORT → 개별종목
  SHORT SQUEEZE MONITOR = CA(Covering Activity) + SI(Short Interest)
  외인·기관별 SHORT (1차: KRX 시장 단위 투자자별 공매도 거래대금)

입력: data/short/ (short_data.py), data/reflex/krx (가격), data/sectors_krx.json (업종, 없으면 config.SECTORS)
출력: docs/data/short.json  (--push면 GitHub 반영, 스퀴즈 경계 신규 진입은 텔레그램 알림)

지표 정의
  SI  bal_pct      공매도 잔고 / 상장주식수 (% of outstanding)
      dtc          공매도 잔고 / 14거래일 평균 거래량 (cover days)
      short_ratio  14거래일 공매도 거래량 / 전체 거래량 (% of avg vol 14d)
  CA  covered_5d   추정 환매수 = 5일 공매도 거래량 − 5일 잔고 증가분
      ca_ratio     covered_5d / 5일 전 잔고  (클수록 숏커버 활발)
      bal_chg_5d   잔고 5일 변화율
  squeeze score   bal_pct·dtc·ca_ratio·ret_5d 백분위 평균 (0~100)
  경계(alert)     score ≥ 80, 잔고 감소, 5일 수익률 > 0
잔고는 D+2 공시라 SI·CA는 잔고 기준일(asof_balance)로, 거래·가격은 그날까지의 값으로 맞춥니다.
참고용 지표이며 매매 신호가 아닙니다.

사용법: python short.py [--push] [--no-telegram]
"""
import json
import argparse
import subprocess
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

KST = ZoneInfo("Asia/Seoul")
BASE = Path(__file__).resolve().parent
SD = BASE / "data" / "short"
KRX_DIR = BASE / "data" / "reflex" / "krx"
SECTORS_JSON = BASE / "data" / "sectors_krx.json"
OUT_JSON = BASE / "docs" / "data" / "short.json"

WIN_VOL = 14
WIN_CA = 5
HIST = 120           # 시장 시계열 길이(거래일)
MIN_BAL_PCT = 0.003  # 스퀴즈 후보 최소 잔고비율 (0.3%)
ALERT_SCORE = 80
TOP_N = 40


def log(*a):
    print(datetime.now(KST).strftime("%m-%d %H:%M:%S"), *a, flush=True)


def read_dir(d, years=None, cols=None):
    files = sorted(d.glob("*.parquet"))
    if years:
        files = [f for f in files if f.stem.isdigit() and int(f.stem) in years]
    fr = [pd.read_parquet(f, columns=cols) for f in files]
    return pd.concat(fr, ignore_index=True) if fr else pd.DataFrame()


def recent_years(d, n=2):
    ys = sorted(int(f.stem) for f in d.glob("*.parquet") if f.stem.isdigit())
    return set(ys[-n:])


def fnum(v, nd=4):
    if v is None:
        return None
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return round(v, nd) if np.isfinite(v) else None


# ── 입력 ────────────────────────────────────────────────────────────
def load_sectors():
    if SECTORS_JSON.exists():
        sec = json.loads(SECTORS_JSON.read_text(encoding="utf-8"))
    else:
        from config import SECTORS as sec
    code2sec, code2name = {}, {}
    for s, items in sec.items():
        for code, name in items:
            code2sec.setdefault(str(code), s)
            code2name[str(code)] = name
    return code2sec, code2name


def load():
    tr = read_dir(SD / "trade", recent_years(SD / "trade"))
    bal = read_dir(SD / "balance", recent_years(SD / "balance"))
    if tr.empty or bal.empty:
        raise SystemExit("data/short 비어 있음 — 먼저 short_data.py 실행")
    for df in (tr, bal):
        df["date"] = pd.to_datetime(df["date"])
        df["ticker"] = df["ticker"].astype(str).str.zfill(6)
    px = read_dir(KRX_DIR, recent_years(KRX_DIR), ["date", "ticker", "close"])
    if not px.empty:
        px["date"] = pd.to_datetime(px["date"])
        px["ticker"] = px["ticker"].astype(str).str.zfill(6)
    inv_p = SD / "investor.parquet"
    inv = pd.read_parquet(inv_p) if inv_p.exists() else pd.DataFrame()
    if not inv.empty:
        inv["date"] = pd.to_datetime(inv["date"])
    return tr, bal, px, inv


# ── 개별종목: SI + CA ────────────────────────────────────────────────
def stock_metrics(tr, bal, px, code2sec, code2name):
    d_bal = bal["date"].max()
    bdays = sorted(bal["date"].unique())
    d_prev = bdays[-1 - WIN_CA] if len(bdays) > WIN_CA else bdays[0]

    b_now = bal[bal["date"] == d_bal].set_index("ticker")
    b_prev = bal[bal["date"] == d_prev].set_index("ticker")

    tdays = sorted(d for d in tr["date"].unique() if d <= d_bal)
    w_vol = tdays[-WIN_VOL:]
    w_ca = [d for d in tdays if d_prev < d <= d_bal]
    t14 = tr[tr["date"].isin(w_vol)].groupby("ticker")[["short_vol", "vol"]].sum()
    n14 = tr[tr["date"].isin(w_vol)].groupby("ticker")["vol"].count()
    s5 = tr[tr["date"].isin(w_ca)].groupby("ticker")["short_vol"].sum()

    df = pd.DataFrame(index=b_now.index)
    df["mkt"] = b_now["mkt"]
    df["bal_qty"] = b_now["bal_qty"].astype(float)
    df["bal_val"] = b_now["bal_val"].astype(float)
    df["cap"] = b_now["cap"].astype(float)
    df["bal_pct"] = df["bal_qty"] / b_now["shares"].replace(0, np.nan)
    avg_vol = (t14["vol"] / n14).reindex(df.index)
    df["avg_vol14"] = avg_vol
    df["dtc"] = df["bal_qty"] / avg_vol.replace(0, np.nan)
    df["short_ratio"] = (t14["short_vol"] / t14["vol"].replace(0, np.nan)).reindex(df.index)
    prev_q = b_prev["bal_qty"].reindex(df.index).astype(float)
    df["bal_chg_5d"] = df["bal_qty"] / prev_q.replace(0, np.nan) - 1
    df["covered_5d"] = (s5.reindex(df.index).fillna(0) - (df["bal_qty"] - prev_q)).clip(lower=0)
    df["ca_ratio"] = df["covered_5d"] / prev_q.replace(0, np.nan)

    if not px.empty:
        p = px[px["date"] <= d_bal].pivot_table(index="date", columns="ticker", values="close").sort_index()
        if len(p) > 20:
            df["ret_5d"] = (p.iloc[-1] / p.iloc[-6] - 1).reindex(df.index)
            df["ret_20d"] = (p.iloc[-1] / p.iloc[-21] - 1).reindex(df.index)
    for c in ("ret_5d", "ret_20d"):
        if c not in df:
            df[c] = np.nan

    df["sector"] = [code2sec.get(t) for t in df.index]
    df["name"] = [code2name.get(t, t) for t in df.index]
    uni = df[df["sector"].notna()].copy()

    cand = uni[uni["bal_pct"] >= MIN_BAL_PCT]
    parts = [cand[c].rank(pct=True) for c in ("bal_pct", "dtc", "ca_ratio", "ret_5d")]
    uni["score"] = (pd.concat(parts, axis=1).mean(axis=1) * 100).reindex(uni.index)
    uni["alert"] = ((uni["score"] >= ALERT_SCORE) & (uni["bal_chg_5d"] < 0)
                    & (uni["ret_5d"] > 0)).fillna(False)
    return uni, d_bal, d_prev


# ── 섹터 ────────────────────────────────────────────────────────────
def sector_metrics(uni, tr, d_bal):
    tdays = sorted(d for d in tr["date"].unique() if d <= d_bal)[-WIN_VOL:]
    t = tr[tr["date"].isin(tdays) & tr["ticker"].isin(uni.index)].copy()
    t["sector"] = t["ticker"].map(uni["sector"])
    ratio = t.groupby("sector")[["short_vol", "vol"]].sum()
    out = []
    for s, g in uni.groupby("sector"):
        prev_val = (g["bal_val"] / (1 + g["bal_chg_5d"])).sum()
        r = ratio.loc[s] if s in ratio.index else None
        out.append({
            "sector": s, "n": int(len(g)),
            "bal_val": fnum(g["bal_val"].sum(), 0),
            "bal_cap": fnum(g["bal_val"].sum() / g["cap"].sum() if g["cap"].sum() else None),
            "bal_chg_5d": fnum(g["bal_val"].sum() / prev_val - 1 if prev_val else None),
            "short_ratio": fnum(r["short_vol"] / r["vol"] if r is not None and r["vol"] else None),
            "dtc": fnum((g["dtc"] * g["bal_val"]).sum() / g["bal_val"].sum() if g["bal_val"].sum() else None, 2),
            "alerts": int(g["alert"].sum()),
            "top": [{"code": c, "name": n, "bal_pct": fnum(b)}
                    for c, n, b in g.nlargest(3, "bal_pct")[["name", "bal_pct"]].itertuples()],
        })
    return sorted(out, key=lambda x: -(x["bal_cap"] or 0))


# ── 시장 ────────────────────────────────────────────────────────────
def market_metrics(tr, bal):
    out = {}
    t = tr.groupby(["date", "mkt"])[["short_val", "val"]].sum().reset_index()
    b = bal.groupby(["date", "mkt"])[["bal_val", "cap"]].sum().reset_index()
    t_all = t.groupby("date")[["short_val", "val"]].sum().reset_index().assign(mkt="ALL")
    b_all = b.groupby("date")[["bal_val", "cap"]].sum().reset_index().assign(mkt="ALL")
    t, b = pd.concat([t, t_all]), pd.concat([b, b_all])
    for mkt in ("ALL", "KOSPI", "KOSDAQ"):
        tm = t[t["mkt"] == mkt].sort_values("date").tail(HIST)
        bm = b[b["mkt"] == mkt].sort_values("date").tail(HIST)
        ratio = tm["short_val"] / tm["val"].replace(0, np.nan)
        bcap = bm["bal_val"] / bm["cap"].replace(0, np.nan)
        out[mkt] = {
            "short_ratio": fnum(ratio.iloc[-1]) if len(ratio) else None,
            "short_ratio_5d": fnum(ratio.tail(5).mean()) if len(ratio) else None,
            "short_ratio_20d": fnum(ratio.tail(20).mean()) if len(ratio) else None,
            "short_val": fnum(tm["short_val"].iloc[-1], 0) if len(tm) else None,
            "bal_val": fnum(bm["bal_val"].iloc[-1], 0) if len(bm) else None,
            "bal_cap": fnum(bcap.iloc[-1]) if len(bcap) else None,
            "bal_chg_5d": fnum(bm["bal_val"].iloc[-1] / bm["bal_val"].iloc[-6] - 1) if len(bm) > 5 else None,
            "series": {
                "trade_dates": [d.strftime("%Y-%m-%d") for d in tm["date"]],
                "short_ratio": [fnum(v) for v in ratio],
                "bal_dates": [d.strftime("%Y-%m-%d") for d in bm["date"]],
                "bal_val": [fnum(v, 0) for v in bm["bal_val"]],
                "bal_cap": [fnum(v) for v in bcap],
            },
        }
    return out


# ── 외인·기관별 (시장 단위) ──────────────────────────────────────────
def investor_metrics(inv):
    if inv.empty:
        return None
    out = {}
    keys = [k for k in ("foreign", "inst", "retail", "etc") if k in inv.columns]
    for mkt, g in inv.groupby("mkt"):
        g = g.sort_values("date").tail(60)
        tot = g[keys].sum(axis=1).replace(0, np.nan)
        out[mkt] = {
            "dates": [d.strftime("%Y-%m-%d") for d in g["date"]],
            **{k: [fnum(v, 0) for v in g[k]] for k in keys},
            "share_20d": {k: fnum(g[k].tail(20).sum() / tot.tail(20).sum()) for k in keys},
            "share_5d": {k: fnum(g[k].tail(5).sum() / tot.tail(5).sum()) for k in keys},
        }
    return out


# ── 텔레그램·푸시 ─────────────────────────────────────────────────────
def telegram(msg):
    import stock_score
    stock_score.telegram(msg)


def push():
    def run(*cmd):
        return subprocess.run(cmd, cwd=BASE, capture_output=True, text=True)
    rel = str(OUT_JSON.relative_to(BASE))
    run("git", "add", rel)
    if run("git", "diff", "--cached", "--quiet", "--", rel).returncode == 0:
        log("push: 변경 없음")
        return
    run("git", "commit", "-m", f"short: {datetime.now(KST):%Y-%m-%d %H:%M}", "--", rel)
    for _ in range(3):
        r = run("git", "pull", "--rebase", "--autostash")
        if r.returncode != 0:
            log("push: pull --rebase 실패", r.stderr[-300:])
            run("git", "rebase", "--abort")
            continue
        r = run("git", "push")
        if r.returncode == 0:
            log("push: 완료")
            return
        log(f"push: 실패 {r.stderr[-300:]}")
    log("push: 3회 실패 — 다음 실행 때 다시 시도")


def stock_row(code, r):
    return {
        "code": code, "name": r["name"], "sector": r["sector"], "mkt": r["mkt"],
        "bal_pct": fnum(r["bal_pct"]), "bal_val": fnum(r["bal_val"], 0),
        "dtc": fnum(r["dtc"], 2), "short_ratio": fnum(r["short_ratio"]),
        "bal_chg_5d": fnum(r["bal_chg_5d"]), "ca_ratio": fnum(r["ca_ratio"]),
        "ret_5d": fnum(r["ret_5d"]), "ret_20d": fnum(r["ret_20d"]),
        "score": fnum(r["score"], 1), "alert": bool(r["alert"]),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()

    code2sec, code2name = load_sectors()
    tr, bal, px, inv = load()
    uni, d_bal, d_prev = stock_metrics(tr, bal, px, code2sec, code2name)

    squeeze = uni[uni["score"].notna()].sort_values("score", ascending=False).head(TOP_N)
    top_si = uni.sort_values("bal_pct", ascending=False).head(TOP_N)
    stocks = {c: stock_row(c, r) for c, r in uni.iterrows()}

    out = {
        "updated": datetime.now(KST).strftime("%Y-%m-%d %H:%M"),
        "asof_trade": tr["date"].max().strftime("%Y-%m-%d"),
        "asof_balance": d_bal.strftime("%Y-%m-%d"),
        "ca_base": d_prev.strftime("%Y-%m-%d"),
        "params": {"win_vol": WIN_VOL, "win_ca": WIN_CA, "min_bal_pct": MIN_BAL_PCT, "alert_score": ALERT_SCORE},
        "market": market_metrics(tr, bal),
        "sectors": sector_metrics(uni, tr, d_bal),
        "squeeze": list(squeeze.index),
        "top_si": list(top_si.index),
        "stocks": stocks,
        "investor": investor_metrics(inv),
    }

    prev_alerts = set()
    if OUT_JSON.exists():
        try:
            old = json.loads(OUT_JSON.read_text(encoding="utf-8"))
            prev_alerts = {c for c, s in old.get("stocks", {}).items() if s.get("alert")}
        except Exception as e:
            log(f"이전 short.json 읽기 실패 {e!r}")

    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT_JSON.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(OUT_JSON)
    log(f"short.json 저장 — 잔고 {out['asof_balance']}, 종목 {len(stocks)}, 경계 {int(uni['alert'].sum())}")

    new_alerts = [c for c in squeeze.index if stocks[c]["alert"] and c not in prev_alerts]
    if new_alerts and not a.no_telegram:
        lines = [f"🩳 숏스퀴즈 경계 신규 ({out['asof_balance']} 잔고 기준)"]
        for c in new_alerts[:10]:
            s = stocks[c]
            lines.append(f"• {s['name']}({s['sector']}) 잔고 {s['bal_pct']*100:.2f}% · "
                         f"커버 {s['dtc'] or 0:.1f}일 · 잔고 5일 {s['bal_chg_5d']*100:+.0f}% · 5일 {s['ret_5d']*100:+.1f}%")
        telegram("\n".join(lines))

    if a.push:
        push()


if __name__ == "__main__":
    main()
