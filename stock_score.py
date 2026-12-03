#!/usr/bin/env python3
"""
stock_score.py — 시장 국면(주식 비중)과 종목 점수 엔진 (Picks)

매일 장 마감 데이터로:
  1) 시장 국면: Reflex 조합 평균 노출(docs/data/regime.json, reflex_ensemble.py) — 2,430개 기준값 조합 중
     Risk-On(1~5단계) 비율을 주식 비중으로 사용 (10%p 이상 바뀔 때만 조정). 70% 이상 Risk-On, 30% 이하 Risk-Off
  2) 종목 점수: 거래대금 상위 600종목(우선주 제외)
       형세(Position) = 흑자 여부, 이익수익률(E/P), 1년 EPS 증가율, 60일 외국인+기관 순매수/시총, 소속 업종 주도권
       기세(Momentum) = 52주 고점 근접도, 최근 1개월 급등 회피(−1개월 수익률)
       안정성(Stability) = 60일 변동성 낮음
       종합 = 세 점수의 평균 (각 지표는 그날 600종목 안의 순위 백분위)
  3) docs/data/picks.json 저장(시장 국면·데이터 기준일), --push면 GitHub에 반영. 주식 비중이 바뀔 때 텔레그램 알림.
     업종 순위와 종목 선정은 focus.py가 이 점수(scores)를 받아서 만든다 (docs/data/focus.json).

2026-12: 지수 ETF 권장 배분, 50종목 분산 포트폴리오와 그 가상 운용 장부는 없앴다. (data/picks/ledger.parquet는 더 쓰지 않는다)
백테스트(2011~2026, 거래비용 왕복 0.5%)와 같은 계산식을 씁니다. 매매 신호가 아니라 참고용입니다.
사용법: python stock_score.py [--push] [--no-telegram]
"""
import os
import re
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
KRX_DIR = BASE / "data" / "reflex" / "krx"
ST = BASE / "data" / "stocks"
KR_DAILY = BASE / "data" / "reflex" / "kr_daily.parquet"
REFLEX_JSON = BASE / "docs" / "data" / "reflex.json"
REGIME_JSON = BASE / "docs" / "data" / "regime.json"     # reflex_ensemble.py 산출 (조합 평균 노출)
MACRO = BASE / "data" / "reflex" / "macro.parquet"        # 코스피 지수 (focus.py 장부의 비교 기준)
STATE_DIR = BASE / "data" / "picks"
OUT_JSON = BASE / "docs" / "data" / "picks.json"
VERSION = "picks_v3"

UNIVERSE = 600
UP_STAGES = {1, 2, 3, 4, 5}
EXP_BAND = 0.10       # 주식 비중은 10%p 이상 바뀔 때만 조정 (0%·100% 도달은 즉시)
LOOKBACK = 330        # 필요한 거래일 수 (252일 + 여유)

UNI = {'반도체': '전기전자', 'IT부품': '전기전자', '통신장비': '전기전자', '정보기기': '전기전자', '전기·전자': '전기전자',
       'IT 서비스': 'IT서비스', '소프트웨어': 'IT서비스', '컴퓨터서비스': 'IT서비스', '인터넷': 'IT서비스', '디지털컨텐츠': 'IT서비스',
       '통신서비스': '통신', '방송서비스': '오락·문화', '출판·매체복제': '오락·문화', '기타금융': '금융',
       '전기·가스': '유틸리티', '전기·가스·수도': '유틸리티', '광업': '기타제조', '농업 임업 및 어업': '음식료·담배', '부동산': '건설'}


import re as _re
_FIN = _re.compile("금융|카드|페이|캐피탈|인프라|증권|스팩|기업인수목적|인베스트|투자|벤처|창투|파이낸셜|저축은행|IB|KCP|파트너스|한패스|텍스프리|린드먼|컴퍼니케이")  # _FIN2: 코스닥 금융 포함


def unify_sector(industry, name="", ticker=""):
    """KRX 업종 → 묶은 업종. 기타금융은 금융지주·카드 등은 '금융', 나머지(일반 지주회사)는 '지주'."""
    if industry in ("기타금융", "금융"):   # 코스피 기타금융·코스닥 금융에 지주회사가 섞여 있음
        return "금융" if (_FIN.search(str(name)) or ticker == "055550") else "지주"
    return UNI.get(industry, industry)


def log(*a):
    print(datetime.now(KST).strftime("%m-%d %H:%M:%S"), *a, flush=True)


def atomic_write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def read_years(d, years, cols=None):
    fr = []
    for y in years:
        f = d / f"{y}.parquet"
        if f.exists():
            fr.append(pd.read_parquet(f, columns=cols))
    return pd.concat(fr, ignore_index=True) if fr else pd.DataFrame()


# ── 데이터 ───────────────────────────────────────────────────────────
def load():
    years = sorted(int(f.stem) for f in KRX_DIR.glob("*.parquet"))
    use = [y for y in years if y >= years[-1] - 2]
    px = read_years(KRX_DIR, use, ["ticker", "chg", "cap", "value", "close", "date"])
    px["date"] = pd.to_datetime(px["date"]).astype("datetime64[ns]")
    px = px[px.ticker.astype(str).str[-1] == "0"]
    dates = pd.DatetimeIndex(sorted(px.date.unique()))[-LOOKBACK:]
    px = px[px.date.isin(dates)]

    def P(col):
        return px.pivot_table(index="date", columns="ticker", values=col, aggfunc="last").reindex(dates)
    ret = (P("chg") / 100).clip(-0.31, 0.31)
    cap, val, close = P("cap"), P("value"), P("close")
    T = ret.columns

    fl = read_years(ST / "flow", use)
    flow_asof = None
    if len(fl):
        fl["date"] = pd.to_datetime(fl["date"]).astype("datetime64[ns]")
        flow_asof = fl.date.max()
        fl = fl[fl.ticker.isin(T)]
        fo = fl.pivot_table(index="date", columns="ticker", values="foreign", aggfunc="last").reindex(index=dates, columns=T)
        ins = fl.pivot_table(index="date", columns="ticker", values="inst", aggfunc="last").reindex(index=dates, columns=T)
    else:
        fo = ins = pd.DataFrame(np.nan, index=dates, columns=T)

    fd = read_years(ST / "fund", use)
    fd["date"] = pd.to_datetime(fd["date"]).astype("datetime64[ns]")
    fund_asof = fd.date.max()
    fd = fd[fd.ticker.isin(T)]

    def F(col):
        x = fd.pivot_table(index="date", columns="ticker", values=col, aggfunc="last").reindex(columns=T)
        return x.reindex(dates.union(x.index)).ffill(limit=30).reindex(dates)
    eps = F("EPS")

    sp = pd.read_parquet(ST / "sector" / "sector_pit.parquet")
    sp["date"] = pd.to_datetime(sp["date"]).astype("datetime64[ns]")
    sector_asof = sp.date.max()
    last = sp[sp.date == sector_asof]
    names = dict(zip(sp.sort_values("date").ticker, sp.sort_values("date").name))
    sec_raw = last.set_index("ticker").industry
    sec = pd.Series({t: unify_sector(v, names.get(t, ""), t) for t, v in sec_raw[sec_raw != "기타"].items()}, dtype=object)

    cd = None
    if KR_DAILY.exists():
        k = pd.read_parquet(KR_DAILY)
        if "CD91" in k.columns:
            cd = k["CD91"].reindex(dates.union(k.index)).ffill().reindex(dates)
    return dict(ret=ret, cap=cap, val=val, close=close, fo=fo, ins=ins, eps=eps, sec=sec, names=names, cd=cd,
                asof=dict(price=dates[-1], flow=flow_asof, fund=fund_asof, sector=sector_asof))


def z(s):
    return s.rank(pct=True) - 0.5


def scores(D, i):
    """i번째 날짜 기준 600종목 점수 (백테스트 bt_prep.py와 같은 식)."""
    ret, cap, val, close, fo, ins, eps, sec = (D[k] for k in "ret cap val close fo ins eps sec".split())
    idx = (1 + ret.fillna(0)).cumprod()
    liq = val.rolling(20, min_periods=15).mean()
    hi = idx.rolling(252, min_periods=200).max()
    vol60 = ret.rolling(60, min_periods=40).std()
    fl60 = (fo.fillna(0) + ins.fillna(0)).rolling(60).sum()
    tk = liq.iloc[i].dropna().sort_values(ascending=False).index[:UNIVERSE]
    d = pd.DataFrame(index=tk)
    d["sec"] = sec.reindex(tk)
    d["cap"] = cap.iloc[i][tk]
    d["r21"] = idx.iloc[i][tk] / idx.iloc[i - 21][tk] - 1
    d["r252x"] = idx.iloc[i - 21][tk] / idx.iloc[i - 252][tk] - 1
    d["hi52"] = idx.iloc[i][tk] / hi.iloc[i][tk]
    d["nh"] = (d.hi52 >= 0.98).astype(float)
    d["nvol"] = -vol60.iloc[i][tk]
    d["fl60"] = fl60.iloc[i][tk] / d.cap
    e0, e1 = eps.iloc[i][tk], eps.iloc[i - 252][tk]
    d["epos"] = (e0 > 0).astype(float).where(e0.notna())
    d["ep"] = (e0 / close.iloc[i][tk]).clip(-1, 1)
    d["eg1y"] = ((e0 - e1) / e1.abs().clip(lower=1)).clip(-3, 3)
    g = d.dropna(subset=["sec"]).groupby("sec")
    dd = d.dropna(subset=["sec"])  # 업종 시총가중 12개월 수익 (groupby.apply 경고 없이 같은 값)
    sl = pd.DataFrame({"r": (dd.r252x * dd.cap).groupby(dd.sec).sum() / dd.cap.groupby(dd.sec).sum(), "nh": g.nh.mean(), "n": g.size()})
    sl = sl[sl.n >= 5]
    sl["lead"] = (z(sl.r) + z(sl.nh)) / 2
    d["lead"] = d.sec.map(sl.lead)
    d["secrank"] = d.sec.map(sl.lead.rank(ascending=True))
    d["nr21"] = -d.r21
    Z = {f: z(d[f]).fillna(0) for f in ["epos", "ep", "eg1y", "fl60", "lead", "hi52", "nr21", "nvol"]}
    d["HS"] = (Z["epos"] + Z["ep"] + Z["eg1y"] + Z["fl60"] + Z["lead"]) / 5
    d["GS"] = (Z["hi52"] + Z["nr21"]) / 2
    d["RK"] = Z["nvol"]
    d["ALL"] = (d.HS + d.GS + d.RK) / 3
    d["rank"] = d.ALL.rank(ascending=False, method="first").astype(int)
    sl["rank"] = sl.lead.rank(ascending=False, method="first").astype(int)
    return d.sort_values("rank"), sl.sort_values("rank"), idx


def ensemble():
    """조합 평균 노출 (reflex_ensemble.py). 없거나 5일 넘게 오래되면 None."""
    try:
        j = json.loads(REGIME_JSON.read_text(encoding="utf-8"))
        if (pd.Timestamp.now() - pd.Timestamp(j["as_of"])).days > 5:
            log(f"regime.json 오래됨 ({j['as_of']}) — Reflex 단계로 대체")
            return None
        return j
    except Exception as e:
        log(f"regime.json 읽기 실패: {e!r} — Reflex 단계로 대체")
        return None


def kospi_ret(dates):
    try:
        k = pd.read_parquet(MACRO)["코스피"].dropna()
        k.index = pd.to_datetime(k.index).astype("datetime64[ns]")
        # 지수 데이터에 빠진 날은 전일 값 유지(그날 0%, 다음 날에 합산) — 같은 움직임을 두 번 세지 않도록
        return k.reindex(k.index.union(dates)).ffill().reindex(dates).pct_change()
    except Exception:
        return pd.Series(float("nan"), index=dates)


def reflex_stage():
    try:
        j = json.loads(REFLEX_JSON.read_text(encoding="utf-8"))
        st = j.get("stage") or {}
        return st.get("id"), st.get("name"), j.get("as_of") or j.get("asof")
    except Exception as e:
        log(f"reflex.json 읽기 실패: {e!r}")
        return None, None, None


# ── 상태 ─────────────────────────────────────────────────────────────
def load_state():
    p = STATE_DIR / "state.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


# ── 텔레그램·푸시 ─────────────────────────────────────────────────────
def telegram(msg):
    env = BASE / ".env"
    if not env.exists():
        return
    t = env.read_text(encoding="utf-8")
    tok = re.search(r"TELEGRAM_TOKEN=['\"]?([^'\"\s]+)", t)
    cid = re.search(r"TELEGRAM_CHAT_ID=['\"]?([^'\"\s]+)", t)
    if not (tok and cid):
        return
    try:
        import requests
        requests.post(f"https://api.telegram.org/bot{tok.group(1)}/sendMessage",
                      data={"chat_id": cid.group(1), "text": msg}, timeout=10)
    except Exception as e:
        log(f"telegram 실패: {e!r}")


def push():
    def run(*cmd):
        return subprocess.run(cmd, cwd=BASE, capture_output=True, text=True)
    rel = str(OUT_JSON.relative_to(BASE))
    run("git", "add", rel)
    if run("git", "diff", "--cached", "--quiet", "--", rel).returncode == 0:
        log("push: 변경 없음")
        return
    run("git", "commit", "-m", f"picks: {datetime.now(KST):%Y-%m-%d %H:%M}", "--", rel)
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


# ── 메인 ─────────────────────────────────────────────────────────────
def fnum(v, nd=3):
    return None if v is None or (isinstance(v, float) and not np.isfinite(v)) else round(float(v), nd)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    STATE_DIR.mkdir(parents=True, exist_ok=True)

    D = load()
    dates = D["ret"].index
    i = len(dates) - 1
    today = dates[i]
    if i < 260:
        raise SystemExit("가격 데이터가 260거래일보다 짧습니다")
    scores(D, i)                                # 점수 계산이 되는지 확인 (결과는 focus.py가 따로 계산해 쓴다)
    stage, stage_name, reflex_asof = reflex_stage()
    state = load_state()
    msgs = []
    already = state.get("last_run") == str(today.date())   # 이미 처리한 날이면 화면만 갱신

    ens = ensemble()
    old_exp = float(state.get("exp", 0.0)) if state else None
    if ens is not None:
        target = float(ens["exposure"])
    else:
        target = 1.0 if ((stage in UP_STAGES) if stage is not None else bool(state.get("up", True))) else 0.0
    target = round(target, 2)
    if old_exp is None or abs(target - old_exp) >= EXP_BAND or (target in (0.0, 1.0) and target != old_exp):
        exp_new = target
    else:
        exp_new = old_exp                      # 작은 변화는 조정하지 않음
    up = exp_new >= 0.5
    reg_label = "Risk-On" if exp_new >= 0.7 else "Risk-Off" if exp_new <= 0.3 else "Neutral"
    if not already:
        if state and old_exp is not None and exp_new != old_exp:
            icon = {"Risk-On": "🟢", "Neutral": "🟡", "Risk-Off": "🔵"}[reg_label]
            msgs.append(f"{icon} 주식 비중 {old_exp:.0%} → {exp_new:.0%} ({reg_label}) — 현금 {1 - exp_new:.0%}"
                        + (f" / Reflex {stage} {stage_name or ''}" if stage else ""))
        state.update(exp=exp_new, up=up, label=reg_label, stage=stage, last_run=str(today.date()))
        atomic_write(STATE_DIR / "state.json", json.dumps(state, ensure_ascii=False, indent=1))

    # ── JSON ──
    X = float(state.get("exp", exp_new))
    asof = {k: (str(pd.Timestamp(v).date()) if v is not None else None) for k, v in D["asof"].items()}
    stale = [k for k in ("flow", "fund") if asof[k] and (pd.Timestamp(asof["price"]) - pd.Timestamp(asof[k])).days > 10]
    out = dict(
        version=VERSION, as_of=str(today.date()), generated=datetime.now(KST).strftime("%Y-%m-%d %H:%M"),
        data_asof=asof, stale=stale,
        regime=dict(stage=stage, name=stage_name, reflex_asof=reflex_asof, up=bool(state.get("up", up)),
                    exposure=fnum(X, 2), cash=fnum(1 - X, 2), target=fnum(target, 3),
                    label=state.get("label", reg_label), source="ensemble" if ens is not None else "stage",
                    ens=dict(as_of=ens["as_of"], n_up=ens["n_up"], n=ens["n"],
                             history=ens.get("history", [])[-120:]) if ens is not None else None),
        params=dict(universe=UNIVERSE, band=EXP_BAND),
    )
    atomic_write(OUT_JSON, json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    log(f"picks: {today.date()} | Reflex {stage} {stage_name} | 주식 비중 {X:.0%} (목표 {target:.0%}, {state.get('label', reg_label)})"
        + (f" | 오래된 데이터 {stale}" if stale else ""))
    if stale:
        msgs.append(f"⚠️ Picks 데이터 지연: {', '.join(stale)} 기준일 {[asof[k] for k in stale]}")
    if msgs and not a.no_telegram:
        telegram("\n".join(msgs))
    if a.push:
        push()


if __name__ == "__main__":
    main()
