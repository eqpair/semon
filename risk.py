#!/usr/bin/env python3
"""
risk.py — 선정 업종·후보 종목·매매 대상의 위험 분석 (Picks 페이지 ④ Risk, EQAI 리스크 블록)

기관 위험관리에서 쓰는 방법을 이 플랫폼의 데이터(KRX 일별 시세, 업종, 수급, EPS)로 구현한 것이다.
대상: focus.json의 상위 3개 업종, 그 후보 종목(업종당 5개), 매매 대상(보유 중이면 보유 종목, 아니면 상위 2개 업종의 1위).

  1) 기본 지표   : 변동성(60일·250일, 연율), 코스피 대비 Beta·상관(250일), 1년 최대 낙폭, 시장 최악 10일의 평균 수익
  2) VaR · ES    : 과거 250일 수익 분포의 1일 손실 한도(95%·99%)와 그 너머 평균 손실(ES 95%).
                   직전 250일로 구한 VaR을 그다음 날 실제 손실이 넘은 횟수도 센다(초과 점검).
  3) 스트레스    : 과거 급락 구간을 지금의 업종 구성·종목에 그대로 적용한 손익 + 최근 1년 최악의 5거래일.
                   급락 민감도(cbeta) = 과거 급락 구간들에서 시장 낙폭 대비 얼마나 빠졌는지(원점을 지나는 회귀 기울기).
                   페이지의 가상 시나리오는 급락 민감도 × 시장 충격 (구간이 3개 미만이면 250일 Beta).
                   지수가 한 업종에 쏠린 해에는 250일 Beta가 낮게 나와 손실을 작게 볼 수 있어서 따로 둔다.
  4) 요인 분해   : 일별 수익을 시장·업종·스타일(규모·가치·모멘텀·저변동성·수급) 요인에 회귀해
                   변동의 몇 %가 어디서 오는지 나눈다. 스타일 요인은 오늘의 특성으로 나눈 상·하위 1/3의 수익 차이.
  5) 유동성      : 20일 평균 거래대금, 기준 금액(POSITION)을 하루 거래대금의 10%씩만 팔 때 걸리는 날 수
  6) 상관        : 후보 종목 사이의 250일 상관 행렬
  7) 매매 전 점검: 매매 대상에 대한 규칙 기반 경고 (상관, Beta, 변동성, VaR, 유동성, 급등, 목표가 하향 우위)

산출: docs/data/risk.json. focus.py가 끝에 run()을 부른다(실패해도 focus.py에는 영향 없음).
직접 실행: python risk.py [--push]
과거 수익 분포에 근거한 추정이며 미래 손실의 상한이 아니다. 매매 신호가 아니라 참고용입니다.
"""
import json
import argparse
from datetime import datetime

import numpy as np
import pandas as pd

import stock_score as ss

BASE, KST, log = ss.BASE, ss.KST, ss.log
FOCUS_JSON = BASE / "docs" / "data" / "focus.json"
OUT_JSON = BASE / "docs" / "data" / "risk.json"
VERSION = "risk_v2"

W = 250                 # 통계 창(거래일)
MIN_OBS = 120           # 이보다 짧으면 지표를 내지 않음
POSITION = 1e8          # 유동성 계산의 기준 금액(원)
PART = 0.10             # 하루 거래대금 중 참여 비율
TAIL_N = 10             # 시장 최악 N일
EPISODES = [            # (이름, 시작, 끝) — 해당 연도 KRX 파일이 있을 때만 계산
    ("2011 미국 신용등급 강등", "2011-08-02", "2011-08-09"),
    ("2018 10월 급락", "2018-10-01", "2018-10-29"),
    ("2020 코로나", "2020-02-20", "2020-03-19"),
    ("2022 6월 긴축", "2022-06-02", "2022-06-23"),
    ("2024 8월 급락", "2024-08-01", "2024-08-05"),
    ("2025 4월 관세 충격", "2025-04-02", "2025-04-09"),
]
STYLE = [("size", "cap", -1), ("value", "ep", 1), ("mom", "r252x", 1), ("lowvol", "nvol", 1), ("flow", "fl60", 1)]

fnum = ss.fnum


# ── 기본 지표 ────────────────────────────────────────────────────────
def stats(x, m):
    """수익 시계열 x(종목·업종·포트폴리오)와 시장 m → 지표 dict. 관측이 부족하면 None."""
    x = x.dropna()
    if len(x) < MIN_OBS:
        return None
    xw = x.iloc[-W:]
    mw = m.reindex(xw.index)
    ok = mw.notna()
    beta = corr = tail = None
    if ok.sum() >= MIN_OBS and mw[ok].var() > 0:
        beta = float(np.cov(xw[ok], mw[ok])[0, 1] / mw[ok].var())
        corr = float(np.corrcoef(xw[ok], mw[ok])[0, 1])
        worst = mw[ok].nsmallest(TAIL_N).index
        tail = float(xw.reindex(worst).mean())
    q95, q99 = float(xw.quantile(0.05)), float(xw.quantile(0.01))
    nav = (1 + xw).cumprod()
    # 초과 점검: t일의 VaR은 t일 이전 W일로만 계산
    n = x95 = x99 = 0
    v = x.values
    for t in range(W, len(v)):
        h = v[t - W:t]
        n += 1
        x95 += v[t] < np.quantile(h, 0.05)
        x99 += v[t] < np.quantile(h, 0.01)
    return dict(vol60=fnum(xw.iloc[-60:].std() * np.sqrt(252), 4), vol250=fnum(xw.std() * np.sqrt(252), 4),
                beta=fnum(beta, 2), corr=fnum(corr, 2),
                var95=fnum(-q95, 4), var99=fnum(-q99, 4), es95=fnum(-xw[xw <= q95].mean(), 4),
                mdd=fnum((nav / nav.cummax() - 1).min(), 4), tail=fnum(tail, 4), obs=int(len(xw)),
                bt=dict(n=int(n), x95=int(x95), x99=int(x99)) if n else None)


# ── 요인 분해 ────────────────────────────────────────────────────────
def style_factors(ret, sc):
    """오늘의 특성으로 나눈 상위 1/3 − 하위 1/3 (동일가중) 일별 수익. sc: ss.scores()의 종목 표."""
    out = {}
    for name, col, sign in STYLE:
        s = (sc[col] * sign).dropna()
        if len(s) < 30:
            continue
        k = len(s) // 3
        order = s.sort_values()
        lo, hi = order.index[:k], order.index[-k:]
        out[name] = ret[hi].mean(axis=1) - ret[lo].mean(axis=1)
    return pd.DataFrame(out)


def decompose(y, mkt, sec_ex, styles):
    """y = a + b·[시장, 업종 초과, 스타일…] + e (최근 W일). 변동 기여 = b_k·Cov(f_k, y)/Var(y)."""
    X = pd.concat([mkt.rename("mkt"), sec_ex.rename("sec"), styles], axis=1)
    d = pd.concat([y.rename("y"), X], axis=1).dropna().iloc[-W:]
    if len(d) < MIN_OBS or d.y.var() == 0:
        return None
    A = np.column_stack([np.ones(len(d)), d.drop(columns="y").values])
    b = np.linalg.lstsq(A, d.y.values, rcond=None)[0]
    cols = list(d.columns[1:])
    vy = d.y.var()
    share = {c: float(b[i + 1] * np.cov(d[c], d.y)[0, 1] / vy) for i, c in enumerate(cols)}
    style = sum(v for c, v in share.items() if c not in ("mkt", "sec"))
    r2 = share["mkt"] + share["sec"] + style
    return dict(mkt=fnum(share["mkt"], 3), sec=fnum(share["sec"], 3), style=fnum(style, 3), spec=fnum(1 - r2, 3), r2=fnum(r2, 3),
                betas={c: fnum(b[i + 1], 2) for i, c in enumerate(cols)})


# ── 스트레스: 과거 구간 ──────────────────────────────────────────────
def _window_returns(px, tickers, groups):
    """px(한 구간의 date·ticker·r·w) → (시장, {업종: 수익}, {종목: 수익}). w = 전일 시가총액."""
    def cw(g):
        daily = (g.r * g.w).groupby(g.date).sum() / g.w.groupby(g.date).sum()
        return float((1 + daily).prod() - 1)
    nd = px.date.nunique()
    mkt = cw(px)
    secs = {}
    for s, members in groups.items():
        g = px[px.ticker.isin(members)]
        secs[s] = (fnum(cw(g), 4), int(g.ticker.nunique())) if len(g) else (None, 0)
    stocks = {}
    for t in tickers:
        g = px[px.ticker == t]
        stocks[t] = fnum(float((1 + g.r).prod() - 1), 4) if len(g) >= 0.8 * nd else None   # 당시 상장 전이면 None
    return fnum(mkt, 4), secs, stocks, nd


def episodes(tickers, groups, port):
    out = []
    have = {int(f.stem) for f in ss.KRX_DIR.glob("*.parquet")}
    for name, a, b in EPISODES:
        a, b = pd.Timestamp(a), pd.Timestamp(b)
        years = sorted({a.year, b.year})
        if not set(years) <= have:
            continue
        try:
            px = ss.read_years(ss.KRX_DIR, years, ["ticker", "chg", "cap", "date"])
            px["date"] = pd.to_datetime(px["date"]).astype("datetime64[ns]")
            px = px[(px.date >= a) & (px.date <= b) & (px.ticker.astype(str).str[-1] == "0")].copy()
            px["r"] = (px.chg / 100).clip(-0.31, 0.31)
            px = px.dropna(subset=["r", "cap"])
            px["w"] = px.cap / (1 + px.r)
            if px.date.nunique() < 2:
                continue
            mkt, secs, stocks, nd = _window_returns(px, tickers, groups)
            pv = [stocks.get(t) for t in port]
            out.append(dict(name=name, start=str(a.date()), end=str(b.date()), days=int(nd), mkt=mkt,
                            sectors={s: v[0] for s, v in secs.items()}, n_sec={s: v[1] for s, v in secs.items()},
                            stocks=stocks, port=fnum(float(np.mean(pv)), 4) if pv and all(v is not None for v in pv) else None))
        except Exception as e:
            log(f"risk: 구간 '{name}' 계산 실패(생략): {e!r}")
    return out


def worst_recent(ret, mkt, sec_ret, tickers, port, n=5):
    """최근 W일 안에서 시장 누적 수익이 가장 나빴던 연속 n거래일."""
    m = mkt.iloc[-W:]
    roll = (1 + m).rolling(n).apply(np.prod, raw=True) - 1
    if roll.dropna().empty:
        return None
    end = roll.idxmin()
    idx = m.loc[:end].index[-n:]
    cum = lambda x: fnum(float((1 + x.reindex(idx).fillna(0)).prod() - 1), 4)
    stocks = {t: cum(ret[t]) if t in ret.columns and ret[t].reindex(idx).notna().sum() >= n - 1 else None for t in tickers}
    pv = [stocks.get(t) for t in port]
    return dict(name=f"최근 1년 최악의 {n}거래일", start=str(idx[0].date()), end=str(idx[-1].date()), days=n, mkt=cum(m),
                sectors={s: cum(x) for s, x in sec_ret.items()}, stocks=stocks,
                port=fnum(float(np.mean(pv)), 4) if pv and all(v is not None for v in pv) else None)


def crash_beta(pairs):
    """[(대상 수익, 시장 수익)…] → 급락 민감도. 시장이 5% 넘게 빠진 구간이 3개 이상일 때만."""
    p = [(x, m) for x, m in pairs if x is not None and m is not None and m < -0.05]
    if len(p) < 3:
        return None, len(p)
    return float(sum(x * m for x, m in p) / sum(m * m for _, m in p)), len(p)


# ── 매매 전 점검 ─────────────────────────────────────────────────────
def checks(port, pst, pair, stocks, finfo):
    out = []

    def add(label, value, warn, note):
        out.append(dict(label=label, value=value, status="warn" if warn else "ok", note=note))
    if pair is not None:
        add("두 종목 상관", f"{pair:.2f}", pair > 0.7, "0.7을 넘으면 두 종목이 함께 움직여 나눠 담는 효과가 작습니다")
    if pst:
        if pst.get("beta") is not None:
            add("매매 대상 Beta", f"{pst['beta']:.2f}", pst["beta"] > 1.3, "1.3을 넘으면 시장 급락 때 시장보다 크게 빠집니다")
        if pst.get("cbeta") is not None:
            add("급락 구간 민감도", f"{pst['cbeta']:.2f}", pst["cbeta"] > 1.2, "과거 급락 구간에서 시장보다 20% 넘게 더 빠졌습니다")
        if pst.get("var99") is not None:
            add("1일 VaR 99%", f"−{pst['var99'] * 100:.1f}%", pst["var99"] > 0.05, "하루 손실 한도 추정이 5%를 넘습니다")
        bt = pst.get("bt")
        if bt and bt["n"] >= 40:
            exp = bt["n"] * 0.05
            add("VaR 95% 초과 횟수", f"{bt['x95']}회 / {bt['n']}일 (기대 {exp:.0f}회)", bt["x95"] > 2 * exp,
                "기대의 2배를 넘으면 최근 변동이 과거 분포보다 커진 것입니다")
    for t in port:
        s, f = stocks.get(t) or {}, finfo.get(t) or {}
        nm = f.get("n", t)
        if s.get("vol60") is not None:
            add(f"{nm} 변동성(60일)", f"{s['vol60'] * 100:.0f}%", s["vol60"] > 0.6, "연 60%를 넘는 종목은 비중을 줄여 잡는 편이 안전합니다")
        if s.get("liq_days") is not None:
            add(f"{nm} 유동성", f"1억 원 청산 {s['liq_days']:.1f}일", s["liq_days"] > 1, "하루 거래대금의 10%만 팔 때 하루 넘게 걸립니다")
        if f.get("r21") is not None:
            add(f"{nm} 최근 1개월", f"{f['r21'] * 100:+.1f}%", f["r21"] > 0.3, "검증에서 최근 1개월 급등 종목은 이후 덜 올랐습니다")
        if f.get("cov"):
            add(f"{nm} 목표가", f"{f.get('n_up') or 0}↑ {f.get('n_dn') or 0}↓", (f.get("n_dn") or 0) > (f.get("n_up") or 0),
                "하향이 상향보다 많으면 보유 중 교체 대상이 됩니다")
    return out


# ── 메인 ─────────────────────────────────────────────────────────────
def run(D=None, push=False):
    D = D or ss.load()
    f = json.loads(FOCUS_JSON.read_text(encoding="utf-8"))
    ret, cap, val = D["ret"], D["cap"], D["val"]
    dates = ret.index
    i = len(dates) - 1
    sc, _, _ = ss.scores(D, i)                       # 거래대금 상위 600종목과 특성
    uni = sc.index
    r_u, w_u = ret[uni], cap.shift(1)[uni]
    mkt_u = ((r_u * w_u).sum(axis=1) / w_u.where(r_u.notna()).sum(axis=1)).fillna(0)   # 600종목 시총가중
    kospi = ss.kospi_ret(dates)
    bench = kospi.fillna(mkt_u) if kospi.notna().sum() > W else mkt_u
    bench_name = "KOSPI" if kospi.notna().sum() > W else "거래대금 상위 600종목(시총가중)"

    # 업종 수익 (현재 600종목 구성, 시총가중)
    groups = {s: list(x.index) for s, x in sc.dropna(subset=["sec"]).groupby("sec")}
    sec_ret = {}
    for s, members in groups.items():
        rr, ww = ret[members], cap.shift(1)[members]
        sec_ret[s] = ((rr * ww).sum(axis=1) / ww.where(rr.notna()).sum(axis=1)).fillna(0)

    S = f.get("sectors_all") or f.get("sectors") or []
    show = [x["s"] for x in S if x.get("show", x.get("rank", 99) <= 3)]
    cands = f.get("candidates") or {}
    hold = f.get("status") == "hold"
    lst = (f.get("holdings") if hold else f.get("picks")) or []
    port = [x["t"] for x in lst if x.get("t") in ret.columns]
    finfo = {x["t"]: x for xs in cands.values() for x in xs}
    finfo.update({x["t"]: x for x in lst if x.get("t")})
    tickers = [t for t in finfo if t in ret.columns]

    styles = style_factors(ret, sc)
    adv = val.rolling(20, min_periods=10).mean().iloc[i]

    sectors = {}
    for x in S:
        s = x["s"]
        if s in sec_ret:
            st = stats(sec_ret[s], bench)
            if st:
                sectors[s] = dict(st, n=len(groups[s]))

    stocks = {}
    for t in tickers:
        st = stats(ret[t], bench)
        if not st:
            continue
        s = finfo[t].get("s")
        a = float(adv.get(t)) if pd.notna(adv.get(t)) else None
        st.update(n=finfo[t].get("n", t), s=s, adv=fnum(a / 1e8, 1) if a else None,      # 억원
                  liq_days=fnum(POSITION / (PART * a), 2) if a else None,
                  factor=decompose(ret[t], mkt_u, sec_ret[s] - mkt_u, styles) if s in sec_ret else None)
        stocks[t] = st

    portfolio = None
    pair = None
    if port:
        pr = ret[port].iloc[-W - 80:].mean(axis=1, skipna=True)        # 동일가중, 매일 재조정
        pst = stats(pr, bench)
        psecs = [finfo[t].get("s") for t in port if finfo[t].get("s") in sec_ret]
        sec_ex = (sum(sec_ret[s] for s in psecs) / len(psecs) - mkt_u) if psecs else None
        if len(port) >= 2:
            c = ret[port].iloc[-W:].corr().values
            pair = float(c[np.triu_indices(len(port), 1)].mean())
        portfolio = dict(tickers=port, names=[finfo[t].get("n", t) for t in port], hold=hold, stats=pst,
                         pair_corr=fnum(pair, 2),
                         factor=decompose(pr, mkt_u, sec_ex, styles) if sec_ex is not None else None)

    order = [t for s in sorted(cands, key=lambda k: next((x["rank"] for x in S if x["s"] == k), 99)) for t in [x["t"] for x in cands[s]]
             if t in stocks]
    order += [t for t in port if t in stocks and t not in order]
    cm = ret[order].iloc[-W:].corr() if len(order) >= 2 else None
    corr = dict(tickers=order, names=[stocks[t]["n"] for t in order], sectors=[stocks[t]["s"] for t in order],
                m=[[fnum(v, 2) for v in row] for row in cm.values]) if cm is not None else None

    show_groups = {s: groups[s] for s in show if s in groups}
    eps = episodes(order, show_groups, port)
    hist = list(eps)                                   # 급락 민감도는 정해 둔 과거 구간으로만 (최근 구간 제외)

    def cb(get):
        v, n = crash_beta([(get(e), e["mkt"]) for e in hist])
        return dict(cbeta=fnum(v, 2), cn=n)
    for s in show_groups:
        if s in sectors:
            sectors[s].update(cb(lambda e, s=s: e["sectors"].get(s)))
    for t in stocks:
        stocks[t].update(cb(lambda e, t=t: e["stocks"].get(t)))
    if portfolio and portfolio.get("stats"):
        portfolio["stats"].update(cb(lambda e: e.get("port")))
    wr = worst_recent(ret, bench, {s: sec_ret[s] for s in show if s in sec_ret}, order, port)
    if wr:
        eps.append(wr)

    out = dict(
        version=VERSION, as_of=str(dates[i].date()), generated=datetime.now(KST).strftime("%Y-%m-%d %H:%M"),
        bench=bench_name, window=W, params=dict(position=POSITION, part=PART, tail_n=TAIL_N, min_obs=MIN_OBS),
        market=stats(bench, bench), show=show, sectors=sectors, stocks=stocks, portfolio=portfolio, corr=corr,
        stress=eps, checks=checks(port, (portfolio or {}).get("stats"), pair, stocks, finfo) if port else [],
    )
    ss.atomic_write(OUT_JSON, json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    ps = (portfolio or {}).get("stats") or {}
    log(f"risk: {dates[i].date()} | 업종 {len(sectors)} · 종목 {len(stocks)} | 매매 대상 {[finfo[t].get('n', t) for t in port]} "
        f"Beta {ps.get('beta')} 급락 민감도 {ps.get('cbeta')} VaR95 {ps.get('var95')} | 과거 구간 {len(eps)}개 | 경고 {sum(c['status'] == 'warn' for c in out['checks'])}건")
    if push:
        ss.OUT_JSON = OUT_JSON
        ss.push()
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true")
    run(push=ap.parse_args().push)
