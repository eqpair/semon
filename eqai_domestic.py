#!/usr/bin/env python3
"""
eqai_domestic.py — EQAI 프롬프트용 국내 시장 컨텍스트

EQAI(eqai.py)가 국내 판단에 쓰던 입력은 섹터 RRG 표 하나뿐이었다.
이 모듈은 이미 semon이 매일 만드는 데이터로 국내 판단 재료를 모은다.

  1. 시장 국면  — docs/data/reflex.json (Reflexivity 9단계, 형세·기세·편향, 구성 요소)
  2. 시장 폭    — data/reflex/breadth.parquet (이평선 위 비율, 상승/하락, 신고/신저, 거래대금)
  3. 시장 수급  — data/reflex/flows.parquet (외국인·기관 순매수)
  4. 시장 판정 → 업종 순위 → 종목 후보 — docs/data/picks.json, focus.json (stock_score.py, focus.py)
     업종 순위 상위 3개 업종의 후보 종목(업종당 5개). 실제 매매 대상은 상위 2개 업종의 1위 종목.
     + 위험 블록 — docs/data/risk.json (risk.py: 변동성·Beta·VaR·과거 급락 구간·매매 전 점검)
  5. (4가 실패할 때만) 섹터 현황과 '추세의 질' 점수 상위 후보 — signals.json, stock_quality.py

모든 항목은 fail-open: 파일이 없거나 깨져도 그 블록만 빠지고 나머지는 동작한다.

사용:
    from eqai_domestic import domestic_context
    text, candidate_codes = domestic_context()
"""
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

BASE = Path("/home/ubuntu/semon")
REFLEX_JSON = BASE / "docs/data/reflex.json"
SIGNALS_JSON = BASE / "docs/data/signals.json"
BREADTH = BASE / "data/reflex/breadth.parquet"
FLOWS = BASE / "data/reflex/flows.parquet"
STOCK_FLOW_DIR = BASE / "data/stocks/flow"

N_CANDIDATES = 40       # 종목 후보 수 (추세의 질 점수 상위)
PER_SECTOR = 5          # 섹터당 최대 후보 수 (한 섹터 쏠림 방지)
STAGE_EN = {1: "Inception", 2: "Acceleration", 3: "Confirmation", 4: "Conviction", 5: "Overshoot",
            6: "Reversal", 7: "Twilight", 8: "Deterioration", 9: "Capitulation"}


def _won(eok):
    """억원 값을 사람이 읽기 쉬운 문자열로: 1조 이상은 '−27.9조', 미만은 '−5,970억'."""
    if eok is None or (isinstance(eok, float) and np.isnan(eok)):
        return "—"
    return f"{eok / 1e4:+.1f}조" if abs(eok) >= 1e4 else f"{eok:+,.0f}억"


def _amt(eok):
    """부호 없는 금액(거래대금 등)."""
    if eok is None or (isinstance(eok, float) and np.isnan(eok)):
        return "—"
    return f"{eok / 1e4:.1f}조" if abs(eok) >= 1e4 else f"{eok:,.0f}억"


def _f(v, nd=1, sign=False):
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "—"
    return f"{v:+.{nd}f}" if sign else f"{v:.{nd}f}"


# ── 1. 시장 국면 ─────────────────────────────────────────────────────
def regime_block():
    j = json.loads(REFLEX_JSON.read_text(encoding="utf-8"))
    st = j["stage"]
    lines = [f"기준일 {j['as_of']} 장 마감",
             f"현재 단계: {st['id']} {STAGE_EN.get(st['id'], '')}({st['name']}) — {st['desc']} / {st.get('since')}부터 {st.get('days')}거래일째"]
    if st.get("pending"):
        p = st["pending"]
        lines.append(f"전환 후보: {p['id']} {STAGE_EN.get(p['id'], '')}({p['name']}) {p['count']}/{p['need']}일 확인 중")
    lines.append(f"Fundamentals {j['F']['value']} (40일 변화 {_f(j['F'].get('d40'), 0, True)}) · "
                 f"Momentum {j['M']['value']} (20일 변화 {_f(j['M'].get('d20'), 0, True)}) · "
                 f"Short-term Momentum {j['Mf']['value']} · Bias(Momentum−Fundamentals) {_f(j.get('gap'), 0, True)}")
    for ax, name in (("F", "Fundamentals"), ("M", "Momentum")):
        comps = j[ax].get("components", {})
        parts = [f"{c['label']} {_f(c.get('score'), 0)}" for c in comps.values()]
        lines.append(f"{name} 구성(백분위, 50=평소): " + ", ".join(parts))
    ex = j.get("phase_by_period") or []
    if ex:
        last = ex[-1]
        lines.append(f"참고 — {last['period']} 상승 국면(2~5단계) 이후 60일 평균 대비 {_f(last['up'].get('fwd60_excess'), 1, True)}%p, "
                     f"하락 국면(6~9단계) {_f(last['down'].get('fwd60_excess'), 1, True)}%p")
    return "\n".join(lines)


# ── 2. 시장 폭 ───────────────────────────────────────────────────────
def breadth_block():
    b = pd.read_parquet(BREADTH).sort_index()
    t, p5 = b.iloc[-1], b.iloc[-6] if len(b) > 5 else b.iloc[0]
    v20 = b["ALL_value"].iloc[-21:-1].mean()
    adv5 = b["ALL_adv"].iloc[-5:].sum()
    dec5 = b["ALL_dec"].iloc[-5:].sum()
    lines = [f"기준일 {b.index[-1].date()} (KOSPI+KOSDAQ 전 종목, 우선주 제외)"]
    for w in (20, 60, 200):
        lines.append(f"{w}일선 위 종목 비율 {t[f'ALL_above{w}']:.1f}% (5일 전 {p5[f'ALL_above{w}']:.1f}%) "
                     f"— KOSPI {t[f'KOSPI_above{w}']:.1f}% / KOSDAQ {t[f'KOSDAQ_above{w}']:.1f}%")
    lines.append(f"당일 상승 {t['ALL_adv']:.0f} / 하락 {t['ALL_dec']:.0f}, 최근 5일 누적 상승 {adv5:.0f} / 하락 {dec5:.0f}")
    lines.append(f"52주 신고가 {t['ALL_nh252']:.0f}종목 / 신저가 {t['ALL_nl252']:.0f}종목")
    lines.append(f"거래대금 {t['ALL_value'] / 1e4:.1f}조 (직전 20일 평균 대비 {t['ALL_value'] / v20:.2f}배)")
    return "\n".join(lines)


# ── 3. 시장 수급 ─────────────────────────────────────────────────────
def flows_block():
    f = pd.read_parquet(FLOWS).sort_index().dropna(how="all")
    lines = [f"기준일 {f.index[-1].date()} (+ 순매수 / − 순매도)"]
    for mkt in ("KOSPI", "KOSDAQ"):
        row = []
        for inv, name in (("foreign", "외국인"), ("inst", "기관"), ("retail", "개인")):
            c = f"{mkt}_{inv}"
            if c not in f.columns:
                continue
            s = f[c] / 1e8
            row.append(f"{name} 1일 {_won(s.iloc[-1])} · 5일 {_won(s.iloc[-5:].sum())} · 20일 {_won(s.iloc[-20:].sum())}")
        lines.append(f"{mkt}: " + " | ".join(row))
    return "\n".join(lines)


# ── 4·5. 섹터 현황과 종목 후보 ──────────────────────────────────────
def _stock_flows():
    """종목별 외국인+기관 5일·20일 순매수(억원). data/stocks/flow 없으면 빈 dict."""
    files = sorted(STOCK_FLOW_DIR.glob("*.parquet"))[-2:]
    if not files:
        return {}
    df = pd.concat([pd.read_parquet(p) for p in files], ignore_index=True)
    days = sorted(df["date"].unique())
    if len(days) < 5 or (pd.Timestamp.now() - pd.Timestamp(days[-1])).days > 7:
        return {}   # 백필 중이거나 갱신이 멈춘 경우: 오래된 수급을 최근 것으로 쓰지 않음
    df["net"] = (df["foreign"] + df["inst"]) / 1e8
    d5 = df[df["date"].isin(days[-5:])].groupby("ticker")["net"].sum()
    d20 = df[df["date"].isin(days[-20:])].groupby("ticker")["net"].sum()
    return {t: (d5.get(t, 0.0), d20.get(t, 0.0)) for t in set(d5.index) | set(d20.index)}


def sectors_and_candidates():
    """섹터 현황 + 종목 후보.
    후보는 '추세의 질' 점수(stock_quality.py: 낮은 변동성·52주 고점 근접, 국면별 비중) 상위.
    2011~2026 검증에서 단기 급등·RRG 상대강도 상위는 이후 덜 올랐으므로 후보 선정에 쓰지 않는다."""
    from stock_quality import quality_scores
    sig = json.loads(SIGNALS_JSON.read_text(encoding="utf-8"))
    sectors = {k: v for k, v in sig.get("sectors", {}).items() if k != "미분류"}
    srrg = sig.get("sector_rrg", {})
    # 여러 섹터에 속한 종목은 목록 내 상대 위치가 가장 앞인(핵심 구성원에 가까운) 섹터로 표시
    info, pos = {}, {}
    for sname, s in sectors.items():
        cands = s.get("candidates", [])
        for i, x in enumerate(cands):
            rel = i / max(len(cands), 1)
            if x["code"] not in pos or rel < pos[x["code"]]:
                pos[x["code"]] = rel
                info[x["code"]] = {**x, "sector": sname}

    q = quality_scores()
    meta = q.attrs
    q = q[q.index.isin(info.keys())].copy()
    q["sector"] = [info[c]["sector"] for c in q.index]
    q["name"] = [info[c]["name"] for c in q.index]

    # 섹터 현황: 섹터 내 유니버스 종목의 점수 중앙값 순 (5일 수익률·RRG는 참고)
    rows = []
    for sname, s in sectors.items():
        qs = q[q["sector"] == sname]
        rows.append({"sector": sname, "score": qs["score"].median() if len(qs) else np.nan, "n": len(qs),
                     "r5": s.get("sector_ret_5d"), "rise": s.get("rising_ratio"),
                     "r60": qs["r60"].median() if len(qs) else np.nan,
                     "q": srrg.get(sname, {}).get("quadrant", "")})
    sec = pd.DataFrame(rows).sort_values("score", ascending=False, na_position="last")
    sec_lines = ["섹터 | 추세의 질 점수(중앙값) | 유니버스 종목 수 | 5일 | 60일(중앙값) | 상승 종목 비율 | RRG 사분면(참고)"]
    for r in sec.itertuples():
        sec_lines.append(f"{r.sector} | {_f(r.score, 0)} | {r.n} | {_f(r.r5, 1, True)}% | {_f(r.r60, 1, True)}% | "
                         f"{(r.rise or 0) * 100:.0f}% | {r.q}")

    sflow = {}
    try:
        sflow = _stock_flows()
    except Exception as e:
        logger.warning(f"종목별 수급 로드 실패(무시): {e}")

    picked, per = [], {}
    for code, r in q.iterrows():
        if per.get(r["sector"], 0) >= PER_SECTOR:
            continue
        picked.append(code)
        per[r["sector"]] = per.get(r["sector"], 0) + 1
        if len(picked) >= N_CANDIDATES:
            break

    head = ("종목(코드) | 섹터 | 점수 | 변동성(60일, 연율) | 52주 고점 대비 | 20일 | 60일 | 거래대금(20일 평균) | RRG(참고)"
            + (" | 외국인+기관 5일/20일" if sflow else ""))
    lines = [head]
    for code in picked:
        r = q.loc[code]
        line = (f"{r['name']}({code}) | {r['sector']} | {r['score']:.0f} | {r['vol60']:.0f}% | {(r['hi52'] - 1) * 100:+.1f}% | "
                f"{r['r20']:+.1f}% | {r['r60']:+.1f}% | {_amt(r['avgval'])} | {info[code].get('quadrant', '')}")
        if sflow:
            a, b = sflow.get(code, (0.0, 0.0))
            line += f" | {_won(a)} / {_won(b)}"
        lines.append(line)
    note = (f"점수 = 낮은 변동성 백분위 × {meta['w_lowvol']:.2f} + 52주 고점 근접 백분위 × {1 - meta['w_lowvol']:.2f} "
            f"(현재 국면 {meta['phase']}, 기준일 {meta['as_of']}, 거래대금 상위 {meta['universe']}종목 안에서 계산). "
            "2011~2026 검증: 점수 상위 30종목의 60일 후 초과수익 평균 +2.2%, 승률 63%. "
            "같은 검증에서 최근 20~60일 급등 종목과 RRG 상대강도 상위 종목은 이후 덜 올랐음.")
    return "\n".join(sec_lines), note + "\n" + "\n".join(lines), set(picked), sig.get("updated_at", "")


# ── 4·5'. 시장 판정 → 업종 순위 → 종목 후보 (stock_score.py, focus.py) ─────────────
PICKS_JSON = BASE / "docs/data/picks.json"
FOCUS_JSON = BASE / "docs/data/focus.json"


def selection_blocks():
    """시장 판정(picks.json) → 업종 순위 → 상위 업종의 종목 후보(focus.json).
    반환: (시장 텍스트, 업종 텍스트, 종목 텍스트, 종목코드 집합).
    두 파일 중 하나라도 없거나 5일 넘게 오래되면 예외 → 기존 sectors_and_candidates()로 대체."""
    j = json.loads(PICKS_JSON.read_text(encoding="utf-8"))
    f = json.loads(FOCUS_JSON.read_text(encoding="utf-8"))
    for name, x in (("picks.json", j), ("focus.json", f)):
        if (pd.Timestamp.now() - pd.Timestamp(x["as_of"])).days > 5:
            raise RuntimeError(f"{name} 기준일 {x['as_of']} — 오래됨")
    pc = lambda v, nd=1: "—" if v is None else f"{v * 100:+.{nd}f}%"
    p100 = lambda v: "—" if v is None else f"{round(v * 100)}"

    # 1) 시장
    g, G = j["regime"], f.get("gate") or {}
    X = g.get("exposure")
    X = float(X) if X is not None else (1.0 if g.get("up") else 0.0)
    lab = g.get("label") or ("Risk-On" if X >= 0.7 else "Risk-Off" if X <= 0.3 else "Neutral")
    ens = g.get("ens") or {}
    hold = f.get("status") == "hold"
    state = "보유 중" if hold else ("조건 충족 — 다음 거래일 매수" if G.get("active") else "대기 — 시장 조건 미충족, 현금 보유")
    market = [f"기준일 {j['as_of']} 장 마감 / Reflex {g.get('stage')}단계({g.get('name')})",
              f"판정: {lab} — Equity Exposure(주식 비중) {X:.0%}, 현금 {1 - X:.0%}"
              + (f" (Reflex 기준값 조합 {ens.get('n')}개 중 {ens.get('n_up')}개가 Risk-On)" if ens else "")
              + ". 주식 비중은 10%p 이상 바뀔 때만 조정",
              f"매매 조건: Fundamentals {G.get('F')} (기준 {G.get('F_min')} 이상), Momentum {G.get('M')} (기준 {G.get('M_min')} 이상) → 상태: {state}",
              "근거(워크포워드 검증 2015~2026, 거래비용 포함): 기준값 2,430개 조합의 Risk-On 비율만큼 주식을 보유한 방식이 "
              "연 12.6%, Sharpe 0.99, 최대 낙폭 −19%로 시장 보유(연 8.6%, Sharpe 0.48, −46%)보다 나았음. "
              "수익 우위는 2026년을 빼면 연 2~3%p이고 주된 효과는 하락장 방어."]

    # 2) 업종
    prm = f.get("params") or {}
    K, SHOW = prm.get("k", 2), prm.get("show", 3)
    S = f.get("sectors_all") or f.get("sectors") or []
    sec = ["순위 | 업종 | 6개월 상대강도(시장 대비) | 업종 이익 1년 증가 | 종목 수 | 구분"]
    for x in S:
        kind = "매매 대상 업종" if x.get("pick") else ("후보 업종" if x.get("show", x.get("rank", 99) <= SHOW) else "")
        sec.append(f"{x['rank']} | {x['s']} | {pc(x.get('rs6'))} | {pc(x.get('segE'), 0)} | {x['n']} | {kind}")
    sec.append(f"순위 = 6개월 상대강도(업종 시총가중 수익 − 거래대금 상위 600종목 시총가중 수익) 순위 + 업종 이익 증가율(1년) 순위. "
               f"상위 {SHOW}개 업종에서 종목을 고르고, 실제 매매는 상위 {K}개 업종의 1위 종목만 함. "
               "단기 회전(RRG)은 검증에서 효과가 없거나 반대였음.")

    # 3) 종목
    rank = {x["s"]: x.get("rank", 99) for x in S}
    lst = (f.get("holdings") if hold else f.get("picks")) or []
    trade = {x["t"] for x in lst if x.get("t")}
    head = ("종목(코드) | 업종(업종 순위) | 업종 내 순위 | Score | 업종 내 종합 | Quality·Trend·Low Vol | 목표가 상향↑·하향↓/증권사(3개월) | "
            "52주 고점 대비 | 1개월 | 1년 EPS 증가 | 구분")
    lines, codes = [head], set()

    def row(p, order):
        rv = f"{p.get('n_up') or 0}↑ {p.get('n_dn') or 0}↓ / {p.get('cov')}곳" if p.get("cov") else "리포트 없음"
        kind = ("보유" + (f" (편입 후 {pc(p.get('since'))})" if p.get("since") is not None else "")) if (hold and p["t"] in trade) \
            else ("매매 대상" if p["t"] in trade else "후보")
        s_ = p.get("s") or "—"
        return (f"{p['n']}({p['t']}) | {s_}({rank.get(s_, '—')}위) | {order} | {p100(p.get('score'))} | {p100(p.get('comp'))} | "
                f"{p100(p.get('q'))}·{p100(p.get('tr'))}·{p100(p.get('lv'))} | {rv} | {pc((p.get('hi52') or 1) - 1)} | {pc(p.get('r21'))} | "
                f"{pc(p.get('eg'), 0)} | {kind}")
    cands = f.get("candidates") or {}
    for s_ in sorted(cands, key=lambda k: rank.get(k, 99)):
        for i, p in enumerate(cands[s_]):
            codes.add(p["t"])
            lines.append(row(p, i + 1))
    for p in lst:                      # 업종 순위가 밀려 후보 표에 없는 보유 종목
        if p.get("t") and p["t"] not in codes and "score" in p:
            codes.add(p["t"])
            lines.append(row(p, "—"))
    note = (f"업종 순위 상위 {SHOW}개 업종의 업종 내 Score 상위 {prm.get('n_cand', 5)}종목씩. Score = 업종 내 종합 ½ + 목표가 상향 우위 ½ (0~100). "
            "업종 내 종합은 Quality(흑자 여부·이익수익률·1년 EPS 증가율·60일 외국인+기관 순매수), Trend(52주 고점 근접·최근 1개월 급등 회피), "
            "Low Vol(60일 변동성 낮음)의 업종 내 백분위 평균. 구분이 '매매 대상'인 종목(상위 2개 업종의 1위)만 실제 매매 대상이고 나머지는 차순위 후보. "
            "규칙: 매매 조건이 충족될 때만 보유, 월 1회 교체, 보유 종목의 목표가가 하향 우위로 바뀌면 교체, 조건이 깨지면 전량 매도. "
            "목표가 하향 우위(하향 건수 > 상향 건수) 종목은 업종 내 순위가 높아도 매수 대상에서 제외. "
            "검증(2012.1~2026.10, 거래비용 포함): 연 12.9%, 최대 낙폭 −35% (같은 조건의 코스피 연 11.4%, −20%). 개별 거래 승률 약 50%, "
            "목표가 상향 상위 20%가 하위 20%보다 60일 수익 +2.7~3.5%p 높았음. 2012~18 구간은 지수와 비슷했음. "
            + (f"현재 주식 비중 {X:.0%}"
               + (" — 이 목록은 대기 명단이며 매수 권고가 아님." if X <= 0.3 else " — 비중 범위 안에서 분할로 다룰 것." if X < 0.7 else ".")))
    return "\n".join(market), "\n".join(sec), note + "\n" + "\n".join(lines), codes


# ── 6. 위험 (risk.py) ────────────────────────────────────────────────
RISK_JSON = BASE / "docs/data/risk.json"


def risk_block():
    """docs/data/risk.json → 텍스트. 없거나 focus.json과 기준일이 다르면 None."""
    try:
        r = json.loads(RISK_JSON.read_text(encoding="utf-8"))
        f = json.loads(FOCUS_JSON.read_text(encoding="utf-8"))
        if r.get("as_of") != f.get("as_of"):
            return None
    except Exception as e:
        logger.warning(f"risk.json 읽기 실패(생략): {e}")
        return None
    pv = lambda v, nd=0: "—" if v is None else f"{v * 100:.{nd}f}%"
    sg = lambda v, nd=1: "—" if v is None else f"{v * 100:+.{nd}f}%"
    ls = lambda v, nd=1: "—" if v is None else f"-{v * 100:.{nd}f}%"
    b2 = lambda v: "—" if v is None else f"{v:.2f}"
    M, P, ST = r.get("market") or {}, r.get("portfolio") or {}, r.get("stocks") or {}
    out = [f"기준일 {r['as_of']} 장 마감 / 최근 {r.get('window')}거래일 수익 분포 기준, 시장 = {r.get('bench')}. 과거 분포에 근거한 추정이며 손실의 상한이 아님.",
           f"시장: 변동성(60일, 연율) {pv(M.get('vol60'))}, 1일 VaR 95% {ls(M.get('var95'))}, 1년 최대 낙폭 {sg(M.get('mdd'), 0)}"]
    secs = [f"{s} 변동성 {pv(x.get('vol60'))}·Beta {b2(x.get('beta'))}·1년 최대 낙폭 {sg(x.get('mdd'), 0)}"
            for s in r.get("show") or [] for x in [(r.get("sectors") or {}).get(s)] if x]
    if secs:
        out.append("상위 업종: " + " / ".join(secs))
    ps = P.get("stats")
    if ps:
        out.append(f"매매 대상({' + '.join(P.get('names') or [])}, 같은 금액씩): 변동성 {pv(ps.get('vol60'))}, Beta {b2(ps.get('beta'))}, "
                   f"급락 구간 민감도 {b2(ps.get('cbeta'))}, "
                   f"1일 VaR 95% {ls(ps.get('var95'))} · 99% {ls(ps.get('var99'))}, Expected Shortfall 95% {ls(ps.get('es95'))}, "
                   f"1년 최대 낙폭 {sg(ps.get('mdd'), 0)}, 두 종목 상관 {b2(P.get('pair_corr'))}")
    out.append("급락 구간 민감도 = 과거 급락 구간들에서 시장 낙폭 대비 빠진 비율. 250일 Beta가 낮아도 이 값이 1에 가까우면 급락 때는 시장만큼 빠졌다는 뜻이므로, "
               "시장 급락 시 손실을 말할 때는 Beta가 아니라 이 값과 과거 급락 구간 손실을 쓸 것.")
    out.append("종목(코드) | 변동성(60일) | Beta | 급락 구간 민감도 | 1일 VaR 95% | 1년 최대 낙폭 | 시장 최악 10일 평균 | 종목 고유 변동 비율")
    for t in ((r.get("corr") or {}).get("tickers") or list(ST)):
        x = ST.get(t)
        if x:
            out.append(f"{x.get('n')}({t}) | {pv(x.get('vol60'))} | {b2(x.get('beta'))} | {b2(x.get('cbeta'))} | {ls(x.get('var95'))} | {sg(x.get('mdd'), 0)} | "
                       f"{sg(x.get('tail'))} | {pv((x.get('factor') or {}).get('spec'))}")
    for e in r.get("stress") or []:
        parts = [f"시장 {sg(e.get('mkt'))}"] + [f"{s} {sg(v)}" for s, v in (e.get("sectors") or {}).items()]
        if P.get("tickers"):
            parts.append(f"매매 대상 {sg(e.get('port'))}")
        out.append(f"과거 급락 구간 — {e['name']} ({e['start']}~{e['end']}): " + ", ".join(parts))
    warn = [f"{c['label']} {c['value']} ({c['note']})" for c in r.get("checks") or [] if c.get("status") == "warn"]
    out.append("매매 전 점검: " + ("주의 — " + " / ".join(warn) if warn else "주의 항목 없음"))
    return "\n".join(out)


def domestic_context():
    """(프롬프트용 국내 컨텍스트 텍스트, 후보 종목 코드 집합)."""
    blocks, codes = [], set()
    for title, fn in (("국내 시장 국면 (Reflexivity 9단계)", regime_block),
                      ("국내 시장 폭", breadth_block),
                      ("국내 시장 수급 (투자자별 순매수)", flows_block)):
        try:
            blocks.append(f"=== {title} ===\n{fn()}")
        except Exception as e:
            logger.warning(f"{title} 생성 실패(생략): {e}")
    try:
        gate_text, sec_text, cand_text, codes = selection_blocks()
        blocks.append(f"=== 시장 판정 (Market) ===\n{gate_text}")
        blocks.append(f"=== 업종 순위 (Sector, KRX 업종) ===\n{sec_text}")
        blocks.append(f"=== 종목 후보 (Stock, 상위 업종의 업종 내 Score 순) ===\n{cand_text}")
        rb = risk_block()
        if rb:
            blocks.append(f"=== 위험 (Risk, 상위 업종·후보 종목·매매 대상) ===\n{rb}")
    except Exception as e:
        logger.warning(f"시장·업종·종목 블록 실패 → 기존 후보 방식 사용: {e}")
        try:
            sec_text, cand_text, codes, upd = sectors_and_candidates()
            blocks.append(f"=== 섹터 현황 (추세의 질 점수 순, signals.json {upd}) ===\n{sec_text}")
            blocks.append(f"=== 종목 후보 (추세의 질 점수 상위 {N_CANDIDATES}, 섹터당 최대 {PER_SECTOR}) ===\n{cand_text}")
        except Exception as e2:
            logger.warning(f"섹터·후보 생성 실패(생략): {e2}")
    logger.info(f"국내 컨텍스트: 블록 {len(blocks)}개, 후보 {len(codes)}종목")
    return "\n\n".join(blocks), codes


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    text, codes = domestic_context()
    print(text)
    print(f"\n후보 {len(codes)}종목, {len(text)}자")
