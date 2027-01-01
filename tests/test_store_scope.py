"""
매장 필터(전체 / 매장별) 회귀 테스트.

대시보드·홈·재무·분석 화면 로더에 store_code 를 주면
  - 소매는 정본 load_retail_sales(store_code=...) 와 같은 값,
  - 도매·지출은 매장 구분이 없으므로 0(제외),
store_code 를 생략(None)하면 지금까지와 같은 전체 값이어야 한다.

실데이터는 아직 망포점뿐이라, DB 사본에서 최근 한 달 주문의 절반을 영통점으로 옮겨 검증한다
(세션 공용 사본과 분리된 별도 사본이라 다른 테스트에 영향 없음).
"""
from __future__ import annotations

import shutil
import sqlite3

import pandas as pd
import pytest

import db
from modules.common import sales_query as sq
from modules.common.dates import month_range

TOL = 1.0
STORE_A = db.STORE_DEFAULT  # 망포
STORE_B = "영통"


@pytest.fixture(scope="module")
def scoped(db_path, tmp_path_factory):
    """(conn, year, month): 망포 판매가 있는 최근 월의 짝수 주문번호를 영통점으로 옮긴 사본."""
    db.init_store_tables()
    dst = tmp_path_factory.mktemp("storescope") / "cigar.db"
    shutil.copy2(db_path, dst)
    c = sqlite3.connect(str(dst))
    c.execute(
        "INSERT OR IGNORE INTO store_mst (store_code, store_name, is_active, sort_order) VALUES (?, ?, 1, 99)",
        (STORE_B, "영통점"),
    )
    # 망포점 판매가 있는 최근 월 (망포 폐점·월초처럼 영통만 있는 달은 제외)
    ym = c.execute(
        "SELECT MAX(substr(sale_date, 1, 7)) FROM retail_sales WHERE COALESCE(store_code, ?) = ?",
        (STORE_A, STORE_A),
    ).fetchone()[0]
    if not ym:
        pytest.skip("소매 데이터 없음")
    c.execute(
        "UPDATE retail_sales SET store_code = ? "
        "WHERE substr(sale_date, 1, 7) = ? AND CAST(order_no AS INTEGER) % 2 = 0",
        (STORE_B, ym),
    )
    c.commit()
    moved = c.execute("SELECT COUNT(*) FROM retail_sales WHERE store_code = ?", (STORE_B,)).fetchone()[0]
    if moved == 0:
        pytest.skip("옮길 주문 없음")
    y, m = int(ym[:4]), int(ym[5:7])
    try:
        yield c, y, m
    finally:
        c.close()


def _close(name, got, exp):
    assert abs(float(got) - float(exp)) <= TOL, f"{name}: 화면값 {float(got):,.0f} ≠ 정본 {float(exp):,.0f}"


def _canon(conn, f, t, store):
    r = sq.load_retail_sales(conn, f, t, store_code=store)
    return float(r["net_sales_amount"].sum()), float(r["retail_gross_profit_krw"].sum())


def test_store_parts_sum_to_total(scoped):
    conn, y, m = scoped
    f, t = month_range(y, m)
    total = _canon(conn, f, t, None)
    a = _canon(conn, f, t, STORE_A)
    b = _canon(conn, f, t, STORE_B)
    assert b[0] > 0 and a[0] > 0
    _close("매장합 매출", a[0] + b[0], total[0])
    _close("매장합 이익", a[1] + b[1], total[1])


@pytest.mark.parametrize("store", [STORE_A, STORE_B])
def test_dashboard_month_summary_store(scoped, store):
    import modules.dashboard.dashboard_finance_summary as dfs

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, profit = _canon(conn, f, t, store)
    s = dfs.get_month_summary(conn, y, m, store)
    _close("대시보드 소매매출", s["retail_sales"], sales)
    _close("대시보드 총매출", s["total_sales"], sales)
    _close("대시보드 매출총이익", s["gross_profit"], profit)
    assert s["wholesale_sales"] == 0
    assert s["expense_total"] == 0


def test_dashboard_all_unchanged(scoped):
    """store_code=None(전체)은 기존 결과(소매 전체 + 도매)와 같다."""
    import modules.dashboard.dashboard_finance_summary as dfs

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, _ = _canon(conn, f, t, None)
    w = sq.load_wholesale_sales(conn, f, t)
    s = dfs.get_month_summary(conn, y, m)
    _close("대시보드(전체) 소매매출", s["retail_sales"], sales)
    _close("대시보드(전체) 도매매출", s["wholesale_sales"], w["net_sales_amount"].sum())


def test_dashboard_trends_and_top_products_store(scoped):
    import modules.dashboard.dashboard_finance_summary as dfs

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, profit = _canon(conn, f, t, STORE_B)

    daily = dfs.get_daily_trend(conn, y, m, STORE_B)
    _close("일별 소매", daily["소매매출"].sum(), sales)
    assert daily["도매매출"].sum() == 0

    trend = dfs.get_monthly_trend(conn, months=1, up_to_year=y, up_to_month=m, store_code=STORE_B)
    _close("월별 추이 소매", trend["소매매출"].sum(), sales)

    top = dfs.get_top_products(conn, f, t, limit=10_000, metric="profit", store_code=STORE_B)
    _close("상위제품 이익", top["metric_value"].sum(), profit)

    recent = dfs.get_recent_sales_with_margin(conn, limit=50, store_code=STORE_B)
    r = sq.load_retail_sales(conn, store_code=STORE_B)
    assert len(recent) == min(50, len(r))


def test_home_loader_store(scoped):
    import DAILY_CIGAR as home

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, profit = _canon(conn, f, t, STORE_B)
    df = home.load_period_sales(conn, f, t, STORE_B)
    assert set(df["sales_type"].unique()) <= {"소매"}
    _close("홈 매출", df["sales_amount"].sum(), sales)
    _close("홈 이익", df["margin_amount"].sum(), profit)


def test_period_compare_store(scoped):
    import modules.analytics.period_compare_view as pcv

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, profit = _canon(conn, f, t, STORE_B)
    df = pcv.load_period_sales(conn, f, t, STORE_B)
    summ = pcv.summarize_period(df)
    _close("기간비교 매출", summ["sales"], sales)
    _close("기간비교 이익", summ["profit"], profit)
    assert summ["wholesale_sales"] == 0
    assert summ["orders"] == sq.count_retail_orders(sq.load_retail_sales(conn, f, t, store_code=STORE_B))


def test_finance_sales_profit_store(scoped):
    import modules.finance.finance_sales_profit as fsp

    conn, y, m = scoped
    f, t = month_range(y, m)
    sales, profit = _canon(conn, f, t, STORE_B)
    r, _ = fsp.get_retail_data(conn, f, t, STORE_B)
    w, _ = fsp.get_wholesale_data(conn, f, t, STORE_B)
    _close("재무 소매매출", r["net_sales_amount"].sum(), sales)
    _close("재무 소매이익", r["retail_gross_profit_krw"].sum(), profit)
    assert w.empty


def test_product_profitability_matches_canonical(scoped):
    import modules.finance.finance_product_profitability as fpp

    conn, _, _ = scoped
    r_all = sq.load_retail_sales(conn)
    w_all = sq.load_wholesale_sales(conn)
    _close("제품별 소매매출(전체)", fpp.get_retail(conn)["net_sales_amount"].sum(), r_all["net_sales_amount"].sum())
    _close("제품별 소매이익(전체)", fpp.get_retail(conn)["retail_gross_profit_krw"].sum(), r_all["retail_gross_profit_krw"].sum())
    _close("제품별 도매이익(전체)", fpp.get_wholesale(conn)["retail_gross_profit_krw"].sum(), w_all["gross_profit_krw"].sum())

    r_b = sq.load_retail_sales(conn, store_code=STORE_B)
    _close("제품별 소매이익(영통)", fpp.get_retail(conn, STORE_B)["retail_gross_profit_krw"].sum(), r_b["retail_gross_profit_krw"].sum())
    assert fpp.get_wholesale(conn, STORE_B).empty


def test_brand_and_retail_analysis_store(scoped):
    import modules.analytics.brand_analysis_view as bav
    import modules.analytics.retail_sales_analysis_view as rav

    conn, y, m = scoped
    f, t = month_range(y, m)
    r = sq.load_retail_sales(conn, f, t, store_code=STORE_B)

    cigar_codes = bav.get_cigar_product_codes(conn)
    bdf = bav.get_retail_brand_product_data(conn, f, t, STORE_B)
    bdf = bdf[bdf["product_code"].astype(str).str.strip().str.upper().isin(cigar_codes)]
    rc = r[r["product_code"].str.upper().isin(cigar_codes)]
    _close("브랜드분석 소매매출(영통·시가)", bdf["sales"].sum(), rc["net_sales_amount"].sum())

    adf = rav.get_retail_brand_product_data(conn, f, t, STORE_B)
    _close("소매판매분석 매출(영통)", adf["sales"].sum(), r["net_sales_amount"].sum())


def test_retail_order_key_separates_stores():
    df = pd.DataFrame({
        "sale_date": ["2026-12-22", "2026-12-22", "2026-12-22", "2026-12-23"],
        "store_code": [STORE_A, STORE_B, STORE_A, ""],
        "order_no": ["001", "001", "001", "001"],
    })
    # 같은 날 같은 매장 001 은 1건, 다른 매장 001 은 별도, 다른 날짜도 별도 (빈 매장 = 기본 매장)
    assert sq.count_retail_orders(df) == 3
