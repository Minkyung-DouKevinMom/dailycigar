import os
import pandas as pd
import streamlit as st

from modules.common.dbutil import get_conn, get_db_path, get_table_columns, pick_col, has_table
from modules.common.fmt import fmt_krw, fmt_count
from modules.common.sales_query import load_retail_sales, load_wholesale_sales
from modules.common.store_scope import render_store_scope, render_scope_note, is_store_scoped
from modules.common.upload_status import render_retail_upload_status
from modules.dashboard.month_cumulative import render_month_cumulative
from modules.dashboard.sales_trend import render_sales_trend
from modules.dashboard.channel_share import render_channel_share
from modules.dashboard.weekday_pattern import render_weekday_pattern
from modules.dashboard.monthly_target import render_target_summary_line
from modules.dashboard.dashboard_finance_summary import get_month_summary
from modules.dashboard.stock_alert import render_stock_depletion
from modules.dashboard.kpi_summary import summarize_kpis, split_period, format_delta_pct, format_delta_count
from modules.common.theme import inject_global_theme, render_sidebar

st.set_page_config(page_title="Daily Cigar DB", layout="wide")
inject_global_theme()


# =========================
# 공통
# =========================


def metric_with_caption(column, label: str, value: str, caption: str, delta: str | None = None):
    column.metric(label, value, delta=delta)
    column.caption(caption)


def get_product_name_map(conn) -> dict:
    result = {}

    if has_table(conn, "product_mst"):
        cols = get_table_columns(conn, "product_mst")
        if "product_code" in cols:
            name_col = pick_col(cols, ["product_name", "product_nm", "name"])
            if name_col:
                sql = f"""
                    SELECT
                        TRIM(COALESCE(product_code, '')) AS product_code,
                        TRIM(COALESCE({name_col}, '')) AS product_name
                    FROM product_mst
                """
                df = pd.read_sql_query(sql, conn)
                if not df.empty:
                    df["product_code"] = df["product_code"].astype(str).str.strip()
                    df["product_name"] = df["product_name"].astype(str).str.strip()
                    df = df[(df["product_code"] != "") & (df["product_name"] != "")]
                    result.update(dict(zip(df["product_code"], df["product_name"])))

    if has_table(conn, "non_cigar_product_mst"):
        cols = get_table_columns(conn, "non_cigar_product_mst")
        if "product_code" in cols:
            name_col = pick_col(cols, ["product_name", "product_nm", "name"])
            if name_col:
                sql = f"""
                    SELECT
                        TRIM(COALESCE(product_code, '')) AS product_code,
                        TRIM(COALESCE({name_col}, '')) AS product_name
                    FROM non_cigar_product_mst
                """
                df = pd.read_sql_query(sql, conn)
                if not df.empty:
                    df["product_code"] = df["product_code"].astype(str).str.strip()
                    df["product_name"] = df["product_name"].astype(str).str.strip()
                    df = df[(df["product_code"] != "") & (df["product_name"] != "")]
                    for code, name in zip(df["product_code"], df["product_name"]):
                        if code not in result:
                            result[code] = name

    return result


# =========================
# DB 다운로드
# =========================
def render_db_download_section():
    st.subheader("DB 다운로드")

    if not os.path.exists(get_db_path()):
        st.error(f"DB 파일을 찾을 수 없습니다: {get_db_path()}")
        return

    try:
        with open(get_db_path(), "rb") as f:
            db_bytes = f.read()

        st.download_button(
            label="현재 DB 다운로드",
            data=db_bytes,
            file_name="cigar.db",
            mime="application/octet-stream",
            use_container_width=True,
        )
        st.caption("현재 사용 중인 cigar.db 파일을 바로 다운로드합니다.")
    except Exception as e:
        st.error(f"DB 다운로드 파일 준비 중 오류: {e}")


# =========================
# 매출 로딩
# =========================
def get_retail_month_data(conn, date_from: str, date_to: str, store_code: str | None = None) -> pd.DataFrame:
    """소매 데이터 (정본: modules.common.sales_query.load_retail_sales) → 홈 화면 컬럼명. store_code=None 은 전체."""
    cols = ["dt", "sales_amount", "margin_amount", "customer_name",
            "sales_type", "product_code", "product_name", "qty", "unit_price"]
    df = load_retail_sales(conn, date_from, date_to, store_code=store_code)
    if df.empty:
        return pd.DataFrame(columns=cols)
    df = df.rename(columns={"net_sales_amount": "sales_amount", "retail_gross_profit_krw": "margin_amount"})
    df["dt"] = pd.to_datetime(df["sale_date"], errors="coerce")
    # 상품명이 비어 있으면 마스터에서 보완
    name_map = get_product_name_map(conn)
    missing = df["product_name"].eq("") & df["product_code"].ne("")
    df.loc[missing, "product_name"] = df.loc[missing, "product_code"].map(name_map).fillna("")
    df["sales_type"] = "소매"
    df = df.dropna(subset=["dt"])
    # 매출 0이지만 원가가 있는 라인(무상 제공 등)은 이익에 영향을 주므로 남긴다 — 다른 화면과 이익 합계 일치
    df = df[(df["sales_amount"] != 0) | (df["margin_amount"] != 0)].copy()
    return df[cols]

def get_wholesale_month_data(conn, date_from: str, date_to: str) -> pd.DataFrame:
    """도매 데이터 (정본: modules.common.sales_query.load_wholesale_sales) → 홈 화면 컬럼명."""
    cols = ["dt", "sales_amount", "margin_amount", "customer_name",
            "sales_type", "product_code", "product_name", "qty", "unit_price"]
    df = load_wholesale_sales(conn, date_from, date_to)
    if df.empty:
        return pd.DataFrame(columns=cols)
    df = df.rename(columns={
        "net_sales_amount": "sales_amount",
        "gross_profit_krw": "margin_amount",
        "partner_name": "customer_name",
    })
    df["dt"] = pd.to_datetime(df["sale_date"], errors="coerce")
    name_map = get_product_name_map(conn)
    missing = df["product_name"].eq("") & df["product_code"].ne("")
    df.loc[missing, "product_name"] = df.loc[missing, "product_code"].map(name_map).fillna("")
    df["sales_type"] = "도매"
    df = df.dropna(subset=["dt"])
    # 매출 0이지만 원가가 있는 라인(무상 제공 등)은 이익에 영향을 주므로 남긴다 — 다른 화면과 이익 합계 일치
    df = df[(df["sales_amount"] != 0) | (df["margin_amount"] != 0)].copy()
    return df[cols]


def load_period_sales(conn, date_from: str, date_to: str, store_code: str | None = None) -> pd.DataFrame:
    """소매+도매. 매장을 고르면(store_code) 그 매장 소매만 — 도매는 매장 구분이 없어 제외."""
    frames = []

    retail_df = get_retail_month_data(conn, date_from, date_to, store_code)
    wholesale_df = (
        pd.DataFrame() if is_store_scoped(store_code) else get_wholesale_month_data(conn, date_from, date_to)
    )

    if not retail_df.empty:
        frames.append(retail_df)
    if not wholesale_df.empty:
        frames.append(wholesale_df)

    if not frames:
        return pd.DataFrame(
            columns=[
                "dt", "sales_amount", "margin_amount", "customer_name",
                "sales_type", "product_code", "product_name", "qty", "unit_price"
            ]
        )

    return pd.concat(frames, ignore_index=True)


# =========================
# 장기 미판매 재고
# =========================
def get_current_stock_df(conn) -> pd.DataFrame:
    if not has_table(conn, "product_mst"):
        return pd.DataFrame(columns=["product_code", "product_name", "size_name", "current_stock"])

    sql = """
        SELECT
            p.product_code,
            p.product_name,
            p.size_name,
            COALESCE(si.total_in, 0)
            - COALESCE(rs.retail_out, 0)
            - COALESCE(ws.wholesale_out, 0)
            - COALESCE(so.other_out, 0) AS current_stock
        FROM product_mst p
        LEFT JOIN (
            SELECT i.product_code, SUM(i.import_unit_qty) AS total_in
            FROM import_item i JOIN import_batch b ON i.batch_id = b.id
            WHERE b.import_date <= date('now')
            GROUP BY i.product_code
        ) si ON p.product_code = si.product_code
        LEFT JOIN (
            SELECT product_code, SUM(qty) AS retail_out
            FROM retail_sales WHERE category = 'CIGAR'
            GROUP BY product_code
        ) rs ON p.product_code = rs.product_code
        LEFT JOIN (
            SELECT pm.product_code, SUM(ws.qty) AS wholesale_out
            FROM wholesale_sales ws JOIN product_mst pm ON ws.cigar_product_id = pm.id
            WHERE ws.item_type = 'cigar'
            GROUP BY pm.product_code
        ) ws ON p.product_code = ws.product_code
        LEFT JOIN (
            SELECT product_code, SUM(qty) AS other_out
            FROM stock_out GROUP BY product_code
        ) so ON p.product_code = so.product_code
        WHERE p.use_yn = 'Y'
    """
    try:
        df = pd.read_sql_query(sql, conn)
    except Exception:
        return pd.DataFrame(columns=["product_code", "product_name", "size_name", "current_stock"])

    df["current_stock"] = pd.to_numeric(df["current_stock"], errors="coerce").fillna(0)
    return df


def get_last_sale_date_map(conn) -> pd.DataFrame:
    if not has_table(conn, "retail_sales") and not has_table(conn, "wholesale_sales"):
        return pd.DataFrame(columns=["product_code", "last_sale_date"])

    sql = """
        SELECT product_code, MAX(sale_date) AS last_sale_date FROM (
            SELECT product_code, sale_date FROM retail_sales WHERE category = 'CIGAR'
            UNION ALL
            SELECT pm.product_code, w.sale_date
            FROM wholesale_sales w JOIN product_mst pm ON w.cigar_product_id = pm.id
            WHERE w.item_type = 'cigar'
        )
        GROUP BY product_code
    """
    try:
        return pd.read_sql_query(sql, conn)
    except Exception:
        return pd.DataFrame(columns=["product_code", "last_sale_date"])


def calc_long_unsold_stock(
    conn, today: pd.Timestamp, threshold_days: int = 60, stock_df: pd.DataFrame | None = None
) -> pd.DataFrame:
    """현재고 > 0 인데 threshold_days일 이상(또는 판매 이력 자체가 없는) 상품 목록."""
    if stock_df is None:
        stock_df = get_current_stock_df(conn)
    if stock_df.empty:
        return pd.DataFrame()

    in_stock = stock_df[stock_df["current_stock"] > 0].copy()
    if in_stock.empty:
        return pd.DataFrame()

    last_sale_df = get_last_sale_date_map(conn)
    merged = in_stock.merge(last_sale_df, on="product_code", how="left")
    merged["last_sale_date"] = pd.to_datetime(merged["last_sale_date"], errors="coerce")
    merged["days_since_sale"] = (today - merged["last_sale_date"]).dt.days
    merged["days_since_sale"] = merged["days_since_sale"].fillna(999999).astype(int)

    flagged = merged[merged["days_since_sale"] >= threshold_days].copy()
    flagged = flagged.sort_values("days_since_sale", ascending=False)
    return flagged[
        ["product_code", "product_name", "size_name", "current_stock", "last_sale_date", "days_since_sale"]
    ]


# =========================
# 화면
# =========================
st.title("Daily Cigar 운영 관리 시스템")

render_sidebar(active="HOME")

conn = get_conn()

try:
    # 소매 매출 업로드 현황 (누락 방지용 상단 배너)
    render_retail_upload_status(conn, lookback_days=30)

    today = pd.Timestamp.today().normalize()

    # 매장 선택 (매장이 2곳 이상일 때만 표시, 기본 = 전체)
    _sc1, _sc2 = st.columns([3, 1])
    with _sc2:
        store_code = render_store_scope(key="home_store")
    scoped = is_store_scoped(store_code)

    # 이번 달 목표 진행률 한 줄 요약 (상세 위젯은 대시보드) — 목표는 회사 전체 기준이라 '전체'일 때만
    if not scoped:
        render_target_summary_line(conn, today.year, today.month, get_month_summary(conn, today.year, today.month))

    month_start = today.replace(day=1)
    last_30_start = today - pd.Timedelta(days=29)
    compare_period_start = today - pd.Timedelta(days=59)  # KPI 증감 비교용: 최근 30일 + 이전 30일

    last_30_df = load_period_sales(
        conn,
        last_30_start.strftime("%Y-%m-%d"),
        today.strftime("%Y-%m-%d"),
        store_code,
    )

    sales_df = load_period_sales(
        conn,
        compare_period_start.strftime("%Y-%m-%d"),
        today.strftime("%Y-%m-%d"),
        store_code,
    )

    # 전체 기간 그래프용 데이터
    all_time_df = load_period_sales(conn, "2000-01-01", today.strftime("%Y-%m-%d"), store_code)

    # 재고는 매장 구분 없이 합산하므로 소진 예측에는 항상 전 매장 판매 속도를 쓴다
    stock_sales_df = (
        load_period_sales(conn, last_30_start.strftime("%Y-%m-%d"), today.strftime("%Y-%m-%d"))
        if scoped else last_30_df
    )

    card_df = last_30_df.copy()
    prior_df = split_period(sales_df, today, window_days=30)[1]
    cur = summarize_kpis(card_df)
    prev = summarize_kpis(prior_df)

    prior_start = today - pd.Timedelta(days=59)
    prior_end = today - pd.Timedelta(days=30)
    # 물결표는 마크다운에서 취소선(~text~)으로 해석되므로 이스케이프해서 그대로 보이게 한다
    st.caption(
        f"계산기간: {last_30_start.strftime('%Y-%m-%d')}\\~{today.strftime('%Y-%m-%d')}  |  "
        f"증감 비교 대상: 이전 30일 {prior_start.strftime('%Y-%m-%d')}\\~{prior_end.strftime('%Y-%m-%d')}"
    )
    render_scope_note(store_code)

    k1, k2, k3, k4 = st.columns(4)
    metric_with_caption(
        k1,
        "최근 30일 매출",
        fmt_krw(cur["sales"]),
        f"소매: {fmt_krw(cur['retail_sales'])}, 도매: {fmt_krw(cur['wholesale_sales'])}",
        delta=format_delta_pct(cur["sales"], prev["sales"]),
    )
    metric_with_caption(
        k2,
        "최근 30일 마진",
        fmt_krw(cur["margin"]),
        f"마진율 {cur['margin_rate']:.1f}%  ·  소매: {fmt_krw(cur['retail_margin'])}, 도매: {fmt_krw(cur['wholesale_margin'])}",
        delta=format_delta_pct(cur["margin"], prev["margin"]),
    )
    metric_with_caption(
        k3,
        "거래건수",
        fmt_count(cur["deal_count"]),
        f"소매: {cur['retail_count']:,}건, 도매: {cur['wholesale_count']:,}건",
        delta=format_delta_count(cur["deal_count"], prev["deal_count"]),
    )
    metric_with_caption(
        k4,
        "객단가",
        fmt_krw(cur["avg_ticket"]),
        "최근 30일 매출 ÷ 거래건수",
        delta=format_delta_pct(cur["avg_ticket"], prev["avg_ticket"]),
    )

    st.divider()

    left, right = st.columns([2, 1])

    with left:
        st.subheader("전체 기간 매출 추이")
        # 일/주/월 전환 가능한 추이 차트 (modules.dashboard.sales_trend, all_time_df 재사용)
        render_sales_trend(all_time_df, today)

        # 요일별 평균 매출 패턴 (최근 13주 소매 기준, all_time_df 재사용)
        render_weekday_pattern(all_time_df, today)

    with right:
        st.subheader("최근 30일 채널 비중")
        # 매출 기준 / 마진 기준 도넛 병기 (card_df = 최근 30일, 정본 로더 기반)
        render_channel_share(card_df)

        # 이번 달 vs 지난 달 일자별 누적 매출 (all_time_df 재사용, 추가 조회 없음)
        render_month_cumulative(all_time_df, today)

    st.divider()

    # 현재고는 한 번만 조회해서 소진 임박 / 장기 미판매 두 섹션이 함께 사용
    stock_df = get_current_stock_df(conn)

    # 재고 소진 임박 (최근 30일 판매 속도 기준) — 재고는 전 매장 합산이라 전 매장 판매로 계산
    if scoped:
        st.caption("※ 재고는 매장 구분 없이 합산 관리하므로 아래 재고 섹션은 매장 선택과 관계없이 전체 기준입니다.")
    render_stock_depletion(stock_df, stock_sales_df, today)

    st.markdown("")

    st.markdown("**📦 장기 미판매 재고**")
    st.caption("현재고가 있으나 60일 이상 판매 이력이 없는 상품 (판매 이력이 아예 없는 상품 포함)")
    unsold_df = calc_long_unsold_stock(conn, today, threshold_days=60, stock_df=stock_df)
    if unsold_df.empty:
        st.success("60일 이상 미판매 재고가 없습니다.")
    else:
        view = unsold_df.head(10).copy()
        view["last_sale_date"] = view["last_sale_date"].apply(
            lambda x: x.strftime("%Y-%m-%d") if pd.notna(x) else "판매이력없음"
        )
        view["days_since_sale"] = view["days_since_sale"].apply(
            lambda x: "판매이력없음" if x >= 999999 else f"{x}일"
        )
        st.dataframe(
            view.rename(columns={
                "product_code": "상품코드",
                "product_name": "상품명",
                "size_name": "사이즈",
                "current_stock": "현재고",
                "last_sale_date": "마지막 판매일",
                "days_since_sale": "경과일수",
            }),
            use_container_width=True,
            hide_index=True,
        )
        if len(unsold_df) > 10:
            st.caption(f"총 {len(unsold_df):,}건 중 상위 10건 표시")

    st.divider()

    render_db_download_section()

    st.caption("왼쪽 사이드바에서 상세 페이지를 선택하세요.")

finally:
    conn.close()