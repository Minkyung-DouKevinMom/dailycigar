from typing import Tuple

import pandas as pd
import streamlit as st
import altair as alt

from modules.common.dbutil import get_conn, table_exists, get_table_columns, pick_col
from modules.common.fmt import fmt_krw
from modules.common.dates import month_range, prev_month
from modules.common.sales_query import load_retail_sales, load_wholesale_sales
from modules.common.store_scope import render_store_scope, render_scope_note, is_store_scoped
from modules.dashboard.monthly_target import render_target_widget


# 대시보드는 "순수 판매 성과"만 보여주는 목적이라, 투자비(자산성 구매)·일회성비용
# (인테리어·행정사 수수료 등 매달 반복되지 않는 지출)·물류비처럼 개별 판매와
# 직접 연결되지 않는 지출그룹은 월 지출/영업이익 계산과 최근 지출 목록에서 제외한다.
# 전체 지출(투자비·일회성비용·물류비 포함)은 재무관리 화면에서만 확인한다.
DASHBOARD_EXCLUDED_EXPENSE_GROUPS = {"투자비", "일회성비용", "물류비"}


def fmt_delta_krw(curr, prev) -> str:
    try:
        diff = float(curr) - float(prev)
        if diff > 0:
            return f"+₩{diff:,.0f}"
        if diff < 0:
            return f"-₩{abs(diff):,.0f}"
        return "₩0"
    except Exception:
        return "₩0"


def fmt_pct(value) -> str:
    try:
        return f"{float(value):.1f}%"
    except Exception:
        return "0.0%"


def inject_expense_metric_css():
    st.markdown(
        '''
        <style>
        /* 첫 번째 4개 KPI 카드 중 두 번째 카드(월 지출)만 색상 반전 */
        div[data-testid="stHorizontalBlock"] > div[data-testid="column"]:nth-of-type(2) div[data-testid="stMetricDelta"] svg {
            color: rgb(220, 38, 38) !important;
            fill: rgb(220, 38, 38) !important;
        }
        div[data-testid="stHorizontalBlock"] > div[data-testid="column"]:nth-of-type(2) div[data-testid="stMetricDelta"] > div {
            color: rgb(220, 38, 38) !important;
        }
        div[data-testid="stHorizontalBlock"] > div[data-testid="column"]:nth-of-type(2) div[data-testid="stMetricDelta"][data-streamlit-negative="true"] svg {
            color: rgb(22, 163, 74) !important;
            fill: rgb(22, 163, 74) !important;
        }
        div[data-testid="stHorizontalBlock"] > div[data-testid="column"]:nth-of-type(2) div[data-testid="stMetricDelta"][data-streamlit-negative="true"] > div {
            color: rgb(22, 163, 74) !important;
        }
        </style>
        ''',
        unsafe_allow_html=True,
    )


def get_product_name_map(conn) -> dict:
    name_map = {}

    if table_exists(conn, "product_mst"):
        cols = get_table_columns(conn, "product_mst")
        if "product_code" in cols:
            name_col = pick_col(cols, ["product_name", "display_name", "item_name", "name"])
            if name_col:
                try:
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
                        name_map.update(dict(zip(df["product_code"], df["product_name"])))
                except Exception:
                    pass

    if table_exists(conn, "non_cigar_product_mst"):
        cols = get_table_columns(conn, "non_cigar_product_mst")
        if "product_code" in cols:
            name_col = pick_col(cols, ["product_name", "display_name", "item_name", "name"])
            if name_col:
                try:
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
                            if code not in name_map:
                                name_map[code] = name
                except Exception:
                    pass

    return name_map

def get_retail_month_data(conn, date_from: str, date_to: str, store_code: str | None = None) -> pd.DataFrame:
    """
    소매 라인 데이터 (정본: modules.common.sales_query.load_retail_sales).
    매출은 부가세 제외, 시가 외 상품 원가/이익은 정본 로직으로 보정된 상태.
    store_code 를 주면 그 매장만 (None = 전체).
    """
    df = load_retail_sales(conn, date_from, date_to, store_code=store_code)
    if df.empty:
        return pd.DataFrame()
    return df.rename(columns={"retail_gross_profit_krw": "gross_profit_krw"})[
        ["sale_date", "net_sales_amount", "total_korea_cost_krw", "gross_profit_krw", "product_code", "qty"]
    ]


def get_wholesale_month_data(conn, date_from: str, date_to: str, store_code: str | None = None) -> pd.DataFrame:
    """도매 라인 데이터 (정본: modules.common.sales_query.load_wholesale_sales).
    도매는 매장 구분이 없어 매장을 고르면(store_code) 빈 데이터를 돌려준다."""
    if is_store_scoped(store_code):
        return pd.DataFrame()
    df = load_wholesale_sales(conn, date_from, date_to)
    if df.empty:
        return pd.DataFrame()
    return df[["sale_date", "net_sales_amount", "total_korea_cost_krw", "gross_profit_krw"]]


def get_expense_month_data(conn, date_from: str, date_to: str, store_code: str | None = None) -> pd.DataFrame:
    # 지출은 매장 구분이 없어 매장을 고르면 제외한다 (영업이익 = 매출총이익).
    if is_store_scoped(store_code) or not table_exists(conn, "expense_txn"):
        return pd.DataFrame()

    cols = get_table_columns(conn, "expense_txn")
    date_col = pick_col(cols, ["expense_date", "date", "txn_date"])
    amount_col = pick_col(cols, ["amount", "expense_amount"])
    category_id_col = pick_col(cols, ["expense_category_id", "category_id"])

    if not date_col or not amount_col:
        return pd.DataFrame()

    cat_exists = table_exists(conn, "expense_category_mst")
    cat_cols = get_table_columns(conn, "expense_category_mst") if cat_exists else []
    group_col = pick_col(cat_cols, ["expense_group", "group_name"])
    name_col = pick_col(cat_cols, ["expense_name", "category_name", "name"])

    if cat_exists and category_id_col and (group_col or name_col):
        sql = f"""
            SELECT
                t.{date_col} AS expense_date,
                COALESCE(t.{amount_col}, 0) AS amount,
                {"COALESCE(c." + group_col + ", '')" if group_col else "''"} AS expense_group,
                {"COALESCE(c." + name_col + ", '')" if name_col else "''"} AS expense_name
            FROM expense_txn t
            LEFT JOIN expense_category_mst c ON t.{category_id_col} = c.id
            WHERE t.{date_col} BETWEEN ? AND ?
        """
    else:
        sql = f"""
            SELECT
                {date_col} AS expense_date,
                COALESCE({amount_col}, 0) AS amount,
                '' AS expense_group,
                '' AS expense_name
            FROM expense_txn
            WHERE {date_col} BETWEEN ? AND ?
        """
    df = pd.read_sql_query(sql, conn, params=[date_from, date_to])

    if not df.empty:
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce").fillna(0)
        excluded = (
            df["expense_group"].astype(str).str.strip().isin(DASHBOARD_EXCLUDED_EXPENSE_GROUPS)
            | df["expense_name"].astype(str).str.strip().isin(DASHBOARD_EXCLUDED_EXPENSE_GROUPS)
        )
        df = df[~excluded].copy()

    return df


def get_month_summary(conn, year: int, month: int, store_code: str | None = None) -> dict:
    date_from, date_to = month_range(year, month)

    retail_df = get_retail_month_data(conn, date_from, date_to, store_code)
    wholesale_df = get_wholesale_month_data(conn, date_from, date_to, store_code)
    expense_df = get_expense_month_data(conn, date_from, date_to, store_code)

    retail_sales = float(retail_df["net_sales_amount"].sum()) if not retail_df.empty else 0
    wholesale_sales = float(wholesale_df["net_sales_amount"].sum()) if not wholesale_df.empty else 0
    total_sales = retail_sales + wholesale_sales

    retail_cost = float(retail_df["total_korea_cost_krw"].sum()) if not retail_df.empty else 0
    wholesale_cost = float(wholesale_df["total_korea_cost_krw"].sum()) if not wholesale_df.empty else 0
    total_cost = retail_cost + wholesale_cost

    retail_gp = float(retail_df["gross_profit_krw"].sum()) if not retail_df.empty else 0
    wholesale_gp = float(wholesale_df["gross_profit_krw"].sum()) if not wholesale_df.empty else 0
    gross_profit = retail_gp + wholesale_gp

    if gross_profit == 0 and total_sales != 0:
        gross_profit = total_sales - total_cost

    expense_total = float(expense_df["amount"].sum()) if not expense_df.empty else 0
    operating_profit = gross_profit - expense_total

    return {
        "year": year,
        "month": month,
        "date_from": date_from,
        "date_to": date_to,
        "retail_sales": retail_sales,
        "wholesale_sales": wholesale_sales,
        "total_sales": total_sales,
        "total_cost": total_cost,
        "gross_profit": gross_profit,
        "expense_total": expense_total,
        "operating_profit": operating_profit,
    }


def get_earliest_sales_month(conn) -> pd.Timestamp | None:
    """최초 매출(소매+도매) 발생월의 1일. 매출 데이터가 전혀 없으면 None."""
    dates = []
    for table in ("retail_sales", "wholesale_sales"):
        if not table_exists(conn, table):
            continue
        cols = get_table_columns(conn, table)
        if "sale_date" not in cols:
            continue
        row = conn.execute(f"SELECT MIN(sale_date) FROM {table}").fetchone()
        if row and row[0]:
            dates.append(row[0])
    if not dates:
        return None
    return pd.to_datetime(min(dates)).replace(day=1)


def get_monthly_trend(
    conn, months: int = None, up_to_year: int = None, up_to_month: int = None, store_code: str | None = None
) -> pd.DataFrame:
    """
    월별 매출/손익 추이. months 를 지정하지 않으면(기본) 최초 매출월부터 up_to 월까지
    영업 시작 이후 전체 기간을 보여준다 (예전처럼 최근 12개월로 잘리지 않음).
    """
    # 선택한 연/월이 있으면 그 달까지, 없으면 오늘 기준
    if up_to_year is not None and up_to_month is not None:
        base = pd.Timestamp(year=up_to_year, month=up_to_month, day=1)
    else:
        base = pd.Timestamp.today().replace(day=1)

    if months is None:
        earliest = get_earliest_sales_month(conn)
        if earliest is None:
            months = 12
        else:
            months = max(1, (base.year - earliest.year) * 12 + (base.month - earliest.month) + 1)

    rows = []

    for i in range(months - 1, -1, -1):
        dt = base - pd.DateOffset(months=i)
        summary = get_month_summary(conn, dt.year, dt.month, store_code)
        rows.append(
            {
                "월": f"{dt.year}-{dt.month:02d}",
                "소매매출": summary["retail_sales"],
                "도매매출": summary["wholesale_sales"],
                "총매출": summary["total_sales"],
                "매출총이익": summary["gross_profit"],
                "지출": summary["expense_total"],
                "영업이익": summary["operating_profit"],
            }
        )

    df = pd.DataFrame(rows)
    # 총매출·지출 모두 0인 달은 데이터 없는 달로 간주하여 제거
    if not df.empty:
        df = df[(df["총매출"] != 0) | (df["지출"] != 0)].reset_index(drop=True)
    return df


def get_daily_trend(conn, year: int, month: int, store_code: str | None = None) -> pd.DataFrame:
    """선택한 연/월의 일자별 매출 추이(소매+도매)를 반환. 판매가 없는 날도 0으로 채워서 반환한다."""
    date_from, date_to = month_range(year, month)

    retail_df = get_retail_month_data(conn, date_from, date_to, store_code)
    wholesale_df = get_wholesale_month_data(conn, date_from, date_to, store_code)

    all_days = pd.date_range(date_from, date_to, freq="D")
    daily = pd.DataFrame({"일자": all_days.strftime("%Y-%m-%d")})

    if not retail_df.empty:
        retail_daily = (
            retail_df.assign(sale_date=pd.to_datetime(retail_df["sale_date"]).dt.strftime("%Y-%m-%d"))
            .groupby("sale_date", as_index=False)["net_sales_amount"]
            .sum()
            .rename(columns={"sale_date": "일자", "net_sales_amount": "소매매출"})
        )
    else:
        retail_daily = pd.DataFrame(columns=["일자", "소매매출"])

    if not wholesale_df.empty:
        wholesale_daily = (
            wholesale_df.assign(sale_date=pd.to_datetime(wholesale_df["sale_date"]).dt.strftime("%Y-%m-%d"))
            .groupby("sale_date", as_index=False)["net_sales_amount"]
            .sum()
            .rename(columns={"sale_date": "일자", "net_sales_amount": "도매매출"})
        )
    else:
        wholesale_daily = pd.DataFrame(columns=["일자", "도매매출"])

    daily = daily.merge(retail_daily, on="일자", how="left").merge(wholesale_daily, on="일자", how="left")
    daily["소매매출"] = daily["소매매출"].fillna(0)
    daily["도매매출"] = daily["도매매출"].fillna(0)
    daily["총매출"] = daily["소매매출"] + daily["도매매출"]
    daily["일"] = pd.to_datetime(daily["일자"]).dt.day

    return daily


def get_recent_expenses(conn, limit: int = 10) -> pd.DataFrame:
    if not table_exists(conn, "expense_txn"):
        return pd.DataFrame()

    txn_cols = get_table_columns(conn, "expense_txn")
    cat_cols = get_table_columns(conn, "expense_category_mst") if table_exists(conn, "expense_category_mst") else []

    expense_date_col = pick_col(txn_cols, ["expense_date", "date", "txn_date"])
    amount_col = pick_col(txn_cols, ["amount", "expense_amount"])
    vendor_col = pick_col(txn_cols, ["vendor_name", "vendor", "partner_name"])
    payment_col = pick_col(txn_cols, ["payment_method", "payment_type"])
    category_id_col = pick_col(txn_cols, ["expense_category_id", "category_id"])

    if not expense_date_col or not amount_col:
        return pd.DataFrame()

    if table_exists(conn, "expense_category_mst") and category_id_col:
        expense_group_col = pick_col(cat_cols, ["expense_group", "group_name"])
        expense_name_col = pick_col(cat_cols, ["expense_name", "category_name", "name"])

        group_expr = f"c.{expense_group_col}" if expense_group_col else "''"
        name_expr = f"c.{expense_name_col}" if expense_name_col else "''"
        vendor_expr = f"COALESCE(t.{vendor_col}, '')" if vendor_col else "''"
        payment_expr = f"COALESCE(t.{payment_col}, '')" if payment_col else "''"

        excluded_group_placeholders = ",".join(["?"] * len(DASHBOARD_EXCLUDED_EXPENSE_GROUPS))
        excluded_name_placeholders = ",".join(["?"] * len(DASHBOARD_EXCLUDED_EXPENSE_GROUPS))
        sql = f"""
            SELECT
                t.{expense_date_col} AS expense_date,
                {group_expr} AS expense_group,
                {name_expr} AS expense_name,
                t.{amount_col} AS amount,
                {vendor_expr} AS vendor_name,
                {payment_expr} AS payment_method
            FROM expense_txn t
            LEFT JOIN expense_category_mst c
              ON t.{category_id_col} = c.id
            WHERE COALESCE({group_expr}, '') NOT IN ({excluded_group_placeholders})
              AND COALESCE({name_expr}, '') NOT IN ({excluded_name_placeholders})
            ORDER BY t.{expense_date_col} DESC, t.id DESC
            LIMIT ?
        """
        params = [
            *DASHBOARD_EXCLUDED_EXPENSE_GROUPS,
            *DASHBOARD_EXCLUDED_EXPENSE_GROUPS,
            limit,
        ]
    else:
        vendor_expr = f"COALESCE({vendor_col}, '')" if vendor_col else "''"
        payment_expr = f"COALESCE({payment_col}, '')" if payment_col else "''"

        sql = f"""
            SELECT
                {expense_date_col} AS expense_date,
                '' AS expense_group,
                '' AS expense_name,
                {amount_col} AS amount,
                {vendor_expr} AS vendor_name,
                {payment_expr} AS payment_method
            FROM expense_txn
            ORDER BY {expense_date_col} DESC, id DESC
            LIMIT ?
        """
        params = [limit]

    df = pd.read_sql_query(sql, conn, params=params)

    if not df.empty:
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce").fillna(0)

    return df


def get_recent_sales_with_margin(conn, limit: int = 20, store_code: str | None = None) -> pd.DataFrame:
    """
    최근 소매 판매 내역 + 마진 (정본: modules.common.sales_query.load_retail_sales).
    - 매출은 부가세 제외, 시가 외 상품 원가/이익은 정본 로직(매입가×수량, 기프트패키지는 구성품 원가)으로 보정됨
    - '매입가' 컬럼은 개당 원가(총원가 ÷ 수량)로 표시
    """
    cols = ["sale_date", "product_code", "product_name", "qty", "unit_price", "net_sales_amount", "매입가", "마진"]
    df = load_retail_sales(conn, store_code=store_code)
    if df.empty:
        return pd.DataFrame(columns=cols)
    df = df.sort_values("sale_date", ascending=False).head(limit).copy()

    product_name_map = get_product_name_map(conn)
    blank = df["product_name"].eq("") & df["product_code"].ne("")
    df.loc[blank, "product_name"] = df.loc[blank, "product_code"].map(product_name_map).fillna("")

    qty_nonzero = df["qty"].replace(0, pd.NA)
    df["매입가"] = (df["total_korea_cost_krw"] / qty_nonzero).fillna(0).round(0)
    df["마진"] = df["retail_gross_profit_krw"]
    return df[cols]


def get_top_products(
    conn, date_from: str, date_to: str, limit: int = 10, metric: str = "sales", store_code: str | None = None
) -> pd.DataFrame:
    """
    기간 내 상위 제품 (소매+도매 합산). metric: "sales"(매출) / "profit"(이익)
    정본 로더를 사용하므로 시가 외 상품 이익도 다른 화면과 동일하게 보정된 값이다.
    """
    metric_col_name = "metric_value"
    frames = []

    retail = load_retail_sales(conn, date_from, date_to, store_code=store_code)
    if not retail.empty:
        r = retail[["product_code", "product_name"]].copy()
        r[metric_col_name] = retail["retail_gross_profit_krw"] if metric == "profit" else retail["net_sales_amount"]
        r.loc[r["product_name"] == "", "product_name"] = r["product_code"]
        frames.append(r)

    # 도매는 매장 구분이 없어 매장 선택 시 제외
    wholesale = pd.DataFrame() if is_store_scoped(store_code) else load_wholesale_sales(conn, date_from, date_to)
    if not wholesale.empty:
        w = wholesale[["product_code", "product_name"]].copy()
        w[metric_col_name] = wholesale["gross_profit_krw"] if metric == "profit" else wholesale["net_sales_amount"]
        w.loc[w["product_name"] == "", "product_name"] = w["product_code"]
        frames.append(w)

    if not frames:
        return pd.DataFrame()

    df = pd.concat(frames, ignore_index=True)
    df = (
        df.groupby(["product_code", "product_name"], dropna=False)[metric_col_name]
        .sum()
        .reset_index()
        .sort_values(metric_col_name, ascending=False)
        .head(limit)
    )
    return df


def render():
    st.subheader("경영 대시보드")

    conn = get_conn()

    try:
        today = pd.Timestamp.today()
        current_year = today.year
        current_month = today.month

        y1, y2, y3 = st.columns([1, 1, 1])
        with y3:
            store_code = render_store_scope(key="dashboard_store")
        scoped = is_store_scoped(store_code)
        with y1:
            year = st.selectbox(
                "연도",
                options=list(range(current_year - 1, current_year + 1)),
                index=1,
            )
        with y2:
            month = st.selectbox(
                "월",
                options=list(range(1, 13)),
                index=current_month - 1,
            )

        current = get_month_summary(conn, year, month, store_code)
        py, pm = prev_month(year, month)
        previous = get_month_summary(conn, py, pm, store_code)

        c1, c2, c3, c4 = st.columns(4)
        c1.metric(
            "월 총매출",
            fmt_krw(current["total_sales"]),
            fmt_delta_krw(current["total_sales"], previous["total_sales"]),
        )
        if scoped:
            c2.metric("월 지출", "—", help="지출은 매장 구분이 없어 '전체'에서만 보여줍니다.")
        else:
            c2.metric(
                "월 지출",
                fmt_krw(current["expense_total"]),
                fmt_delta_krw(current["expense_total"], previous["expense_total"]),
            )
        c3.metric(
            "월 매출총이익",
            fmt_krw(current["gross_profit"]),
            fmt_delta_krw(current["gross_profit"], previous["gross_profit"]),
        )
        if scoped:
            c4.metric("월 영업이익", "—", help="지출이 매장별로 나뉘어 있지 않아 '전체'에서만 계산합니다.")
        else:
            c4.metric(
                "월 영업이익",
                fmt_krw(current["operating_profit"]),
                fmt_delta_krw(current["operating_profit"], previous["operating_profit"]),
            )

        inject_expense_metric_css()

        c5, c6, c7, c8 = st.columns(4)
        op_margin = (
            current["operating_profit"] / current["total_sales"] * 100
            if current["total_sales"]
            else 0
        )
        prev_op_margin = (
            previous["operating_profit"] / previous["total_sales"] * 100
            if previous["total_sales"]
            else 0
        )
        sales_mix_retail = (
            current["retail_sales"] / current["total_sales"] * 100
            if current["total_sales"]
            else 0
        )
        sales_mix_wholesale = (
            current["wholesale_sales"] / current["total_sales"] * 100
            if current["total_sales"]
            else 0
        )

        def fmt_delta_pct(curr_val, prev_val) -> str:
            try:
                diff = float(curr_val) - float(prev_val)
                if diff > 0:
                    return f"+{diff:.1f}%p"
                if diff < 0:
                    return f"{diff:.1f}%p"
                return "0.0%p"
            except Exception:
                return "0.0%p"

        c5.metric(
            "소매매출",
            fmt_krw(current["retail_sales"]),
            fmt_delta_krw(current["retail_sales"], previous["retail_sales"]),
        )
        if scoped:
            gp_margin = current["gross_profit"] / current["total_sales"] * 100 if current["total_sales"] else 0
            prev_gp_margin = previous["gross_profit"] / previous["total_sales"] * 100 if previous["total_sales"] else 0
            c6.metric("도매매출", "—", help="도매는 매장 구분이 없어 '전체'에서만 보여줍니다.")
            c7.metric("매출총이익률", fmt_pct(gp_margin), fmt_delta_pct(gp_margin, prev_gp_margin))
            c8.metric("소매/도매 비중", "—")
        else:
            c6.metric(
                "도매매출",
                fmt_krw(current["wholesale_sales"]),
                fmt_delta_krw(current["wholesale_sales"], previous["wholesale_sales"]),
            )
            c7.metric(
                "영업이익률",
                fmt_pct(op_margin),
                fmt_delta_pct(op_margin, prev_op_margin),
            )
            c8.metric("소매/도매 비중", f"{sales_mix_retail:.0f}% / {sales_mix_wholesale:.0f}%")

        # 물결표는 마크다운에서 취소선(~text~)으로 해석되므로 이스케이프
        st.caption(
            f"기준기간: {current['date_from']} \\~ {current['date_to']} / "
            f"비교기간: {previous['date_from']} \\~ {previous['date_to']}"
        )
        st.caption(
            "※ 월 지출/영업이익은 순수 판매 성과를 보기 위해 투자비·일회성비용·물류비 지출그룹을 제외한 값입니다. "
            "전체 지출(투자비·일회성비용·물류비 포함)은 재무관리 화면에서 확인해 주세요."
        )
        render_scope_note(store_code)

        st.divider()
        if scoped:
            st.caption("월 목표는 회사 전체 기준이라 '전체'를 선택했을 때만 표시됩니다.")
        else:
            render_target_widget(conn, year, month, current)
        st.divider()

        tab1, tab2, tab3, tab4, tab5 = st.tabs(
            ["월별 추이", "일별 매출 추이", "최근 판매 내역", "최근 지출", "상위 제품"]
        )

        with tab1:
            trend_df = get_monthly_trend(conn, up_to_year=year, up_to_month=month, store_code=store_code)
            if scoped and not trend_df.empty:
                # 매장 선택 시 도매·지출·영업이익은 의미가 없으므로 뺀다
                trend_df = trend_df[["월", "소매매출", "총매출", "매출총이익"]]

            if not trend_df.empty:
                show_trend_df = trend_df.copy()
                money_cols = [c for c in ["소매매출", "도매매출", "총매출", "매출총이익", "지출", "영업이익"] if c in trend_df.columns]
                for col in money_cols:
                    show_trend_df[col] = show_trend_df[col].apply(fmt_krw)

                st.dataframe(
                    show_trend_df,
                    use_container_width=True,
                    hide_index=True,
                    height=360,
                )

                st.markdown("###### 월별 매출 추이")
                sales_melt = trend_df[[c for c in ["월", "소매매출", "도매매출", "총매출"] if c in trend_df.columns]].melt(
                    id_vars="월", var_name="구분", value_name="금액"
                )
                sales_chart = (
                    alt.Chart(sales_melt)
                    .mark_line(point=True)
                    .encode(
                        x=alt.X("월:N", title=None, sort=trend_df["월"].tolist()),
                        y=alt.Y("금액:Q", title="금액(원)", axis=alt.Axis(format=",.0f")),
                        color=alt.Color("구분:N", title=None),
                        tooltip=[
                            alt.Tooltip("월:N", title="월"),
                            alt.Tooltip("구분:N", title="구분"),
                            alt.Tooltip("금액:Q", title="금액", format=",.0f"),
                        ],
                    )
                    .properties(height=300)
                )
                # use_container_width=True + altair 기본(non-interactive)으로 휠 줌 비활성화
                st.altair_chart(sales_chart, use_container_width=True)

                st.markdown("###### 월별 손익 추이")
                profit_melt = trend_df[[c for c in ["월", "매출총이익", "지출", "영업이익"] if c in trend_df.columns]].melt(
                    id_vars="월", var_name="구분", value_name="금액"
                )
                profit_chart = (
                    alt.Chart(profit_melt)
                    .mark_line(point=True)
                    .encode(
                        x=alt.X("월:N", title=None, sort=trend_df["월"].tolist()),
                        y=alt.Y("금액:Q", title="금액(원)", axis=alt.Axis(format=",.0f")),
                        color=alt.Color("구분:N", title=None),
                        tooltip=[
                            alt.Tooltip("월:N", title="월"),
                            alt.Tooltip("구분:N", title="구분"),
                            alt.Tooltip("금액:Q", title="금액", format=",.0f"),
                        ],
                    )
                    .properties(height=300)
                )
                st.altair_chart(profit_chart, use_container_width=True)
            else:
                st.info("월별 추이 데이터가 없습니다.")

        with tab2:
            daily_df = get_daily_trend(conn, year, month, store_code)

            if daily_df.empty or daily_df["총매출"].sum() == 0:
                st.info(f"{year}년 {month}월에는 매출 데이터가 없습니다.")
            else:
                st.markdown(f"###### {year}년 {month}월 일별 매출 추이")

                # 그래프에는 소매/도매 추이만 표시한다(총매출은 값이 커서 추이를 가리므로 제외,
                # 대신 아래 표에는 참고용으로 계속 표시).
                daily_melt = daily_df[["일", "소매매출"] if scoped else ["일", "소매매출", "도매매출"]].melt(
                    id_vars="일", var_name="구분", value_name="금액"
                )

                daily_color_scale = alt.Scale(
                    domain=["도매매출", "소매매출"],
                    range=["#F58518", "#4C78A8"],
                )
                daily_base = alt.Chart(daily_melt).encode(
                    x=alt.X("일:O", title="일", sort=list(daily_df["일"])),
                    y=alt.Y("금액:Q", title="금액(원)", axis=alt.Axis(format=",.0f")),
                    color=alt.Color(
                        "구분:N",
                        title=None,
                        scale=daily_color_scale,
                        sort=["소매매출", "도매매출"],
                    ),
                    tooltip=[
                        alt.Tooltip("일:O", title="일"),
                        alt.Tooltip("구분:N", title="구분"),
                        alt.Tooltip("금액:Q", title="금액", format=",.0f"),
                    ],
                )
                daily_chart = alt.layer(
                    daily_base.transform_filter(alt.datum.구분 == "도매매출").mark_line(point=True),
                    daily_base.transform_filter(alt.datum.구분 == "소매매출").mark_line(point=True),
                ).properties(height=340)
                st.altair_chart(daily_chart, use_container_width=True)

                daily_cols = ["일자", "소매매출", "총매출"] if scoped else ["일자", "소매매출", "도매매출", "총매출"]
                show_daily_df = daily_df[daily_cols].copy()
                for col in daily_cols[1:]:
                    show_daily_df[col] = show_daily_df[col].apply(fmt_krw)

                st.dataframe(
                    show_daily_df,
                    use_container_width=True,
                    hide_index=True,
                    height=360,
                )

        with tab3:
            recent_sales_df = get_recent_sales_with_margin(conn, limit=20, store_code=store_code)

            if recent_sales_df.empty:
                st.info("최근 판매 내역이 없습니다.")
            else:
                show_sales_df = recent_sales_df.rename(
                    columns={
                        "sale_date": "판매일자",
                        "product_code": "상품코드",
                        "product_name": "상품명",
                        "qty": "수량",
                        "unit_price": "단가",
                        "net_sales_amount": "매출액",
                    }
                ).copy()

                for col in ["단가", "매출액", "매입가", "마진"]:
                    show_sales_df[col] = show_sales_df[col].apply(fmt_krw)

                st.dataframe(
                    show_sales_df[
                        ["판매일자", "상품코드", "상품명", "수량", "단가", "매출액", "매입가", "마진"]
                    ],
                    use_container_width=True,
                    hide_index=True,
                    height=360,
                )

                st.caption("※ 시가는 기존 마진 로직을 유지하고, 시가 외 상품만 판매금액 - (매입가 × 수량) 기준으로 계산합니다.")

        with tab4:
            recent_exp_df = pd.DataFrame() if scoped else get_recent_expenses(conn, limit=12)

            if scoped:
                st.info("지출은 매장 구분이 없어 '전체'를 선택했을 때만 보여줍니다.")
            elif recent_exp_df.empty:
                st.info("최근 지출 데이터가 없습니다.")
            else:
                recent_exp_df = recent_exp_df.rename(
                    columns={
                        "expense_date": "지출일자",
                        "expense_group": "지출그룹",
                        "expense_name": "지출항목",
                        "amount": "금액",
                        "vendor_name": "거래처",
                        "payment_method": "결제수단",
                    }
                )
                recent_exp_df["금액"] = recent_exp_df["금액"].apply(fmt_krw)

                st.dataframe(
                    recent_exp_df,
                    use_container_width=True,
                    hide_index=True,
                    height=360,
                )

        with tab5:
            sales_top_df = get_top_products(
                conn,
                current["date_from"],
                current["date_to"],
                limit=10,
                metric="sales",
                store_code=store_code,
            )

            profit_top_df = get_top_products(
                conn,
                current["date_from"],
                current["date_to"],
                limit=10,
                metric="profit",
                store_code=store_code,
            )

            if sales_top_df.empty and profit_top_df.empty:
                st.info("상위 제품 데이터가 없습니다.")
            else:
                left_col, right_col = st.columns(2)

                with left_col:
                    st.markdown("###### 매출액 상위 제품")
                    if sales_top_df.empty:
                        st.info("매출액 상위 제품 데이터가 없습니다.")
                    else:
                        show_sales_top_df = sales_top_df.rename(
                            columns={
                                "product_code": "상품코드",
                                "product_name": "상품명",
                                "metric_value": "매출액",
                            }
                        ).copy()
                        show_sales_top_df["매출액"] = show_sales_top_df["매출액"].apply(fmt_krw)

                        st.dataframe(
                            show_sales_top_df,
                            use_container_width=True,
                            hide_index=True,
                            height=320,
                        )

                        sales_chart_df = sales_top_df.copy().sort_values("metric_value", ascending=False)
                        sales_chart_df["상품코드_표시"] = sales_chart_df["product_code"].fillna("").astype(str).str.strip()
                        sales_chart_df.loc[sales_chart_df["상품코드_표시"] == "", "상품코드_표시"] = (
                            sales_chart_df.loc[sales_chart_df["상품코드_표시"] == "", "product_name"]
                            .fillna("")
                            .astype(str)
                            .str.strip()
                        )
                        sales_chart_df = sales_chart_df.sort_values("metric_value", ascending=False).head(10).reset_index(drop=True)
                        sales_chart_df["정렬순서"] = range(len(sales_chart_df))
                        sales_chart = (
                            alt.Chart(sales_chart_df)
                            .mark_bar()
                            .encode(
                                x=alt.X("상품코드_표시:N", sort=list(sales_chart_df["상품코드_표시"])),
                                y=alt.Y("metric_value:Q", title="매출액"),
                                tooltip=[
                                    alt.Tooltip("상품코드_표시:N", title="상품"),
                                    alt.Tooltip("metric_value:Q", title="매출액", format=",.0f"),
                                ],
                            )
                            .properties(height=320)
                        )
                        st.altair_chart(sales_chart, use_container_width=True)

                with right_col:
                    st.markdown("###### 마진 상위 제품")
                    if profit_top_df.empty:
                        st.info("마진 상위 제품 데이터가 없습니다.")
                    else:
                        show_profit_top_df = profit_top_df.rename(
                            columns={
                                "product_code": "상품코드",
                                "product_name": "상품명",
                                "metric_value": "마진",
                            }
                        ).copy()
                        show_profit_top_df["마진"] = show_profit_top_df["마진"].apply(fmt_krw)

                        st.dataframe(
                            show_profit_top_df,
                            use_container_width=True,
                            hide_index=True,
                            height=320,
                        )

                        profit_chart_df = profit_top_df.copy().sort_values("metric_value", ascending=False)
                        profit_chart_df["상품코드_표시"] = profit_chart_df["product_code"].fillna("").astype(str).str.strip()
                        profit_chart_df.loc[profit_chart_df["상품코드_표시"] == "", "상품코드_표시"] = (
                            profit_chart_df.loc[profit_chart_df["상품코드_표시"] == "", "product_name"]
                            .fillna("")
                            .astype(str)
                            .str.strip()
                        )
                        profit_chart_df = profit_chart_df.sort_values("metric_value", ascending=False).head(10).reset_index(drop=True)
                        profit_chart_df["정렬순서"] = range(len(profit_chart_df))
                        profit_chart = (
                            alt.Chart(profit_chart_df)
                            .mark_bar()
                            .encode(
                                x=alt.X("상품코드_표시:N", sort=list(profit_chart_df["상품코드_표시"])),
                                y=alt.Y("metric_value:Q", title="마진"),
                                tooltip=[
                                    alt.Tooltip("상품코드_표시:N", title="상품"),
                                    alt.Tooltip("metric_value:Q", title="마진", format=",.0f"),
                                ],
                            )
                            .properties(height=320)
                        )
                        st.altair_chart(profit_chart, use_container_width=True)

    finally:
        conn.close()


if __name__ == "__main__":
    render()