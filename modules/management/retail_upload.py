import re
import sqlite3
from typing import Dict, Optional, Set, Tuple

import pandas as pd
import streamlit as st

import db

from modules.common.dbutil import get_conn, table_exists, get_table_columns as _get_table_columns_list
from modules.common.fmt import safe_str, safe_float


def get_table_columns(conn: sqlite3.Connection, table_name: str) -> Set[str]:
    # 이 모듈은 컬럼 집합 연산(차집합 등)을 쓰므로 set 으로 반환
    return set(_get_table_columns_list(conn, table_name))


ITEM_SHEET_NAME = "상품 주문 상세내역"

REQUIRED_COLUMNS = [
    "주문기준일자",
    "결제상태",
    "주문시작시각",
    "주문채널",
    "주문번호",
    "상품코드",
    "상품명",
    "카테고리",
    "옵션",
    "수량",
    "상품가격",
    "옵션가격",
    "상품할인 금액",
    "주문할인 금액",
    "실판매금액 \n (할인, 옵션 포함)",
    "과세여부",
    "부가세액",
]

MIN_REQUIRED_DB_COLUMNS = {
    "sale_date",
    "sale_datetime",
    "order_no",
    "product_code_raw",
    "qty",
    "net_sales_amount",
}

# 기프트패키지 판매 시 자동 재고 차감 관련
GIFT_PACKAGE_CATEGORY = "기프트패키지"


def normalize_product_code(value) -> str:
    code = safe_str(value)
    code = code.replace("/", "")
    code = re.sub(r"\s+", " ", code).strip()
    return code.upper()


# 엑셀 '상품명'에 그대로 적혀오지만 내부적으로 다르게 인식해야 하는 값들
PRODUCT_NAME_ALIASES = {
    "@사용료": "사용료",
    "DJU 빈티지 하프코로나": "DJU(HC)",
}


# POS 카테고리명 통일: 영통점 POS 는 한글('시가', '사이드'), 망포점은 영문('CIGAR', 'SIDE').
# 재고 차감·재고 소진 예측은 category = 'CIGAR' 인 소매 판매만 세므로 반드시 같은 값으로 저장한다.
CATEGORY_ALIASES = {
    "시가": "CIGAR",
    "사이드": "SIDE",
}


def normalize_category(value) -> str:
    raw = safe_str(value)
    return CATEGORY_ALIASES.get(raw, raw)


def apply_product_name_alias(value) -> str:
    raw = safe_str(value)
    return PRODUCT_NAME_ALIASES.get(raw, raw)


def pos_item_code(pos_code, pos_name) -> str:
    """
    POS 행의 내부 상품코드.
    - 망포점 POS: '상품코드' 칸이 비어 있고 '상품명'에 코드(TAB(C) 등)를 그대로 적어 둠 → 상품명 사용
    - 영통점 POS: '상품명'은 손님용 메뉴명("라운지 입장료"), '상품코드' 칸에 코드("라운지입장료") → 상품코드 사용
    상품코드 칸이 채워져 있으면 그것을, 비어 있으면 상품명(별칭 적용)을 쓴다.
    """
    code = safe_str(pos_code)
    if code and code.lower() != "nan":
        return code
    return apply_product_name_alias(pos_name)


# POS 엑셀 컬럼명이 바뀐 경우를 표준 컬럼명으로 맞춘다 (공백·줄바꿈 무시하고 비교).
# 2026-12: "실판매금액 (할인, 옵션 포함)" → "실판매금액 (할인, 옵션 반영)" 으로 바뀌어 내려옴.
NET_SALES_COLUMN = "실판매금액 \n (할인, 옵션 포함)"
COLUMN_ALIASES = {
    "실판매금액(할인,옵션포함)": NET_SALES_COLUMN,
    "실판매금액(할인,옵션반영)": NET_SALES_COLUMN,
}


def normalize_item_columns(df: pd.DataFrame) -> pd.DataFrame:
    rename = {}
    for col in df.columns:
        key = re.sub(r"\s+", "", str(col))
        target = COLUMN_ALIASES.get(key)
        if target and col != target and target not in df.columns:
            rename[col] = target
    return df.rename(columns=rename) if rename else df


def load_excel(uploaded_file):
    return normalize_item_columns(pd.read_excel(uploaded_file, sheet_name=ITEM_SHEET_NAME))


def clean_item_df(df_item: pd.DataFrame) -> pd.DataFrame:
    df = df_item.copy()

    df = df[df["주문번호"].notna()].copy()
    df = df[df["주문기준일자"].notna()].copy()
    df = df[~df["주문번호"].astype(str).str.contains("주문번호", na=False)].copy()

    df["source_row_no"] = range(2, len(df) + 2)

    df["sale_date"] = pd.to_datetime(df["주문기준일자"], errors="coerce").dt.date
    df["sale_datetime"] = pd.to_datetime(df["주문시작시각"], errors="coerce")

    numeric_cols = [
        "수량",
        "상품가격",
        "옵션가격",
        "상품할인 금액",
        "주문할인 금액",
        "실판매금액 \n (할인, 옵션 포함)",
        "부가세액",
    ]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["order_no"] = df["주문번호"].astype(str).str.strip()
    df["payment_status"] = df["결제상태"].apply(safe_str)
    df["order_channel"] = df["주문채널"].apply(safe_str)
    df["product_code_raw"] = [pos_item_code(c, n) for c, n in zip(df["상품코드"], df["상품명"])]
    df["product_code"] = df["product_code_raw"].apply(normalize_product_code)
    df["category"] = df["카테고리"].apply(normalize_category)
    df["option_name"] = df["옵션"].apply(safe_str)
    df["product_discount_name"] = df["상품할인"].apply(safe_str) if "상품할인" in df.columns else ""
    df["order_discount_name"] = df["주문할인"].apply(safe_str) if "주문할인" in df.columns else ""
    df["taxable_yn"] = df["과세여부"].apply(safe_str)

    df["qty"] = df["수량"]
    df["unit_price"] = df["상품가격"]
    df["option_price"] = df["옵션가격"]
    df["product_discount_amt"] = df["상품할인 금액"]
    df["order_discount_amt"] = df["주문할인 금액"]
    df["net_sales_amount"] = df["실판매금액 \n (할인, 옵션 포함)"]
    df["vat_amount"] = df["부가세액"]

    return df


def validate_item_df(df: pd.DataFrame) -> Dict[str, int]:
    return {
        "전체 행수": int(len(df)),
        "주문번호 누락": int(df["order_no"].eq("").sum()),
        "판매일시 누락": int(df["sale_datetime"].isna().sum()),
        "상품코드 누락": int(df["product_code_raw"].eq("").sum()),
        "수량 오류": int(df["qty"].isna().sum()),
        "판매금액 오류": int(df["net_sales_amount"].isna().sum()),
    }


def fetch_product_codes(conn: sqlite3.Connection) -> Set[str]:
    product_codes = set()

    for table_name in ["product_mst", "non_cigar_product_mst"]:
        if not table_exists(conn, table_name):
            continue

        cols = get_table_columns(conn, table_name)
        if "product_code" not in cols:
            continue

        try:
            df = pd.read_sql_query(
                f"SELECT product_code FROM {table_name} WHERE product_code IS NOT NULL",
                conn,
            )
            product_codes.update(
                {normalize_product_code(x) for x in df["product_code"].dropna().tolist()}
            )
        except Exception:
            pass

    return product_codes


def row_store_code(row: pd.Series) -> str:
    return safe_str(row.get("store_code")) or db.STORE_DEFAULT


def select_store(label: str, key: str, help_text: Optional[str] = None) -> str:
    """운영 매장이 2곳 이상일 때만 선택 박스를 보여주고, 1곳이면 그 매장을 그대로 사용."""
    stores = db.get_active_stores()
    if stores.empty:
        return db.STORE_DEFAULT
    codes = stores["store_code"].tolist()
    if len(codes) == 1:
        return codes[0]
    names = dict(zip(stores["store_code"], stores["store_name"]))
    return st.selectbox(label, codes, format_func=lambda c: names.get(c, c), key=key, help=help_text)


def is_duplicate_row(conn: sqlite3.Connection, row: pd.Series) -> bool:
    # 매장마다 POS 주문번호(001, 002…)가 따로 매겨지므로 매장도 함께 비교한다.
    sql = """
        SELECT 1
          FROM retail_sales
         WHERE order_no = ?
           AND COALESCE(product_code_raw, '') = ?
           AND COALESCE(sale_datetime, '') = ?
           AND COALESCE(qty, 0) = ?
           AND COALESCE(net_sales_amount, 0) = ?
           AND store_code = ?
         LIMIT 1
    """
    sale_datetime = (
        row["sale_datetime"].strftime("%Y-%m-%d %H:%M:%S")
        if pd.notna(row["sale_datetime"])
        else ""
    )

    cur = conn.cursor()
    cur.execute(
        sql,
        (
            safe_str(row["order_no"]),
            safe_str(row["product_code_raw"]),
            sale_datetime,
            safe_float(row["qty"]),
            safe_float(row["net_sales_amount"]),
            row_store_code(row),
        ),
    )
    return cur.fetchone() is not None


def other_store_duplicates(conn: sqlite3.Connection, df: pd.DataFrame, store_code: str) -> dict:
    """
    업로드할 행 중 '다른 매장'에 똑같은 판매(주문번호·상품·일시·수량·금액)가 이미 있는 건수 {매장: 건수}.
    매장 선택을 잘못해 같은 POS 파일을 다른 매장으로 올리는 실수를 막는 용도.
    """
    counts: dict = {}
    sql = """
        SELECT store_code
          FROM retail_sales
         WHERE order_no = ?
           AND COALESCE(product_code_raw, '') = ?
           AND COALESCE(sale_datetime, '') = ?
           AND COALESCE(qty, 0) = ?
           AND COALESCE(net_sales_amount, 0) = ?
           AND store_code <> ?
         LIMIT 1
    """
    cur = conn.cursor()
    for _, row in df.iterrows():
        if pd.isna(row["sale_datetime"]):
            continue
        cur.execute(sql, (
            safe_str(row["order_no"]),
            safe_str(row["product_code_raw"]),
            row["sale_datetime"].strftime("%Y-%m-%d %H:%M:%S"),
            safe_float(row["qty"]),
            safe_float(row["net_sales_amount"]),
            store_code,
        ))
        hit = cur.fetchone()
        if hit:
            counts[hit[0]] = counts.get(hit[0], 0) + 1
    return counts


def delete_existing_period_data(
    conn: sqlite3.Connection, start_date: str, end_date: str, store_code: str = db.STORE_DEFAULT
) -> int:
    """해당 매장의 기간 데이터만 삭제 (다른 매장 데이터는 유지)."""
    cur = conn.cursor()
    cur.execute(
        """
        SELECT COUNT(*)
          FROM retail_sales
         WHERE sale_date BETWEEN ? AND ?
           AND store_code = ?
        """,
        (start_date, end_date, store_code),
    )
    count_before = cur.fetchone()[0]

    cur.execute(
        """
        DELETE FROM retail_sales
         WHERE sale_date BETWEEN ? AND ?
           AND store_code = ?
        """,
        (start_date, end_date, store_code),
    )

    # 같은 기간의 기프트패키지 자동차감 이력도 함께 삭제 (재업로드 시 재생성되므로 중복 차감 방지)
    if table_exists(conn, "stock_out"):
        cur.execute(
            """
            DELETE FROM stock_out
             WHERE source_type = 'retail_auto'
               AND out_date BETWEEN ? AND ?
               AND COALESCE(store_code, ?) = ?
            """,
            (start_date, end_date, db.STORE_DEFAULT, store_code),
        )

    return int(count_before)


# ──────────────────────────────────────────────
# 기프트패키지 자동 재고 차감
# ──────────────────────────────────────────────

def load_gift_package_map(conn: sqlite3.Connection) -> Dict[str, list]:
    """기프트패키지 상품코드 -> [{component_product_code, qty_per_set}, ...] 매핑"""
    sql = """
        SELECT
            ncp.product_code AS gift_code,
            gpc.component_product_code,
            gpc.qty_per_set
        FROM gift_package_component gpc
        JOIN non_cigar_product_mst ncp ON gpc.gift_product_id = ncp.id
        WHERE COALESCE(gpc.is_active, 1) = 1
          AND COALESCE(ncp.is_active, 1) = 1
    """
    df = pd.read_sql_query(sql, conn)
    result: Dict[str, list] = {}
    for _, row in df.iterrows():
        code = normalize_product_code(row["gift_code"])
        if not code:
            continue
        result.setdefault(code, []).append({
            "component_product_code": row["component_product_code"],
            "qty_per_set": int(row["qty_per_set"]),
        })
    return result


def load_gift_package_names(conn: sqlite3.Connection) -> Dict[str, str]:
    """기프트패키지 상품코드 -> 상품명 (자동차감 note 표기용)"""
    df = pd.read_sql_query(
        "SELECT product_code, product_name FROM non_cigar_product_mst WHERE product_category = ?",
        conn,
        params=[GIFT_PACKAGE_CATEGORY],
    )
    return {
        normalize_product_code(r["product_code"]): r["product_name"]
        for _, r in df.iterrows()
    }


def is_gift_auto_deducted(
    conn: sqlite3.Connection,
    order_no: str,
    out_date: str,
    component_product_code: str,
    store_code: str = db.STORE_DEFAULT,
) -> bool:
    """
    같은 판매일자 + 주문번호로 해당 구성품이 이미 자동 차감되었는지 확인 (재업로드 시 중복 방지).

    주의: 소매 주문번호(order_no)는 일자별로 재사용되는 짧은 순번(예: '001')이라
    order_no만으로 비교하면 서로 다른 날짜에 우연히 같은 주문번호를 쓴 주문의 차감
    이력과 혼동되어, 오늘 신규 판매분이 "이미 차감됨"으로 잘못 판정되고 실제로는
    재고가 차감되지 않는 문제가 있었다. out_date를 함께 비교해 정확히 같은 날짜의
    같은 주문만 매칭하도록 수정. 매장마다 주문번호가 따로 매겨지므로 매장도 함께 비교한다.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT 1 FROM stock_out
         WHERE source_type = 'retail_auto'
           AND source_order_no = ?
           AND out_date = ?
           AND product_code = ?
           AND COALESCE(store_code, ?) = ?
         LIMIT 1
        """,
        (order_no, out_date, component_product_code, db.STORE_DEFAULT, store_code),
    )
    return cur.fetchone() is not None


def deduct_gift_package_stock(
    conn: sqlite3.Connection,
    gift_map: Dict[str, list],
    order_no: str,
    gift_product_code: str,
    sold_qty: float,
    out_date: str,
    gift_product_name: str = "",
    store_code: str = db.STORE_DEFAULT,
) -> int:
    """
    기프트패키지 판매분에 대해 구성 시가 재고를 stock_out(출고유형=선물세트)에 자동 등록.
    이미 같은 주문번호로 등록된 구성품은 건너뛴다.
    반환값: 새로 차감된 구성품 행 수
    """
    components = gift_map.get(gift_product_code)
    if not components:
        return 0

    cur = conn.cursor()
    deducted = 0
    for comp in components:
        comp_code = comp["component_product_code"]
        if is_gift_auto_deducted(conn, order_no, out_date, comp_code, store_code):
            continue

        qty_to_deduct = int(comp["qty_per_set"]) * int(round(sold_qty))
        if qty_to_deduct <= 0:
            continue

        note = (
            f"기프트패키지 자동차감 | 매장:{store_code} | 주문번호:{order_no} | "
            f"세트상품코드:{gift_product_code}"
        )
        cur.execute(
            """
            INSERT INTO stock_out
                (out_date, product_code, qty, out_type, partner_id, note, source_order_no, source_type, store_code)
            VALUES (?, ?, ?, 'gift_set', NULL, ?, ?, 'retail_auto', ?)
            """,
            (out_date, comp_code, qty_to_deduct, note, order_no, store_code),
        )
        deducted += 1

    return deducted


def insert_upload_history(
    conn: sqlite3.Connection,
    file_name: str,
    source_sheet_name: str,
    total_rows: int,
    success_rows: int = 0,
    fail_rows: int = 0,
    upload_period_from: Optional[str] = None,
    upload_period_to: Optional[str] = None,
    note: str = "",
) -> Optional[int]:
    if not table_exists(conn, "retail_sales_upload"):
        return None

    cols = get_table_columns(conn, "retail_sales_upload")
    payload = {
        "file_name": file_name,
        "upload_period_from": upload_period_from,
        "upload_period_to": upload_period_to,
        "source_sheet_name": source_sheet_name,
        "total_rows": total_rows,
        "success_rows": success_rows,
        "fail_rows": fail_rows,
        "note": note,
    }
    payload = {k: v for k, v in payload.items() if k in cols}
    if not payload:
        return None

    cur = conn.cursor()
    columns_sql = ", ".join(payload.keys())
    placeholders = ", ".join(["?"] * len(payload))
    cur.execute(
        f"INSERT INTO retail_sales_upload ({columns_sql}) VALUES ({placeholders})",
        tuple(payload.values()),
    )
    return cur.lastrowid


def update_upload_history(
    conn: sqlite3.Connection,
    upload_id: Optional[int],
    success_rows: int,
    fail_rows: int,
    note: str = "",
):
    if upload_id is None or not table_exists(conn, "retail_sales_upload"):
        return

    cols = get_table_columns(conn, "retail_sales_upload")
    update_fields = []
    params = []

    if "success_rows" in cols:
        update_fields.append("success_rows = ?")
        params.append(success_rows)
    if "fail_rows" in cols:
        update_fields.append("fail_rows = ?")
        params.append(fail_rows)
    if "note" in cols:
        update_fields.append("note = ?")
        params.append(note)

    if not update_fields:
        return

    params.append(upload_id)
    sql = f"UPDATE retail_sales_upload SET {', '.join(update_fields)} WHERE id = ?"
    cur = conn.cursor()
    cur.execute(sql, tuple(params))


def load_retail_customers_for_select(conn: sqlite3.Connection) -> pd.DataFrame:
    """
    수정 폼의 고객 selectbox에 쓸 고객 목록.
    - active 고객을 위로, inactive는 아래로 정렬
    - retail_customer_mst 테이블이 없으면 빈 DataFrame 반환
    """
    if not table_exists(conn, "retail_customer_mst"):
        return pd.DataFrame(columns=["id", "customer_name", "phone", "status"])

    try:
        df = pd.read_sql_query(
            """
            SELECT id, customer_name, phone, status
              FROM retail_customer_mst
             ORDER BY
                 CASE WHEN COALESCE(status, 'active') = 'active' THEN 0 ELSE 1 END,
                 customer_name
            """,
            conn,
        )
    except Exception:
        return pd.DataFrame(columns=["id", "customer_name", "phone", "status"])

    df["id"] = pd.to_numeric(df["id"], errors="coerce").astype("Int64")
    df["customer_name"] = df["customer_name"].fillna("").astype(str)
    df["phone"] = df["phone"].fillna("").astype(str)
    df["status"] = df["status"].fillna("active").astype(str)
    return df


def build_delivery_match_keys(df: pd.DataFrame) -> Set[Tuple[str, str]]:
    """
    '택배비' 항목이 있는 레코드 기준으로 (주문번호, 날짜 시:분) 매칭 키 집합을 만든다.
    같은 주문번호 + 같은 날짜/시:분(초는 무시)인 다른 레코드의 delivery_yn을 'Y'로 표시하는 데 사용.
    (상품코드에 '택배비' 문자열이 포함된 행을 택배비 레코드로 간주)
    """
    keys: Set[Tuple[str, str]] = set()

    fee_mask = df["product_code_raw"].astype(str).str.contains("택배비", na=False)
    fee_rows = df[fee_mask]

    for _, r in fee_rows.iterrows():
        if pd.isna(r["sale_datetime"]) or safe_str(r["order_no"]) == "":
            continue
        minute_key = r["sale_datetime"].strftime("%Y-%m-%d %H:%M")
        keys.add((safe_str(r["order_no"]), minute_key))

    return keys


def row_matches_delivery(row: pd.Series, delivery_keys: Set[Tuple[str, str]]) -> bool:
    """해당 행이 택배비 레코드와 같은 주문번호 + 같은 날짜 시:분(초 무시)인지 확인"""
    if pd.isna(row["sale_datetime"]) or safe_str(row["order_no"]) == "":
        return False
    minute_key = row["sale_datetime"].strftime("%Y-%m-%d %H:%M")
    return (safe_str(row["order_no"]), minute_key) in delivery_keys


def build_insert_payload(
    row: pd.Series,
    db_columns: Set[str],
    upload_id: Optional[int],
    source_file_name: str,
    delivery_yn: str = "N",
) -> Dict:
    sale_date = row["sale_date"].strftime("%Y-%m-%d") if pd.notna(row["sale_date"]) else None
    sale_datetime = (
        row["sale_datetime"].strftime("%Y-%m-%d %H:%M:%S")
        if pd.notna(row["sale_datetime"])
        else None
    )

    payload = {
        "sale_date": sale_date,
        "sale_datetime": sale_datetime,
        "order_no": safe_str(row["order_no"]),
        "order_channel": safe_str(row["order_channel"]),
        "payment_status": safe_str(row["payment_status"]),
        "product_code_raw": safe_str(row["product_code_raw"]),
        "product_code": safe_str(row["product_code"]),
        "category": safe_str(row["category"]),
        "option_name": safe_str(row["option_name"]),
        "qty": safe_float(row["qty"]),
        "unit_price": safe_float(row["unit_price"]),
        "option_price": safe_float(row["option_price"]),
        "product_discount_name": safe_str(row["product_discount_name"]),
        "order_discount_name": safe_str(row["order_discount_name"]),
        "product_discount_amt": safe_float(row["product_discount_amt"]),
        "order_discount_amt": safe_float(row["order_discount_amt"]),
        "net_sales_amount": safe_float(row["net_sales_amount"]),
        "vat_amount": safe_float(row["vat_amount"]),
        "taxable_yn": safe_str(row["taxable_yn"]),
        "upload_id": upload_id,
        "source_file_name": source_file_name,
        "source_row_no": int(row["source_row_no"]) if pd.notna(row["source_row_no"]) else None,
        "delivery_yn": "Y" if str(delivery_yn).upper() == "Y" else "N",
        "store_code": row_store_code(row),
    }

    return {k: v for k, v in payload.items() if k in db_columns}

def build_manual_input_raw_df(form: Dict) -> pd.DataFrame:
    """
    엑셀 '상품 주문 상세내역' 1행과 동일한 구조의 DataFrame 생성
    -> 이후 clean_item_df()로 동일 처리
    """
    row = {
        "주문기준일자": form.get("주문기준일자"),
        "결제상태": form.get("결제상태", ""),
        "주문시작시각": form.get("주문시작시각"),
        "주문채널": form.get("주문채널", ""),
        "주문번호": form.get("주문번호", ""),
        "상품코드": form.get("상품코드", ""),
        "카테고리": form.get("카테고리", ""),
        "옵션": form.get("옵션", ""),
        "수량": form.get("수량", 0),
        "상품가격": form.get("상품가격", 0),
        "옵션가격": form.get("옵션가격", 0),
        "상품할인 금액": form.get("상품할인 금액", 0),
        "주문할인 금액": form.get("주문할인 금액", 0),
        "실판매금액 \n (할인, 옵션 포함)": form.get("실판매금액 \n (할인, 옵션 포함)", 0),
        "과세여부": form.get("과세여부", ""),
        "부가세액": form.get("부가세액", 0),
    }

    # 업로드 파일에 있을 수도 있는 선택 컬럼도 맞춰줌
    row["상품할인"] = form.get("상품할인", "")
    row["주문할인"] = form.get("주문할인", "")

    return pd.DataFrame([row])


def render_manual_input(conn: sqlite3.Connection, retail_sales_cols: Set[str]):
    st.markdown("---")
    st.subheader("소매 매출 1건 직접 입력")

    now_ts = pd.Timestamp.now()

    # 실판매금액 계산에 쓰이는 입력값들은 form 밖에서 즉시 반영되도록 처리
    # (form 안에 있으면 저장 전까지 값이 바뀌어도 아래 실판매금액 미리보기가 갱신되지 않았음)
    c10, c11, c12 = st.columns(3)
    qty = c10.number_input("수량", min_value=0, value=1, step=1, key="manual_qty")
    unit_price = c11.number_input("상품가격", min_value=0, value=0, step=1000, key="manual_unit_price")
    option_price = c12.number_input("옵션가격", min_value=0, value=0, step=1000, key="manual_option_price")

    c13, c14 = st.columns(2)
    product_discount_amt = c13.number_input(
        "상품할인 금액", min_value=0, value=0, step=1000, key="manual_product_discount_amt"
    )
    order_discount_amt = c14.number_input(
        "주문할인 금액", min_value=0, value=0, step=1000, key="manual_order_discount_amt"
    )

    auto_calc = st.checkbox("실판매금액 자동계산", value=True, key="manual_auto_calc")

    if auto_calc:
        net_sales_amount = max(
            0.0,
            float(qty) * (float(unit_price) + float(option_price))
            - float(product_discount_amt)
            - float(order_discount_amt),
        )
        st.info(f"실판매금액: {net_sales_amount:,.0f}원")
    else:
        net_sales_amount = st.number_input(
            "실판매금액 (할인, 옵션 포함)",
            min_value=0.0,
            value=0.0,
            step=1000.0,
            key="manual_net_sales_amount",
        )

    with st.form("retail_manual_input_form", clear_on_submit=False):
        manual_store_code = select_store("매장", key="manual_store")
        c1, c2, c3 = st.columns(3)
        sale_date = c1.date_input("주문기준일자", value=now_ts.date())
        sale_datetime = c2.datetime_input("주문시작시각", value=now_ts.to_pydatetime())
        payment_status = c3.selectbox("결제상태", ["완료", "취소", "대기", "환불", "기타"], index=0)

        c4, c5, c6 = st.columns(3)
        order_channel = c4.text_input("주문채널", value="포스")
        order_no = c5.text_input("주문번호")
        category = c6.text_input("카테고리", value= "CIGAR")

        c7, c8, c9 = st.columns(3)
        product_code_raw = c7.text_input("상품코드")
        option_name = c8.text_input("옵션", value="")
        taxable_yn = c9.selectbox("과세여부", ["과세", "면세", "비과세", ""], index=0)

        vat_amount = st.number_input("부가세액", min_value=0, value=0, step=100)

        c16, c17 = st.columns(2)
        product_discount_name = c16.text_input("상품할인", value="")
        order_discount_name = c17.text_input("주문할인", value="")

        is_delivery = st.checkbox(
            "택배판매",
            value=False,
            help="체크 시 이 매출은 택배 발송 건으로 기록됩니다 (delivery_yn = 'Y').",
        )

        submitted = st.form_submit_button("직접 입력 저장", type="primary")

    if not submitted:
        return

    raw_df = build_manual_input_raw_df(
        {
            "주문기준일자": sale_date,
            "결제상태": payment_status,
            "주문시작시각": sale_datetime,
            "주문채널": order_channel,
            "주문번호": order_no,
            "상품코드": product_code_raw,
            "카테고리": category,
            "옵션": option_name,
            "수량": qty,
            "상품가격": unit_price,
            "옵션가격": option_price,
            "상품할인": product_discount_name,
            "주문할인": order_discount_name,
            "상품할인 금액": product_discount_amt,
            "주문할인 금액": order_discount_amt,
            "실판매금액 \n (할인, 옵션 포함)": net_sales_amount,
            "과세여부": taxable_yn,
            "부가세액": vat_amount,
        }
    )

    df = clean_item_df(raw_df)
    df["store_code"] = manual_store_code
    row = df.iloc[0]

    error_messages = []
    if safe_str(row["order_no"]) == "":
        error_messages.append("주문번호를 입력해주세요.")
    if pd.isna(row["sale_datetime"]):
        error_messages.append("주문시작시각이 올바르지 않습니다.")
    if safe_str(row["product_code_raw"]) == "":
        error_messages.append("상품코드를 입력해주세요.")
    if pd.isna(row["qty"]) or safe_float(row["qty"]) <= 0:
        error_messages.append("수량은 0보다 커야 합니다.")
    if pd.isna(row["net_sales_amount"]):
        error_messages.append("실판매금액이 올바르지 않습니다.")

    product_codes = fetch_product_codes(conn)
    is_mapped = True
    if product_codes:
        is_mapped = row["product_code"] in product_codes

    if not is_mapped:
        st.warning(f"상품코드 미매핑: {row['product_code_raw']} → {row['product_code']}")

    if is_duplicate_row(conn, row):
        st.warning("동일 데이터가 이미 존재합니다. 저장을 중단합니다.")
        return

    if error_messages:
        for msg in error_messages:
            st.error(msg)
        return

    try:
        cur = conn.cursor()
        conn.execute("BEGIN")

        upload_id = insert_upload_history(
            conn=conn,
            file_name="MANUAL_INPUT",
            source_sheet_name=ITEM_SHEET_NAME,
            total_rows=1,
            success_rows=0,
            fail_rows=0,
            upload_period_from=str(row["sale_date"]) if pd.notna(row["sale_date"]) else None,
            upload_period_to=str(row["sale_date"]) if pd.notna(row["sale_date"]) else None,
            note="직접 입력 시작",
        )

        payload = build_insert_payload(
            row=row,
            db_columns=retail_sales_cols,
            upload_id=upload_id,
            source_file_name="MANUAL_INPUT",
            delivery_yn="Y" if is_delivery else "N",
        )

        columns_sql = ", ".join(payload.keys())
        placeholders = ", ".join(["?"] * len(payload))
        cur.execute(
            f"INSERT INTO retail_sales ({columns_sql}) VALUES ({placeholders})",
            tuple(payload.values()),
        )

        update_upload_history(
            conn=conn,
            upload_id=upload_id,
            success_rows=1,
            fail_rows=0,
            note="직접 입력 완료",
        )

        conn.commit()
        st.success("직접 입력 저장이 완료되었습니다.")

    except Exception as e:
        conn.rollback()
        st.error(f"직접 입력 저장 중 오류 발생: {e}")

def render_edit_delete(conn: sqlite3.Connection, retail_sales_cols: Set[str]):
    st.markdown("---")
    st.subheader("소매 매출 조회 / 수정 / 삭제")

    # ── 검색 필터 ──────────────────────────────────────────────────────────────
    f1, f2, f3 = st.columns(3)
    today = pd.Timestamp.today().date()
    search_from = f1.date_input("조회 시작일", value=today.replace(day=1), key="ed_from")
    search_to = f2.date_input("조회 종료일", value=today, key="ed_to")
    search_code = f3.text_input("상품코드 (일부 입력 가능)", value="", key="ed_code")

    if st.button("조회", key="ed_search"):
        st.session_state["ed_searched"] = True

    if not st.session_state.get("ed_searched"):
        st.info("날짜 범위를 선택하고 '조회' 버튼을 눌러주세요.")
        return

    # ── 데이터 조회 ────────────────────────────────────────────────────────────
    cols_lower = {c.lower(): c for c in retail_sales_cols}

    select_cols = []
    for candidate, alias in [
        ("id", "id"),
        ("store_code", "store_code"),
        ("sale_date", "sale_date"),
        ("sale_datetime", "sale_datetime"),
        ("order_no", "order_no"),
        ("order_channel", "order_channel"),
        ("payment_status", "payment_status"),
        ("product_code_raw", "product_code_raw"),
        ("product_code", "product_code"),
        ("category", "category"),
        ("option_name", "option_name"),
        ("qty", "qty"),
        ("unit_price", "unit_price"),
        ("product_discount_name", "product_discount_name"),
        ("order_discount_name", "order_discount_name"),
        ("product_discount_amt", "product_discount_amt"),
        ("order_discount_amt", "order_discount_amt"),
        ("net_sales_amount", "net_sales_amount"),
        ("vat_amount", "vat_amount"),
        ("taxable_yn", "taxable_yn"),
        ("delivery_yn", "delivery_yn"),
        ("retail_customer_id", "retail_customer_id"),
    ]:
        actual = cols_lower.get(candidate)
        if actual:
            select_cols.append(f'"{actual}" AS {alias}')

    if not select_cols or "id" not in [s.split(" AS ")[-1] for s in select_cols]:
        st.error("retail_sales 테이블에 'id' 컬럼이 없어 수정/삭제를 사용할 수 없습니다.")
        return

    code_filter = f"AND UPPER(product_code_raw) LIKE UPPER('%{search_code.strip()}%')" if search_code.strip() else ""

    sql = f"""
        SELECT {', '.join(select_cols)}
        FROM retail_sales
        WHERE sale_date BETWEEN ? AND ?
        {code_filter}
        ORDER BY sale_date DESC, id DESC
        LIMIT 200
    """
    try:
        df = pd.read_sql_query(sql, conn, params=[str(search_from), str(search_to)])
    except Exception as e:
        st.error(f"조회 오류: {e}")
        return

    if df.empty:
        st.warning("조회된 데이터가 없습니다.")
        return

    st.caption(f"조회 결과: {len(df):,}건 (최대 200건)")

    # ── 행 선택 ────────────────────────────────────────────────────────────────
    display_cols = [c for c in [
        "id", "store_code", "sale_date", "sale_datetime", "order_no", "product_code_raw", "product_code",
        "qty", "unit_price", "net_sales_amount", "payment_status", "order_channel", "delivery_yn"
    ] if c in df.columns]

    st.dataframe(df[display_cols], use_container_width=True, hide_index=True, height=280)

    row_ids = df["id"].tolist()
    selected_id = st.selectbox(
        "수정 또는 삭제할 행의 ID 선택",
        options=row_ids,
        format_func=lambda x: f"ID {x}  |  {df.loc[df['id']==x, 'sale_date'].values[0]}  |  "
                               f"{df.loc[df['id']==x, 'product_code_raw'].values[0]}  |  "
                               f"수량 {df.loc[df['id']==x, 'qty'].values[0]}  |  "
                               f"금액 {df.loc[df['id']==x, 'net_sales_amount'].values[0]:,.0f}원",
        key="ed_select_id",
    )

    sel = df[df["id"] == selected_id].iloc[0]

    action = st.radio("작업 선택", ["수정", "삭제"], horizontal=True, key="ed_action")

    # ── 삭제 ───────────────────────────────────────────────────────────────────
    if action == "삭제":
        st.warning(f"ID {selected_id} 행을 삭제합니다. 이 작업은 되돌릴 수 없습니다.")
        if st.button("삭제 확인", type="primary", key="ed_delete_btn"):
            try:
                conn.execute("DELETE FROM retail_sales WHERE id = ?", (int(selected_id),))
                conn.commit()
                st.success(f"ID {selected_id} 삭제 완료.")
                st.session_state["ed_searched"] = False
                st.rerun()
            except Exception as e:
                conn.rollback()
                st.error(f"삭제 오류: {e}")
        return

    # ── 수정 폼 ────────────────────────────────────────────────────────────────
    def _val(col, default=""):
        v = sel.get(col, default)
        return default if pd.isna(v) else v

    # 실판매금액 계산에 쓰이는 입력값들은 form 밖에서 즉시 반영되도록 처리
    # (form 안에 있으면 저장 전까지 값이 바뀌어도 아래 실판매금액 미리보기가 갱신되지 않았음)
    # key에 selected_id를 넣어, 수정할 행을 바꿀 때 이전 행 값이 남아있지 않도록 함
    st.markdown(f"**ID {selected_id} 수정**")

    e10, e11, e12 = st.columns(3)
    ed_qty = e10.number_input("수량", value=int(_val("qty", 1)), step=1, key=f"ed_qty_{selected_id}")
    ed_unit_price = e11.number_input(
        "상품가격", value=int(_val("unit_price", 0)), step=1000, key=f"ed_unit_price_{selected_id}"
    )
    ed_option_price = e12.number_input(
        "옵션가격", value=int(_val("option_price", 0)), step=1000, key=f"ed_option_price_{selected_id}"
    )

    e13, e14 = st.columns(2)
    ed_product_discount_amt = e13.number_input(
        "상품할인 금액", value=int(_val("product_discount_amt", 0)), step=1000,
        key=f"ed_product_discount_amt_{selected_id}",
    )
    ed_order_discount_amt = e14.number_input(
        "주문할인 금액", value=int(_val("order_discount_amt", 0)), step=1000,
        key=f"ed_order_discount_amt_{selected_id}",
    )

    ed_auto_calc = st.checkbox("실판매금액 자동계산", value=True, key=f"ed_auto_calc_{selected_id}")
    if ed_auto_calc:
        # 취소/환불 행은 음수 금액일 수 있으므로 클램프하지 않음
        ed_net = (
            float(ed_qty) * (float(ed_unit_price) + float(ed_option_price))
            - float(ed_product_discount_amt)
            - float(ed_order_discount_amt)
        )
        st.info(f"실판매금액: {ed_net:,.0f}원")
    else:
        ed_net = st.number_input(
            "실판매금액 (할인, 옵션 포함)",
            value=float(_val("net_sales_amount", 0)),
            step=1000.0,
            key=f"ed_net_manual_{selected_id}",
        )

    with st.form("ed_edit_form", clear_on_submit=False):
        e1, e2, e3 = st.columns(3)
        ed_sale_date = e1.date_input(
            "주문기준일자",
            value=pd.to_datetime(_val("sale_date", str(today))).date(),
        )
        ed_sale_datetime_str = e2.text_input(
            "주문시작시각 (YYYY-MM-DD HH:MM:SS)",
            value=str(_val("sale_datetime", "")),
        )
        ed_payment_status = e3.selectbox(
            "결제상태",
            ["완료", "취소", "대기", "환불", "기타"],
            index=["완료", "취소", "대기", "환불", "기타"].index(_val("payment_status", "완료"))
            if _val("payment_status", "완료") in ["완료", "취소", "대기", "환불", "기타"]
            else 0,
        )

        e4, e5, e6 = st.columns(3)
        ed_order_channel = e4.text_input("주문채널", value=str(_val("order_channel", "")))
        ed_order_no = e5.text_input("주문번호", value=str(_val("order_no", "")))
        ed_category = e6.text_input("카테고리", value=str(_val("category", "")))

        e7, e8, e9 = st.columns(3)
        ed_product_code_raw = e7.text_input("상품코드", value=str(_val("product_code_raw", "")))
        ed_option_name = e8.text_input("옵션", value=str(_val("option_name", "")))
        ed_taxable_yn = e9.selectbox(
            "과세여부",
            ["과세", "면세", "비과세", ""],
            index=["과세", "면세", "비과세", ""].index(_val("taxable_yn", "과세"))
            if _val("taxable_yn", "과세") in ["과세", "면세", "비과세", ""]
            else 0,
        )

        ed_vat_amount = st.number_input("부가세액", value=int(_val("vat_amount", 0)), step=100)

        e16, e17 = st.columns(2)
        ed_product_discount_name = e16.text_input("상품할인명", value=str(_val("product_discount_name", "")))
        ed_order_discount_name = e17.text_input("주문할인명", value=str(_val("order_discount_name", "")))

        # ── 소매 고객 선택 ──────────────────────────────────────────────────
        # retail_customer_id 컬럼이 DB에 있고 retail_customer_mst 테이블이 있을 때만 표시
        ed_retail_customer_id = None
        has_customer_col = "retail_customer_id" in retail_sales_cols
        customers_df = load_retail_customers_for_select(conn) if has_customer_col else pd.DataFrame()

        if has_customer_col and not customers_df.empty:
            # 현재 값
            current_cid_raw = _val("retail_customer_id", None)
            try:
                current_cid = int(current_cid_raw) if current_cid_raw not in (None, "", 0) and not pd.isna(current_cid_raw) else None
            except (ValueError, TypeError):
                current_cid = None

            # ID → 라벨 매핑 ("─ 고객 미지정 ─"을 맨 앞에)
            id_to_label = {None: "─ 고객 미지정 ─"}
            for _, crow in customers_df.iterrows():
                cid = int(crow["id"]) if pd.notna(crow["id"]) else None
                if cid is None:
                    continue
                name = crow["customer_name"] or "(이름없음)"
                phone = crow["phone"]
                suffix = "" if crow["status"] == "active" else " [비활성]"
                label = f"ID {cid} | {name}"
                if phone:
                    label += f" ({phone})"
                label += suffix
                id_to_label[cid] = label

            # 현재 연결된 고객이 마스터에서 삭제됐거나 비활성으로 빠진 경우 대비
            if current_cid is not None and current_cid not in id_to_label:
                id_to_label[current_cid] = f"ID {current_cid} | [목록에 없는 고객]"

            option_ids = list(id_to_label.keys())
            default_index = option_ids.index(current_cid) if current_cid in option_ids else 0

            ed_retail_customer_id = st.selectbox(
                "고객 선택",
                options=option_ids,
                index=default_index,
                format_func=lambda x: id_to_label.get(x, "─ 고객 미지정 ─"),
                help="비워두면 고객 미지정으로 저장됩니다.",
            )
        elif has_customer_col and customers_df.empty:
            st.caption(
                "등록된 소매 고객이 없습니다. '소매 고객 관리' 메뉴에서 고객을 먼저 등록하세요."
            )

        ed_is_delivery = st.checkbox(
            "택배판매",
            value=(str(_val("delivery_yn", "N")).upper() == "Y"),
            help="체크 시 택배판매로 기록됩니다 (delivery_yn = 'Y').",
        )

        submitted = st.form_submit_button("수정 저장", type="primary")

    if submitted:
        # 날짜/시각 파싱
        try:
            ed_sale_datetime = pd.to_datetime(ed_sale_datetime_str, errors="coerce")
            sale_datetime_val = (
                ed_sale_datetime.strftime("%Y-%m-%d %H:%M:%S")
                if pd.notna(ed_sale_datetime)
                else None
            )
        except Exception:
            sale_datetime_val = None

        ed_product_code = normalize_product_code(ed_product_code_raw)

        update_payload = {
            "sale_date": str(ed_sale_date),
            "sale_datetime": sale_datetime_val,
            "payment_status": ed_payment_status,
            "order_channel": ed_order_channel,
            "order_no": ed_order_no,
            "category": ed_category,
            "product_code_raw": ed_product_code_raw,
            "product_code": ed_product_code,
            "option_name": ed_option_name,
            "taxable_yn": ed_taxable_yn,
            "qty": float(ed_qty),
            "unit_price": float(ed_unit_price),
            "option_price": float(ed_option_price),
            "product_discount_amt": float(ed_product_discount_amt),
            "order_discount_amt": float(ed_order_discount_amt),
            "product_discount_name": ed_product_discount_name,
            "order_discount_name": ed_order_discount_name,
            "net_sales_amount": float(ed_net),
            "vat_amount": float(ed_vat_amount),
            "delivery_yn": "Y" if ed_is_delivery else "N",
            "retail_customer_id": int(ed_retail_customer_id) if ed_retail_customer_id is not None else None,
        }

        # DB에 존재하는 컬럼만 업데이트
        update_payload = {k: v for k, v in update_payload.items() if k in retail_sales_cols}

        if not update_payload:
            st.error("업데이트할 컬럼이 없습니다.")
            return

        set_clause = ", ".join([f'"{k}" = ?' for k in update_payload.keys()])
        params = list(update_payload.values()) + [int(selected_id)]

        try:
            conn.execute(f"UPDATE retail_sales SET {set_clause} WHERE id = ?", params)
            conn.commit()
            st.success(f"ID {selected_id} 수정 완료.")
            st.session_state["ed_searched"] = False
            st.rerun()
        except Exception as e:
            conn.rollback()
            st.error(f"수정 오류: {e}")


def render():
    st.subheader("소매 매출 업로드")

    conn = get_conn()

    try:
        if not table_exists(conn, "retail_sales"):
            st.error("retail_sales 테이블이 없습니다.")
            return

        retail_sales_cols = get_table_columns(conn, "retail_sales")
        missing_db_cols = sorted(MIN_REQUIRED_DB_COLUMNS - retail_sales_cols)
        if missing_db_cols:
            st.error(
                "retail_sales 테이블의 필수 컬럼이 부족합니다: "
                + ", ".join(missing_db_cols)
            )
            return

        # 기프트패키지 자동 재고 차감에 필요한 테이블/컬럼 확인 (기존 데이터에는 영향 없음)
        db.init_gift_package_component_table()
        db.init_stock_out_table()
        db.init_store_tables()
        retail_sales_cols = get_table_columns(conn, "retail_sales")
        gift_map = load_gift_package_map(conn)
        gift_names = load_gift_package_names(conn)

        store_code = select_store(
            "매장", key="retail_upload_store",
            help_text="업로드할 POS 파일이 어느 매장 것인지 선택하세요. 매장마다 POS 파일을 따로 올립니다.",
        )
        uploaded_file = st.file_uploader("엑셀 파일 업로드", type=["xlsx"])

        only_completed = st.checkbox(
            "결제상태가 '완료'인 주문만 업로드 (완료 후 취소된 내역 포함)",
            value=True,
            help="체크 시: '완료' 상태 행과, 완료된 주문번호에 연결된 '취소' 행을 모두 포함합니다. "
                 "취소 행을 제외하면 취소된 매출이 차감되지 않아 매출이 과계상됩니다.",
        )
        skip_duplicates = st.checkbox("중복 데이터는 건너뛰기", value=True)
        replace_period = st.checkbox("같은 기간 기존 데이터를 삭제 후 재업로드", value=False)

        if uploaded_file is None:
            st.info(f"'{ITEM_SHEET_NAME}' 시트를 업로드 대상으로 사용합니다.")
        else:
            try:
                df_item_raw = load_excel(uploaded_file)
            except Exception as e:
                st.error(f"엑셀 읽기 오류: {e}")
                return

            missing_cols = [col for col in REQUIRED_COLUMNS if col not in df_item_raw.columns]
            if missing_cols:
                st.error("필수 컬럼이 없습니다: " + ", ".join(missing_cols))
                st.write("현재 컬럼 목록", list(df_item_raw.columns))
                return

            df = clean_item_df(df_item_raw)
            df["store_code"] = store_code

            if only_completed:
                # '완료' 상태인 주문번호 집합을 먼저 추출
                completed_order_nos = set(
                    df.loc[df["payment_status"] == "완료", "order_no"]
                )
                # '완료' 행 + 완료된 주문에 속하는 '취소' 행을 모두 포함
                # (대기·환불 등 무관한 상태의 행은 제외)
                df = df[
                    (df["payment_status"] == "완료")
                    | (
                        (df["payment_status"] == "취소")
                        & (df["order_no"].isin(completed_order_nos))
                    )
                ].copy()

            if df.empty:
                st.warning("업로드 가능한 데이터가 없습니다.")
                return

            # 택배비 레코드 기준 delivery_yn 자동 매칭 키 (같은 주문번호 + 같은 날짜 시:분)
            delivery_keys = build_delivery_match_keys(df)
            df["delivery_yn_auto"] = df.apply(lambda r: "Y" if row_matches_delivery(r, delivery_keys) else "N", axis=1)

            validation = validate_item_df(df)
            validation["택배 매칭(delivery_yn=Y)"] = int((df["delivery_yn_auto"] == "Y").sum())

            product_codes = fetch_product_codes(conn)
            st.caption("상품코드 매핑 기준: product_mst + non_cigar_product_mst")

            if product_codes:
                df["product_mapped"] = df["product_code"].isin(product_codes)
                unmapped_df = df[~df["product_mapped"]][["product_code_raw", "product_code"]].drop_duplicates()
                validation["상품코드 미매핑"] = int(len(unmapped_df))
            else:
                unmapped_df = pd.DataFrame(columns=["product_code_raw", "product_code"])
                validation["상품코드 미매핑"] = 0

            duplicate_count = 0
            if skip_duplicates:
                for _, row in df.iterrows():
                    if is_duplicate_row(conn, row):
                        duplicate_count += 1
            validation["중복 예상"] = duplicate_count

            c1, c2, c3, c4 = st.columns(4)
            metrics = list(validation.items())
            for idx, (label, value) in enumerate(metrics):
                [c1, c2, c3, c4][idx % 4].metric(label, f"{value:,}")

            sale_from = df["sale_date"].min()
            sale_to = df["sale_date"].max()
            st.caption(f"업로드 대상 매장: {store_code} / 기간: {sale_from} ~ {sale_to}")

            with st.expander("미리보기", expanded=True):
                preview_cols = [
                    "sale_date",
                    "sale_datetime",
                    "payment_status",
                    "order_no",
                    "product_code_raw",
                    "product_code",
                    "category",
                    "qty",
                    "unit_price",
                    "net_sales_amount",
                    "vat_amount",
                    "delivery_yn_auto",
                ]
                st.dataframe(df[preview_cols].head(30), use_container_width=True)

            if not unmapped_df.empty:
                with st.expander("상품코드 미매핑 목록", expanded=False):
                    st.dataframe(unmapped_df, use_container_width=True)

            required_fail_count = (
                validation["주문번호 누락"]
                + validation["판매일시 누락"]
                + validation["상품코드 누락"]
                + validation["수량 오류"]
                + validation["판매금액 오류"]
            )
            unmapped_count = validation["상품코드 미매핑"]
            can_upload = required_fail_count == 0 and unmapped_count == 0

            other_dups = other_store_duplicates(conn, df, store_code)
            if other_dups:
                where = ", ".join(f"{k} {v:,}건" for k, v in other_dups.items())
                st.error(
                    f"이 파일의 판매가 이미 다른 매장에 올라가 있습니다 ({where}). "
                    f"매장 선택({store_code})이 맞는지 확인하세요."
                )
                if not st.checkbox(f"확인했습니다. {store_code} 매장으로 업로드합니다.", key="retail_upload_store_confirm"):
                    can_upload = False

            if not can_upload:
                reasons = []
                if required_fail_count > 0:
                    reasons.append(f"필수값 오류 {required_fail_count:,}건")
                if unmapped_count > 0:
                    reasons.append(f"상품코드 미매핑 {unmapped_count:,}건")
                st.error(
                    "업로드를 진행할 수 없습니다: " + ", ".join(reasons)
                    + ". 데이터를 수정한 후 다시 업로드해주세요."
                )

            if st.button("업로드 실행", type="primary", disabled=not can_upload):
                cur = conn.cursor()
                inserted = 0
                skipped = 0
                failed = 0
                gift_deducted_lines = 0
                gift_skipped_cancel = 0

                try:
                    conn.execute("BEGIN")

                    if replace_period and sale_from and sale_to:
                        deleted_count = delete_existing_period_data(
                            conn,
                            str(sale_from),
                            str(sale_to),
                            store_code,
                        )
                        st.info(f"기존 기간 데이터 삭제({store_code}): {deleted_count:,}건")

                    upload_id = insert_upload_history(
                        conn=conn,
                        file_name=uploaded_file.name,
                        source_sheet_name=ITEM_SHEET_NAME,
                        total_rows=len(df),
                        success_rows=0,
                        fail_rows=0,
                        upload_period_from=str(sale_from) if sale_from else None,
                        upload_period_to=str(sale_to) if sale_to else None,
                        note="업로드 시작",
                    )

                    for _, row in df.iterrows():
                        if (
                            safe_str(row["order_no"]) == ""
                            or pd.isna(row["sale_datetime"])
                            or safe_str(row["product_code_raw"]) == ""
                            or pd.isna(row["qty"])
                            or pd.isna(row["net_sales_amount"])
                        ):
                            failed += 1
                            continue

                        if skip_duplicates and is_duplicate_row(conn, row):
                            skipped += 1
                            continue

                        payload = build_insert_payload(
                            row=row,
                            db_columns=retail_sales_cols,
                            upload_id=upload_id,
                            source_file_name=uploaded_file.name,
                            delivery_yn=row.get("delivery_yn_auto", "N"),
                        )

                        if not payload:
                            failed += 1
                            continue

                        columns_sql = ", ".join(payload.keys())
                        placeholders = ", ".join(["?"] * len(payload))
                        cur.execute(
                            f"INSERT INTO retail_sales ({columns_sql}) VALUES ({placeholders})",
                            tuple(payload.values()),
                        )
                        inserted += 1

                        # 기프트패키지 판매분 자동 재고 차감 (선물세트)
                        # 취소 행은 반품 처리 방식이 별도 검토 필요하므로 우선 자동 차감 대상에서 제외
                        if row["product_code"] in gift_map:
                            if row.get("payment_status") == "취소":
                                gift_skipped_cancel += 1
                            else:
                                gift_deducted_lines += deduct_gift_package_stock(
                                    conn=conn,
                                    gift_map=gift_map,
                                    order_no=row["order_no"],
                                    gift_product_code=row["product_code"],
                                    sold_qty=row["qty"],
                                    out_date=str(row["sale_date"]),
                                    gift_product_name=gift_names.get(row["product_code"], ""),
                                    store_code=store_code,
                                )

                    update_upload_history(
                        conn=conn,
                        upload_id=upload_id,
                        success_rows=inserted,
                        fail_rows=failed,
                        note=f"완료 / 중복스킵 {skipped}건",
                    )

                    conn.commit()
                    st.success(
                        f"업로드 완료: 저장 {inserted:,}건 / 중복 스킵 {skipped:,}건 / 실패 {failed:,}건"
                    )
                    if gift_deducted_lines or gift_skipped_cancel:
                        msg = f"기프트패키지 자동 재고 차감(선물세트): {gift_deducted_lines:,}건 등록"
                        if gift_skipped_cancel:
                            msg += f" / 취소 건 {gift_skipped_cancel:,}건은 자동 차감 제외(수동 확인 필요)"
                        st.info(msg)

                except Exception as e:
                    conn.rollback()
                    st.error(f"업로드 중 오류 발생: {e}")

        render_manual_input(conn, retail_sales_cols)
        render_edit_delete(conn, retail_sales_cols)

    finally:
        conn.close()