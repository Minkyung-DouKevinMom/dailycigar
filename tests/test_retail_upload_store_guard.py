"""소매 업로드: 매장 선택을 잘못해 같은 POS 파일을 다른 매장으로 올리는 실수 감지."""
from __future__ import annotations

import sqlite3

import pandas as pd

from modules.management import retail_upload as ru


def _conn():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        """CREATE TABLE retail_sales (order_no TEXT, product_code_raw TEXT, sale_datetime TEXT,
           qty REAL, net_sales_amount REAL, store_code TEXT NOT NULL DEFAULT '망포')"""
    )
    conn.executemany(
        "INSERT INTO retail_sales VALUES (?,?,?,?,?,?)",
        [("001", "콜라", "2026-12-24 19:00:00", 1, 5000, "망포"),
         ("002", "시가차지", "2026-12-24 20:00:00", 1, 20000, "망포")],
    )
    return conn


def _df(rows):
    df = pd.DataFrame(rows, columns=["order_no", "product_code_raw", "sale_datetime", "qty", "net_sales_amount"])
    df["sale_datetime"] = pd.to_datetime(df["sale_datetime"])
    return df


def test_same_file_under_other_store_is_flagged():
    df = _df([("001", "콜라", "2026-12-24 19:00:00", 1, 5000),
              ("002", "시가차지", "2026-12-24 20:00:00", 1, 20000)])
    assert ru.other_store_duplicates(_conn(), df, "영통") == {"망포": 2}


def test_same_store_or_new_sales_not_flagged():
    conn = _conn()
    same = _df([("001", "콜라", "2026-12-24 19:00:00", 1, 5000)])
    assert ru.other_store_duplicates(conn, same, "망포") == {}
    # 영통 POS 도 주문번호가 001 부터 시작하지만 일시·상품이 다르면 다른 판매
    new = _df([("001", "아메리카노", "2026-12-24 19:05:00", 1, 5000)])
    assert ru.other_store_duplicates(conn, new, "영통") == {}
