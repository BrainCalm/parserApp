"""Дашборд истории цен Goldapple (Streamlit + Plotly + pandas).

Установка и запуск:
    pip install streamlit plotly
    streamlit run dashboard.py

База данных читается из ./data/goldapple.db (путь относительно этого файла).
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

DB_PATH = Path(__file__).resolve().parent / "data" / "goldapple.db"


@st.cache_data(ttl=60)
def load_products() -> pd.DataFrame:
    """Загружает таблицу products. Пустой DataFrame, если БД ещё нет."""
    if not DB_PATH.exists():
        return pd.DataFrame()
    try:
        conn = sqlite3.connect(DB_PATH)
    except sqlite3.Error:
        return pd.DataFrame()
    try:
        return pd.read_sql_query("SELECT * FROM products", conn)
    except (sqlite3.Error, ValueError):
        return pd.DataFrame()
    finally:
        conn.close()


@st.cache_data(ttl=60)
def load_snapshots() -> pd.DataFrame:
    """Загружает таблицу price_snapshots. Пустой DataFrame, если БД ещё нет."""
    if not DB_PATH.exists():
        return pd.DataFrame()
    try:
        conn = sqlite3.connect(DB_PATH)
    except sqlite3.Error:
        return pd.DataFrame()
    try:
        return pd.read_sql_query("SELECT * FROM price_snapshots", conn)
    except (sqlite3.Error, ValueError):
        return pd.DataFrame()
    finally:
        conn.close()


@st.cache_data(ttl=60)
def load_product_details() -> pd.DataFrame:
    """Загружает таблицу product_details. Пустой DataFrame, если БД или таблицы ещё нет."""
    if not DB_PATH.exists():
        return pd.DataFrame()
    try:
        conn = sqlite3.connect(DB_PATH)
    except sqlite3.Error:
        return pd.DataFrame()
    try:
        return pd.read_sql_query("SELECT * FROM product_details", conn)
    except (sqlite3.Error, ValueError):
        return pd.DataFrame()
    finally:
        conn.close()


def _latest_per_product(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Последний снимок цены для каждого товара (по max scraped_at)."""
    if snapshots.empty or "scraped_at" not in snapshots.columns:
        return pd.DataFrame()
    return snapshots.sort_values("scraped_at").groupby("product_id", as_index=False).tail(1)


def main() -> None:
    st.set_page_config(page_title="Goldapple — история цен", layout="wide")

    products = load_products()
    snapshots = load_snapshots()

    if products.empty and snapshots.empty:
        st.info("Нет данных. Сначала запустите сбор: python goldapple_products.py")
        st.stop()

    # ---------- Боковая панель: фильтры ----------
    st.sidebar.header("Фильтры")

    if "brand" in products.columns:
        brand_options = sorted({b for b in products["brand"].dropna().unique() if str(b).strip()})
    else:
        brand_options = []
    selected_brands = st.sidebar.multiselect("Бренд", options=brand_options, default=[])

    if "category_url" in products.columns:
        cat_options = sorted({c for c in products["category_url"].dropna().unique() if str(c).strip()})
    else:
        cat_options = []
    selected_cats = st.sidebar.multiselect("Категория", options=cat_options, default=[])

    filtered = products.copy()
    if selected_brands and "brand" in filtered.columns:
        filtered = filtered[filtered["brand"].isin(selected_brands)]
    if selected_cats and "category_url" in filtered.columns:
        filtered = filtered[filtered["category_url"].isin(selected_cats)]

    if filtered.empty:
        st.warning("Нет товаров после применения фильтров.")
        st.stop()

    def product_label(pid: object) -> str:
        row = filtered[filtered["id"] == pid] if "id" in filtered.columns else filtered.iloc[0:0]
        if row.empty:
            return str(pid)
        brand = row.iloc[0].get("brand") or ""
        name = row.iloc[0].get("name") or ""
        return f"{brand} — {name}"

    product_options = filtered["id"].tolist() if "id" in filtered.columns else []
    selected_product = st.sidebar.selectbox("Товар", options=product_options, format_func=product_label)

    st.sidebar.divider()
    if st.sidebar.button("Обновить данные"):
        st.cache_data.clear()
        st.rerun()

    tab_overview, tab_details = st.tabs(["Обзор", "Детали товара"])

    with tab_overview:
        st.title("История цен Goldapple")

        latest = _latest_per_product(snapshots)
        if (
            not filtered.empty
            and "id" in filtered.columns
            and not latest.empty
            and "product_id" in latest.columns
        ):
            latest_filtered = latest[latest["product_id"].isin(filtered["id"])]
        else:
            latest_filtered = pd.DataFrame()

        if (
            "price_rub" in latest_filtered.columns
            and not latest_filtered.empty
        ):
            prices = latest_filtered["price_rub"].dropna()
        else:
            prices = pd.Series(dtype=float)

        if (
            not snapshots.empty
            and "product_id" in snapshots.columns
            and "id" in filtered.columns
        ):
            snap_count = int(snapshots[snapshots["product_id"].isin(filtered["id"])].shape[0])
        else:
            snap_count = 0

        avg_price = float(prices.mean()) if not prices.empty else None
        min_price = float(prices.min()) if not prices.empty else None

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Товаров (после фильтров)", len(filtered))
        col2.metric("Средняя цена (последний снимок)", f"{avg_price:.2f} ₽" if avg_price is not None else "—")
        col3.metric("Минимальная цена (последний снимок)", f"{min_price:.2f} ₽" if min_price is not None else "—")
        col4.metric("Количество снимков цен", snap_count)

        # b) График цены выбранного товара во времени
        st.subheader("Цена выбранного товара во времени")
        if not snapshots.empty and "product_id" in snapshots.columns:
            prod_snaps = snapshots[snapshots["product_id"] == selected_product].sort_values("scraped_at")
        else:
            prod_snaps = pd.DataFrame()
        if (
            not prod_snaps.empty
            and "scraped_at" in prod_snaps.columns
            and "price_rub" in prod_snaps.columns
            and prod_snaps["price_rub"].notna().any()
        ):
            fig = px.line(prod_snaps, x="scraped_at", y="price_rub", markers=True)
            fig.update_xaxes(title_text="Дата сбора")
            fig.update_yaxes(title_text="Цена, руб.")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Нет снимков цены для выбранного товара.")

        # c) Гистограмма последних цен
        st.subheader("Распределение последних цен")
        if not prices.empty:
            hist_df = pd.DataFrame({"Цена, руб.": prices})
            fig_hist = px.histogram(hist_df, x="Цена, руб.", nbins=20)
            fig_hist.update_layout(title_text="Гистограмма последних цен, руб.")
            st.plotly_chart(fig_hist, use_container_width=True)
        else:
            st.info("Нет данных о ценах для гистограммы.")

        # d) Таблица последних снимков (до 50 строк)
        st.subheader("Последние снимки цен (до 50)")
        rows = []
        if not latest_filtered.empty and "product_id" in latest_filtered.columns and "id" in filtered.columns:
            name_by_id = dict(zip(filtered["id"], filtered.get("name", [""] * len(filtered))))
            brand_by_id = dict(zip(filtered["id"], filtered.get("brand", [""] * len(filtered))))
            ordered = latest_filtered.sort_values("scraped_at", ascending=False).head(50)
            for _, r in ordered.iterrows():
                rows.append(
                    {
                        "товар/name": name_by_id.get(r["product_id"], ""),
                        "brand": brand_by_id.get(r["product_id"], ""),
                        "price_rub": r.get("price_rub"),
                        "scraped_at": r.get("scraped_at"),
                    }
                )
        if rows:
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        else:
            st.info("Нет снимков для таблицы.")

    with tab_details:
        st.subheader("Детали товара")

        details_df = load_product_details()

        product_options = filtered["id"].tolist() if "id" in filtered.columns else []
        if product_options and selected_product in product_options:
            details_index = product_options.index(selected_product)
        else:
            details_index = 0
        chosen_id = st.selectbox(
            "Выбор товара",
            options=product_options,
            format_func=product_label,
            index=details_index,
            key="details_product",
        )

        if (
            details_df.empty
            or "item_id" not in details_df.columns
            or chosen_id not in set(details_df["item_id"].tolist())
        ):
            st.info("Детали для этого товара ещё не собраны.")
        else:
            row = details_df[details_df["item_id"] == chosen_id].iloc[0]

            try:
                chars = json.loads(row.get("characteristics_json")) if row.get("characteristics_json") else {}
            except (json.JSONDecodeError, TypeError):
                chars = {}
            if not isinstance(chars, dict):
                chars = {}

            chars_rows = []
            for name, value in chars.items():
                if value is None:
                    display = "—"
                elif isinstance(value, (str, int, float, bool)):
                    display = value
                else:
                    display = json.dumps(value, ensure_ascii=False)
                chars_rows.append({"Характеристика": str(name), "Значение": display})
            chars_df = pd.DataFrame(chars_rows, columns=["Характеристика", "Значение"])
            if chars_df.empty:
                st.info("Характеристик нет.")
            else:
                st.dataframe(chars_df, use_container_width=True, hide_index=True)

            with st.expander("Описание", expanded=False):
                st.write(row.get("description") or "—")
            with st.expander("Применение", expanded=False):
                st.write(row.get("usage") or "—")
            with st.expander("Состав", expanded=False):
                st.write(row.get("ingredients") or "—")

            fetched_at = row.get("fetched_at")
            if fetched_at:
                st.caption(f"Обновлено: {fetched_at}")


if __name__ == "__main__":
    main()
