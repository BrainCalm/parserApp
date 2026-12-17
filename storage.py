"""Хранение истории цен в SQLite (./data/goldapple.db)."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "data" / "goldapple.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT,
    brand TEXT,
    link TEXT,
    category_url TEXT,
    first_seen_at TEXT,
    last_seen_at TEXT
);

CREATE TABLE IF NOT EXISTS price_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id TEXT,
    price_rub REAL,
    price_signed_in_rub REAL,
    scraped_at TEXT,
    FOREIGN KEY(product_id) REFERENCES products(id)
);

CREATE INDEX IF NOT EXISTS idx_price_snapshots_product_time
    ON price_snapshots(product_id, scraped_at);

CREATE TABLE IF NOT EXISTS product_details (
    item_id TEXT PRIMARY KEY,
    characteristics_json TEXT,
    description TEXT,
    usage TEXT,
    ingredients TEXT,
    raw_json TEXT,
    fetched_at TEXT
);

CREATE TABLE IF NOT EXISTS scrape_progress (
    batch_id INTEGER PRIMARY KEY,
    started_at TEXT,
    finished_at TEXT,
    item_ids_json TEXT,
    status TEXT
);
"""


def _connect() -> sqlite3.Connection:
    """Создаёт папку с базой и возвращает соединение с включёнными foreign keys."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    """Создаёт таблицы и индекс, если они ещё не существуют."""
    conn.executescript(SCHEMA)


def save_to_db(products: list[dict]) -> None:
    """Сохраняет снимки цен товаров в SQLite одной транзакцией.

    Каждый товар: вставка в products (INSERT OR IGNORE), обновление
    last_seen_at и обязательная вставка строки в price_snapshots.
    Товары без id пропускаются.
    """
    conn = _connect()
    try:
        init_db(conn)
        ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with conn:
            for product in products:
                product_id = product.get("id")
                if not product_id:
                    continue
                conn.execute(
                    """
                    INSERT OR IGNORE INTO products
                        (id, name, brand, link, category_url, first_seen_at, last_seen_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        product_id,
                        product.get("name"),
                        product.get("brand"),
                        product.get("link"),
                        product.get("category_url"),
                        ts,
                        ts,
                    ),
                )
                conn.execute(
                    "UPDATE products SET last_seen_at = ? WHERE id = ?",
                    (ts, product_id),
                )
                conn.execute(
                    """
                    INSERT INTO price_snapshots
                        (product_id, price_rub, price_signed_in_rub, scraped_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (
                        product_id,
                        product.get("price_rub"),
                        product.get("price_signed_in_rub"),
                        ts,
                    ),
                )
    finally:
        conn.close()


_NAME_KEYS = ("name", "title", "key", "label")
_VALUE_KEYS = ("value", "values", "text")


def extract_characteristics(payload: dict) -> dict:
    """Характеристики товара -> плоский словарь {имя: значение}.

    characteristics из get_product может быть:
      * словарем {имя: значение} (как в реальном ответе goldapple-mcp) —
        возвращаем его копию как есть;
      * списком атрибутов (как в сырых данных карточки) — сводим к плоскому
        словарю: имя берём из поля name/title/key/label, значение — из
        value/values/text, а если таких нет — из единственного оставшегося
        поля; нераспознаваемый элемент -> ключ str(element), значение "";
      * отсутствует/None/другом типе — {}.
    Ничего не отфильтровываем по имени: все характеристики всех типов
    товаров остаются, ничего не теряется.
    """
    raw = payload.get("characteristics") if isinstance(payload, dict) else None

    if isinstance(raw, dict):
        return dict(raw)

    if isinstance(raw, list):
        flat: dict[str, object] = {}
        for element in raw:
            if isinstance(element, dict):
                name_key = next((k for k in _NAME_KEYS if k in element), None)
                if name_key is None:
                    flat[str(element)] = ""
                    continue
                name = str(element[name_key])
                value_key = next((k for k in _VALUE_KEYS if k in element), None)
                if value_key is not None:
                    value = element[value_key]
                else:
                    rest = {k: v for k, v in element.items() if k != name_key}
                    value = next(iter(rest.values())) if len(rest) == 1 else element
                flat[name] = value
            else:
                flat[str(element)] = ""
        return flat

    return {}


def save_product_details(details: dict[str, dict]) -> None:
    """Сохраняет детали товаров (характеристики, описание, состав) в product_details.

    Схема обеспечивается тем же соединением (init_db через executescript).
    Пустой details — не ошибка. Одна транзакция на всю пачку; fetched_at — одна
    метка времени на пачку. INSERT OR REPLACE: при повторном сборе строка
    обновляется, дублей не появляется.
    """
    if not details:
        return
    conn = _connect()
    try:
        init_db(conn)
        ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with conn:
            for item_id, payload in details.items():
                if not item_id:
                    continue
                if not isinstance(payload, dict):
                    payload = {}
                chars = extract_characteristics(payload)

                description = payload.get("description")
                if description is not None and not isinstance(description, str):
                    description = json.dumps(description, ensure_ascii=False)
                usage = payload.get("usage")
                if usage is not None and not isinstance(usage, str):
                    usage = json.dumps(usage, ensure_ascii=False)
                ingredients = payload.get("ingredients")
                if ingredients is not None and not isinstance(ingredients, str):
                    ingredients = json.dumps(ingredients, ensure_ascii=False)

                conn.execute(
                    """
                    INSERT OR REPLACE INTO product_details
                        (item_id, characteristics_json, description, usage, ingredients, raw_json, fetched_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item_id,
                        json.dumps(chars, ensure_ascii=False),
                        description,
                        usage,
                        ingredients,
                        json.dumps(payload, ensure_ascii=False),
                        ts,
                    ),
                )
    finally:
        conn.close()


def get_item_ids_with_details() -> set[str]:
    """Возвращает множество item_id, для которых уже собраны детали в БД."""
    if not DB_PATH.exists():
        return set()
    conn = _connect()
    try:
        return {row[0] for row in conn.execute("SELECT item_id FROM product_details")}
    except sqlite3.OperationalError:
        # таблицы product_details ещё нет
        return set()
    finally:
        conn.close()


def get_completed_batches() -> set[int]:
    """Возвращает batch_id батчей со статусом 'done'.

    Если БД или таблица scrape_progress отсутствуют — пустое множество.
    """
    if not DB_PATH.exists():
        return set()
    conn = _connect()
    try:
        return {
            row[0]
            for row in conn.execute(
                "SELECT batch_id FROM scrape_progress WHERE status = 'done'"
            )
        }
    except sqlite3.OperationalError:
        # таблицы scrape_progress ещё нет
        return set()
    finally:
        conn.close()


def has_unfinished_batches() -> bool:
    """True, если есть хотя бы одна строка со статусом != 'done'
    (failed / in_progress). Если БД или таблица отсутствуют — False."""
    if not DB_PATH.exists():
        return False
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT 1 FROM scrape_progress WHERE status != 'done' LIMIT 1"
        ).fetchone()
        return row is not None
    except sqlite3.OperationalError:
        return False
    finally:
        conn.close()


def reset_progress() -> None:
    """Удаляет все строки scrape_progress. Если БД отсутствует — ничего не делает."""
    if not DB_PATH.exists():
        return
    conn = _connect()
    try:
        init_db(conn)
        with conn:
            conn.execute("DELETE FROM scrape_progress")
    finally:
        conn.close()


def save_batch_progress(
    batch_id: int,
    item_ids: list[str],
    status: str,
    started_at: str | None,
    finished_at: str | None,
) -> None:
    """Вставляет или заменяет строку прогресса батча. Одна транзакция.

    Схема гарантируется вызовом init_db перед изменением.
    """
    conn = _connect()
    try:
        init_db(conn)
        item_ids_json = json.dumps(item_ids, ensure_ascii=False)
        with conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO scrape_progress
                    (batch_id, started_at, finished_at, item_ids_json, status)
                VALUES (?, ?, ?, ?, ?)
                """,
                (batch_id, started_at, finished_at, item_ids_json, status),
            )
    finally:
        conn.close()


def get_details_fetched_at() -> dict[str, str]:
    """item_id -> fetched_at из product_details. Если БД/таблицы нет — {}."""
    if not DB_PATH.exists():
        return {}
    conn = _connect()
    try:
        return {
            row[0]: row[1]
            for row in conn.execute(
                "SELECT item_id, fetched_at FROM product_details"
            )
        }
    except sqlite3.OperationalError:
        return {}
    finally:
        conn.close()


def get_all_product_ids() -> list[str]:
    """Все id из products (без NULL/пустых), отсортировано. Если нет БД — []."""
    if not DB_PATH.exists():
        return []
    conn = _connect()
    try:
        return [
            row[0]
            for row in conn.execute("SELECT id FROM products ORDER BY id")
            if row[0]
        ]
    except sqlite3.OperationalError:
        return []
    finally:
        conn.close()


def get_product_ids_by_brands(brands: list[str]) -> list[str]:
    """id из products, чей бренд входит в brands (регистр и пробелы не важны).

    Если brands пуст — все непустые id (как get_all_product_ids).
    Если БД или таблица products отсутствует — [].
    Фильтрация по бренду на стороне Python (Unicode-безопасно, без SQLite LOWER).
    """
    if not brands:
        return get_all_product_ids()
    if not DB_PATH.exists():
        return []
    wanted = {b.strip().lower() for b in brands if b and b.strip()}
    if not wanted:
        return get_all_product_ids()
    conn = _connect()
    try:
        try:
            rows = conn.execute("SELECT id, brand FROM products").fetchall()
        except sqlite3.OperationalError:
            # таблица products ещё не создана
            return []
        ids: set[str] = set()
        for item_id, brand in rows:
            if not item_id:
                continue
            if str(brand or "").strip().lower() in wanted:
                ids.add(str(item_id))
        return sorted(ids)
    finally:
        conn.close()
