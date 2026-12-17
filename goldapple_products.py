"""Сбор товаров категории goldapple.ru через MCP-сервер goldapple-mcp.

Что делает:
  1. Запускает MCP-сервер (uvx --from git+... goldapple-mcp) по stdio.
  2. Вызывает инструмент browse_category для указанной категории.
  3. Идёт по страницам, пока приходит has_more (для теста — максимум 3 страницы).
  4. Достаёт id, название, бренд, цену, ссылку и сохраняет в ./data/ (CSV + JSON).
  5. Опционально фильтрует уже полученные данные по бренду на стороне Python.

Требования:
    pip install "mcp>=2.2,<3"
    uv/uvx в PATH (https://docs.astral.sh/uv/)
    Chromium для Playwright (сервер скачает сам при первом вызове); на минимальном
    Linux один раз от root:
        uvx --from playwright playwright install --with-deps --only-shell chromium

Запуск:
    python goldapple_products.py
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from storage import (
    get_all_product_ids,
    get_completed_batches,
    get_details_fetched_at,
    get_product_ids_by_brands,
    has_unfinished_batches,
    reset_progress,
    save_batch_progress,
    save_product_details,
    save_to_db,
)  # локальный модуль: хранение истории цен в SQLite

# --- Параметры выборки -------------------------------------------------------

CATEGORIES = [
    {"url": "https://goldapple.ru/uhod", "max_pages": 20000},
    {"url": "https://goldapple.ru/volosy", "max_pages": 20000},
]
# max_pages можно увеличить для полного сбора всех товаров из категории
CITY = "Москва"
PAGE_SIZE = 24          # сайт отдаёт максимум 24 товара на страницу
# id брендов для фильтрации: id вычисляются вручную из URL сайта при фильтрации по бренду: ?brandobjectid=...
BRAND_OBJECT_IDS = [39890,57248,53182,54103,226408,31213,31673,1107079,293198,25630,841572,72128,863547,255625]
DETAILS_TTL_DAYS = 7    # TTL свежести деталей (дни); старше — запрашивать заново
BATCH_SIZE = 100        # размер батча get_product

BRANDS = ["Ла-кри", "La Roche-Posay","Bioderma","Uriage","Natura Siberica","ICE by NATURA SIBERICA","LIBREDERM","ЦИНОВИТ","Le Santi","VICHY","VOIS","MIXIT","Липобейз","Гельтек"]
FILTER_DURING_COLLECTION = True

# Команда запуска MCP-сервера (та же, что в opencode.json).
# Запускаем локальный форк (соседняя папка) через uvx --from <абсолютный путь>,
# чтобы не тянуть пакет из git и не зависеть от cwd.
#
# Кэш: uvx кэширует сборку (wheel) локальной папки и по умолчанию пересобирает её
# только при изменении pyproject.toml/setup.py/setup.cfg, поэтому правки в src/
# (например, новый параметр brand_object_ids) не попадали в уже созданное окружение.
# Кэш инвалидирует `tool.uv.cache-keys` в pyproject.toml форка (ключ включает
# pyproject.toml и src/**/*.py), так что --reinstall не нужен: он пересоздавал бы
# окружение при каждом запуске скрипта. Подстраховка от устаревшей сборки —
# _assert_brand_filter_supported().
MCP_COMMAND = "uvx"
MCP_ARGS = [
    "--from",
    str(Path(__file__).resolve().parent.parent / "goldapple-mcp"),
    "goldapple-mcp",
]

DATA_DIR = Path("./data")

# --- Логирование (настраивается один раз при импорте модуля) ------------
LOG_DIR = Path(__file__).resolve().parent / "data"
LOG_DIR.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stderr),  # stdout оставляем чистым для MCP stdio
        logging.FileHandler(LOG_DIR / "scrape.log", mode="a", encoding="utf-8"),
    ],
    force=True,
)
logger = logging.getLogger("goldapple")


def server_env() -> dict[str, str]:
    """Окружение для MCP-сервера.

    Значения по умолчанию можно переопределить переменными окружения.
    GOLDAPPLE_PROXY нужен только вне России (российский прокси).
    """
    env = dict(os.environ)
    env.setdefault("GOLDAPPLE_CITY", CITY)
    env.setdefault("GOLDAPPLE_MIN_INTERVAL", "4.0")  # антибот: серийные запросы >4 подряд могут дать 403
    # env.setdefault("GOLDAPPLE_PROXY", "http://user:pass@host:3128")  # только вне РФ
    return env


def result_payload(res) -> dict:
    """Достаёт данные из результата вызова MCP (structured или JSON-текст)."""
    if res.is_error:
        text = "; ".join(getattr(c, "text", str(c)) for c in res.content)
        raise _ToolError(f"Ошибка инструмента: {text}")
    if res.structured_content is not None:
        return res.structured_content
    return json.loads(res.content[0].text)


def extract_item(item: dict, category_url: str) -> dict:
    """Приводит товар из browse_category к плоской строке.

    В ответе сервера нет поля price_rub: есть price_guest_rub (цена гостя)
    и price_signed_in_rub (цена после входа). В колонку price_rub кладём
    цену гостя — именно её видит неавторизованный посетитель.
    """
    return {
        "id": item.get("item_id"),
        "name": item.get("name"),
        "brand": item.get("brand"),
        "price_rub": item.get("price_guest_rub"),
        "price_signed_in_rub": item.get("price_signed_in_rub"),
        "link": item.get("url"),
        "category_url": category_url,
    }


def _tool_input_schema(tool) -> dict:
    """inputSchema инструмента из tools/list.

    В mcp>=2.2 (диапазон из docstring) поле модели называется input_schema
    (на проводе — inputSchema); в mcp 1.x поле называлось inputSchema.
    """
    schema = getattr(tool, "input_schema", None)
    if not isinstance(schema, dict):
        schema = getattr(tool, "inputSchema", None)
    return schema if isinstance(schema, dict) else {}


async def _assert_brand_filter_supported(session: ClientSession) -> None:
    """Останавливает запуск, если сервер не знает параметр brand_object_ids.

    uvx кэширует сборку (wheel) локальной папки. Кэш инвалидируется
    tool.uv.cache-keys в pyproject.toml форка, но если сервер всё же запустился
    из старой сборки, неизвестный аргумент инструмента молча игнорируется,
    и возвращается вся категория без фильтра. Поэтому проверяем схему сразу
    после initialize(), до первого запроса к сайту.
    """
    if not BRAND_OBJECT_IDS:
        return
    result = await session.list_tools()
    tool = next((t for t in result.tools if t.name == "browse_category"), None)
    properties = _tool_input_schema(tool).get("properties") if tool is not None else None
    if not isinstance(properties, dict) or "brand_object_ids" not in properties:
        reason = (
            "инструмент browse_category не объявлен сервером"
            if tool is None
            else "в схеме инструмента browse_category нет поля brand_object_ids"
        )
        message = (
            f"MCP-сервер goldapple-mcp не поддерживает фильтр по брендам: {reason}. "
            "Вероятно, uvx запустил устаревшее окружение (кэш сборки локальной папки "
            "должен инвалидироваться tool.uv.cache-keys в pyproject.toml форка). "
            "Выполните `uv cache clean goldapple-mcp`, при необходимости обновите uv "
            "(uv self update) и проверьте, что в src/goldapple_mcp/server.py локального "
            "форка у browse_category есть параметр brand_object_ids."
        )
        logger.error("[mcp] %s", message)
        raise RuntimeError(message)
    logger.info(
        "[mcp] browse_category: параметр brand_object_ids есть в схеме сервера — фильтр включён"
    )


async def fetch_products() -> list[dict]:
    """Проходит страницы категорий и собирает товары без дублей."""
    params = StdioServerParameters(command=MCP_COMMAND, args=MCP_ARGS, env=server_env())

    products: list[dict] = []
    seen_ids: set = set()

    wanted: set[str] = set()
    if FILTER_DURING_COLLECTION and BRANDS:
        wanted = {b.strip().lower() for b in BRANDS if b.strip()}

    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            # до первого запроса убеждаемся, что сервер поддерживает фильтр по брендам
            await _assert_brand_filter_supported(session)

            for idx, cat in enumerate(CATEGORIES, start=1):
                url = cat["url"]
                max_pages = int(cat.get("max_pages", 3))
                cat_collected = 0
                category_raw = 0
                category_total_found = None
                pages = 0
                page = 1

                logger.info("[category] start: %s", url)

                while page <= max_pages:
                    page_ok = False
                    last_exc = None
                    for attempt in (1, 2):
                        try:
                            tool_args = {
                                "category": url,
                                "page": page,
                                "limit": PAGE_SIZE,
                                "city": CITY,
                            }
                            #if BRAND_OBJECT_IDS:
                            #    tool_args["brand_object_ids"] = BRAND_OBJECT_IDS
                            res = await session.call_tool("browse_category", tool_args)
                            data = result_payload(res)
                            category_total_found = data.get("total_found")
                            # category_id — для сверки categoryId из DevTools с тем,
                            # что реально прислал сервер
                            category_block = data.get("category") or {}
                            category_id = (
                                category_block.get("id") if isinstance(category_block, dict) else None
                            )
                            # полный список brand_object_ids логируется один раз строкой
                            # [config] при старте, поэтому здесь он не повторяется
                            logger.info(
                                "[browse] category=%s page=%s category_id=%s total_found=%s page_items=%s "
                                "brand_filter=%s",
                                url,
                                page,
                                category_id,
                                category_total_found,
                                len(data.get("items") or []),
                                "on" if BRAND_OBJECT_IDS else "off",
                            )
                            page_ok = True
                            break
                        except Exception as exc:
                            last_exc = exc
                            low = str(exc).lower()
                            if attempt == 1 and ("403" in low or "blocked" in low):
                                logger.warning(
                                    "[warn] browse_category %s page=%s: 403/блокировка (%s), "
                                    "повтор страницы через 10 с",
                                    url,
                                    page,
                                    exc,
                                )
                                await asyncio.sleep(10)
                                continue
                            break

                    if not page_ok:
                        error_text = str(last_exc) if last_exc is not None else "unknown error"
                        logger.error(
                            "[error] browse_category %s page=%s: %s", url, page, error_text
                        )
                        is_tool = isinstance(last_exc, _ToolError) if last_exc is not None else False
                        etype = _classify_error(last_exc, is_tool_error=is_tool)
                        errors_by_type[etype] = errors_by_type.get(etype, 0) + 1
                        logger.info(
                            "[category] progress saved: url=%s pages_done=%s items=%s",
                            url,
                            pages,
                            cat_collected,
                        )
                        break

                    items = data.get("items") or []
                    RUN["total_from_browse"] += len(items)
                    category_raw += len(items)

                    for item in items:
                        row = extract_item(item, url)
                        item_id = row["id"]
                        if item_id is None or item_id in seen_ids:
                            continue
                        if wanted and (row.get("brand") or "").strip().lower() not in wanted:
                            continue
                        seen_ids.add(item_id)
                        products.append(row)
                        cat_collected += 1

                    pages += 1
                    has_more = bool(data.get("has_more"))
                    logger.info(
                        "[page] category=%s page=%s items=%s has_more=%s",
                        url,
                        page,
                        len(items),
                        has_more,
                    )

                    if not has_more:
                        break
                    page += 1

                logger.info(
                    "[category] done: %s total_found=%s collected=%s pages=%s brand_filter=%s",
                    url,
                    category_total_found,
                    cat_collected,
                    pages,
                    "on" if BRAND_OBJECT_IDS else "off",
                )
                if category_raw < 100:
                    logger.warning(
                        "[warn] category %s returned only %s items — possible early stop or anti-bot block",
                        url,
                        category_raw,
                    )

    return products


def _min_interval() -> float:
    """Минимальная пауза между вызовами get_product (сек).

    GOLDAPPLE_MIN_INTERVAL из окружения (по умолчанию 4.0). Не парсится ->
    4.0; ниже порога 0.5 -> 0.5.
    """
    try:
        interval = float(os.getenv("GOLDAPPLE_MIN_INTERVAL", "4.0"))
    except (TypeError, ValueError):
        return 4.0
    if interval != interval or interval == float("inf") or interval == float("-inf"):
        return 4.0
    return max(interval, 0.5)


def _is_fresh(fetched_at: str | None, now: datetime, ttl_days: int) -> bool:
    """True, если детали ещё свежие (fetched_at не старше ttl_days).

    None / неразборчивая дата / возраст >= ttl_days -> False.
    Наивные даты считаем UTC.
    """
    if fetched_at is None:
        return False
    try:
        dt = datetime.fromisoformat(fetched_at)
    except ValueError:
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (now - dt) < timedelta(days=ttl_days)


def _is_block_error(text: str) -> bool:
    """True, если текст ошибки похож на антибот-блокировку."""
    low = text.lower()
    return any(
        sub in low
        for sub in (
            "403", "forbidden", "blocked", "block", "too many", "429",
            "captcha", "rate limit", "антибот",
        )
    )


class _ToolError(RuntimeError):
    """Маркер: инструмент MCP вернул is_error (не сетевое исключение)."""


RUN: dict[str, int] = {
    "total_from_browse": 0,
    "total_after_filter": 0,
    "total_details_requested": 0,
    "total_details_ok": 0,
    "total_details_error": 0,
}
errors_by_type: dict[str, int] = {}


def _classify_error(exc_or_text: object, is_tool_error: bool = False) -> str:
    """Классифицирует ошибку (приоритет: 403 -> timeout -> tool_error -> other)."""
    text = str(exc_or_text).lower()
    if any(sub in text for sub in ("403", "forbidden", "blocked", "block")):
        return "403"
    if (
        any(sub in text for sub in ("timeout", "timed out", "time out"))
        or isinstance(exc_or_text, (TimeoutError, asyncio.TimeoutError))
    ):
        return "timeout"
    if is_tool_error:
        return "tool_error"
    return "other"


async def fetch_product_details(item_ids: list[str], city: str) -> dict:
    """Детали товаров батчами по get_product с progresом и TTL.

    Кандидаты дедуплицируются (сортировкой), режутся на батчи по BATCH_SIZE
    (batch_id — 1-based индекс, 1..N). Одна MCP-сессия на весь запуск.
    Пауза >= _min_interval() перед каждым get_product, кроме первого.
    TTL-свежесть проверяется перед запросом: свежие детали не запрашиваются.
    Прогресс батчей хранится в scrape_progress; при полностью завершённом
    прошлом прогоне сбор начинается заново (чтобы TTL-обновить старые и
    подхватить новые товары).
    """
    # candidates: дедупликация с детерминированным порядком (сортировка)
    candidates = sorted(set(item_ids))
    total_batches = (
        (len(candidates) + BATCH_SIZE - 1) // BATCH_SIZE if candidates else 0
    )

    params = StdioServerParameters(command=MCP_COMMAND, args=MCP_ARGS, env=server_env())
    interval = _min_interval()
    stats = {
        "total_batches": total_batches,
        "done_batches": 0,
        "processed": 0,
        "skipped_ttl": 0,
        "errors": 0,
        "aborted": False,
        "failed_batch": None,
        "requested": 0,
        "ok": 0,
        "error": 0,
    }

    if not candidates:
        logger.info("[details] нет кандидатов на сбор деталей")
        return stats

    completed = get_completed_batches()
    if not has_unfinished_batches():
        # полностью завершённый прошлый прогон (или прогресса нет) —
        # начинаем заново, чтобы TTL-обновить старые и подхватить новые товары
        reset_progress()
        completed = set()
    fetched = get_details_fetched_at()

    aborted = False
    failed_batch = None

    try:
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()

                first_call = True
                consecutive_errors = 0
                for batch_idx in range(total_batches):
                    batch_id = batch_idx + 1
                    batch_start = batch_idx * BATCH_SIZE
                    batch_end = min(batch_start + BATCH_SIZE, len(candidates))
                    batch_ids = candidates[batch_start:batch_end]

                    if batch_id in completed:
                        logger.info(
                            "[batch %s/%s] уже завершён — пропуск", batch_id, total_batches
                        )
                        stats["done_batches"] += 1
                        continue

                    batch_now = datetime.now(timezone.utc)
                    started = batch_now.isoformat(timespec="seconds")
                    save_batch_progress(batch_id, batch_ids, "in_progress", started, None)

                    collected: dict[str, dict] = {}
                    ok = 0
                    skipped = 0
                    errors = 0
                    consecutive_blocks = 0

                    for item_id in batch_ids:
                        if _is_fresh(fetched.get(item_id), batch_now, DETAILS_TTL_DAYS):
                            skipped += 1
                            continue

                        if not first_call:
                            await asyncio.sleep(interval)
                        first_call = False

                        RUN["total_details_requested"] += 1
                        stats["requested"] += 1

                        try:
                            res = await session.call_tool(
                                "get_product",
                                {"product": item_id, "city": city, "include_description": True},
                            )
                            if getattr(res, "is_error", False):
                                if res.content:
                                    text = getattr(res.content[0], "text", str(res.content[0]))
                                else:
                                    text = "is_error"
                                raise _ToolError(text)
                            payload = result_payload(res)
                            collected[item_id] = payload
                            ok += 1
                            consecutive_blocks = 0
                            consecutive_errors = 0
                            fetched[item_id] = batch_now.isoformat(timespec="seconds")
                            logger.info("[get_product] item_id=%s status=ok", item_id)
                            stats["ok"] += 1
                            RUN["total_details_ok"] += 1
                        except Exception as exc:
                            logger.info("[get_product] item_id=%s status=error", item_id)
                            error_text = str(exc)
                            logger.error("[error] get_product %s: %s", item_id, error_text)
                            is_tool = isinstance(exc, _ToolError)
                            etype = _classify_error(exc, is_tool_error=is_tool)
                            errors_by_type[etype] = errors_by_type.get(etype, 0) + 1
                            errors += 1
                            RUN["total_details_error"] += 1
                            stats["error"] += 1
                            consecutive_blocks = consecutive_blocks + 1 if _is_block_error(error_text) else 0
                            consecutive_errors += 1
                            if consecutive_errors >= 3:
                                logger.warning("[warn] possible anti-bot block, pausing 30s")
                                await asyncio.sleep(30)
                                consecutive_errors = 0
                            if consecutive_blocks >= 3:
                                logger.warning(
                                    "[warn] 3 ошибки блокировки подряд — "
                                    f"прерываю сбор на батче {batch_id}"
                                )
                                if collected:
                                    save_product_details(collected)
                                finished = datetime.now(timezone.utc).isoformat(timespec="seconds")
                                save_batch_progress(
                                    batch_id, batch_ids, "failed", started, finished
                                )
                                aborted = True
                                failed_batch = batch_id
                                break

                    remaining = max(len(candidates) - batch_end, 0)
                    logger.info(
                        "[batch %s/%s] обработано %s, пропущено по TTL %s, ошибок %s, осталось %s",
                        batch_id,
                        total_batches,
                        ok,
                        skipped,
                        errors,
                        remaining,
                    )

                    if aborted:
                        stats["processed"] += ok
                        stats["skipped_ttl"] += skipped
                        stats["errors"] += errors
                        break

                    if collected:
                        save_product_details(collected)
                    # держим fetched актуальным для точных проверок TTL в следующем батче
                    for item_id in collected:
                        fetched[item_id] = batch_now.isoformat(timespec="seconds")

                    finished = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    save_batch_progress(batch_id, batch_ids, "done", started, finished)
                    stats["done_batches"] += 1
                    stats["processed"] += ok
                    stats["skipped_ttl"] += skipped
                    stats["errors"] += errors

                    if aborted:
                        break
    except Exception as exc:
        # сессия оборвалась — не валим весь скрипт
        logger.warning("[warn] сессия MCP прервана: %s", exc)

    stats["aborted"] = aborted
    stats["failed_batch"] = failed_batch
    return stats


def filter_by_brand(products: list[dict], brands: set[str]) -> list[dict]:
    """Фильтрация уже полученных данных по полю brand (регистр не важен)."""
    if not brands:
        return products
    wanted = {b.strip().lower() for b in brands if b.strip()}
    return [p for p in products if (p.get("brand") or "").strip().lower() in wanted]


def save(products: list[dict], suffix: str = "") -> None:
    """Сохраняет список товаров в CSV и JSON в ./data/."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    fields = ["id", "name", "brand", "price_rub", "price_signed_in_rub", "link", "category_url"]

    json_path = DATA_DIR / f"products{suffix}.json"
    csv_path = DATA_DIR / f"products{suffix}.csv"

    json_path.write_text(
        json.dumps(products, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(products)

    logger.info("[saved] %s шт. -> %s и %s", len(products), json_path, csv_path)


async def main() -> None:
    # Сброс счётчиков прогона
    for key in RUN:
        RUN[key] = 0
    errors_by_type.clear()

    logger.info("[config] brand_object_ids=%s (empty = no filter)", BRAND_OBJECT_IDS)

    details_only = "--details-only" in sys.argv

    if details_only:
        logger.info("[details-only] сбор категорий пропущен")
        candidate_ids = get_product_ids_by_brands(BRANDS)
        RUN["total_after_filter"] = len(candidate_ids)
    else:
        products = await fetch_products()

        # Все товары сохраняем как есть
        save(products)

        # Также сохраняем историю цен в SQLite (./data/goldapple.db)
        save_to_db(products)

        # Обход деталей только для товаров, прошедших фильтр по брендам,
        # а не для всего списка из browse_category.
        selected = filter_by_brand(products, set(BRANDS)) if BRANDS else list(products)
        candidate_ids = sorted({p["id"] for p in selected if p.get("id")})
        RUN["total_after_filter"] = len(selected)

    logger.info("[details] товаров к обходу: %s (после фильтра по брендам)", len(candidate_ids))
    stats = await fetch_product_details(candidate_ids, CITY)

    total_details_requested = stats.get("requested", 0)
    total_details_ok = stats.get("ok", 0)
    total_details_error = stats.get("error", 0)

    if not details_only:
        # Финальный отчёт
        total = len(products)
        filtered = selected
        unique_brands = sorted({p.get("brand") for p in filtered if p.get("brand")})
        logger.info("[report] собрано товаров: %s", total)
        logger.info("[report] прошли фильтр брендов: %s из %s", len(filtered), total)
        logger.info("[report] уникальные бренды: %s", unique_brands)

        # Отфильтрованные по брендам, если фильтр задан
        if BRANDS:
            save(filtered, suffix="_filtered")

    done_batches = stats["done_batches"]
    total_batches = stats["total_batches"]
    processed = stats["processed"]
    skipped_ttl = stats["skipped_ttl"]
    errors = stats["errors"]
    aborted = stats["aborted"]
    failed_batch = stats["failed_batch"]

    summary = (
        f"[details] итог по батчам: завершено {done_batches}/{total_batches}, "
        f"обработано {processed}, пропущено по TTL {skipped_ttl}, ошибок {errors}"
    )
    if aborted:
        summary += f"; прервано на батче {failed_batch} — перезапустите скрипт позже"
    logger.info(summary)

    # Статус деталей в БД
    all_ids = get_all_product_ids()
    fetched = get_details_fetched_at()
    with_details = sum(1 for iid in all_ids if iid in fetched)
    without = len(all_ids) - with_details
    logger.info("[details] товаров с деталями в БД: %s, без деталей: %s", with_details, without)

    logger.info(
        "[summary] browse=%s filtered=%s details_ok=%s details_err=%s errors=%s",
        RUN["total_from_browse"],
        RUN["total_after_filter"],
        total_details_ok,
        total_details_error,
        errors_by_type,
    )


if __name__ == "__main__":
    asyncio.run(main())
