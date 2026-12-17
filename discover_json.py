"""Разведка JSON-ответов goldapple.ru через Playwright.

Установка зависимостей:
    pip install playwright
    playwright install chromium

Запуск:
    python discover_json.py

Скрипт открывает страницу категории, слушает все сетевые ответы,
логирует те, что похожи на JSON/API, и сохраняет их тела в ./debug/.
Парсинга и фильтрации здесь пока нет — только сбор "сырых" ответов.
"""

from __future__ import annotations

import asyncio
import re
from pathlib import Path
from urllib.parse import urlparse

from playwright.async_api import async_playwright

# Страница категории, которую исследуем (можно менять под нужный раздел)
CATEGORY_URL = "https://goldapple.ru/uhod/uhod-za-telom/dlja-ruk"

# Папка для сохранения тел ответов
DEBUG_DIR = Path("./debug")

# Реалистичный User-Agent (свежий Chrome на Windows)
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# Реалистичный viewport
VIEWPORT = {"width": 1366, "height": 768}

# Сколько секунд ждать, пока страница прогрузится (XHR, ленивая подгрузка)
WAIT_SECONDS = 12


def safe_filename(index: int, url: str, max_len: int = 150) -> str:
    """Собирает безопасное имя файла: индекс + очищенный URL."""
    parsed = urlparse(url)
    # Оставляем хост и путь, query добавляем через "_", схему отбрасываем
    raw = f"{parsed.netloc}{parsed.path}"
    if parsed.query:
        raw += f"_{parsed.query}"
    # Всё, что не буква/цифра/точка/дефис, заменяем на подчёркивание
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("_")
    cleaned = cleaned[:max_len] or "response"
    return f"{index:03d}_{cleaned}.json"


async def save_response(index: int, response) -> None:
    """Сохраняет тело ответа, если это JSON или URL похож на API."""
    try:
        url = response.url
        content_type = response.headers.get("content-type", "").lower()

        is_json = "application/json" in content_type
        is_api = "/api/" in url
        if not (is_json or is_api):
            return

        print(f"[JSON] #{index:03d} {url} ({content_type or 'no content-type'})")

        # body() отдаёт уже распакованное тело (gzip/deflate обрабатываются Playwright)
        body = await response.body()
        target = DEBUG_DIR / safe_filename(index, url)
        target.write_bytes(body)
        print(f"       -> сохранено {target} ({len(body)} байт)")
    except Exception as exc:  # ответ мог быть отменён, редиректом или без тела
        print(f"[WARN] не удалось прочитать ответ #{index:03d}: {exc}")


async def main() -> None:
    DEBUG_DIR.mkdir(parents=True, exist_ok=True)

    # Фоновые задачи сохранения: дождёмся их перед закрытием браузера,
    # чтобы body() не оборвался на закрытом контексте.
    pending: set[asyncio.Task] = set()

    counter = 0

    def on_response(response) -> None:
        """Синхронный слушатель: планирует асинхронную обработку ответа."""
        nonlocal counter
        counter += 1
        task = asyncio.create_task(save_response(counter, response))
        pending.add(task)
        task.add_done_callback(pending.discard)

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=True,
            # Убираем самый очевидный признак автоматизации
            args=["--disable-blink-features=AutomationControlled"],
        )
        context = await browser.new_context(
            user_agent=USER_AGENT,
            viewport=VIEWPORT,
            locale="ru-RU",
            timezone_id="Europe/Moscow",
        )
        page = await context.new_page()

        # Подписываемся ДО навигации, чтобы поймать все запросы страницы
        page.on("response", on_response)

        print(f"[NAV] открываю {CATEGORY_URL}")
        try:
            await page.goto(CATEGORY_URL, wait_until="domcontentloaded", timeout=60_000)
        except Exception as exc:
            print(f"[WARN] ошибка навигации: {exc}")

        # Даём странице время на XHR и ленивую подгрузку
        await asyncio.sleep(WAIT_SECONDS)
        print(f"[WAIT] прошло {WAIT_SECONDS} c, дожидаюсь сохранений и закрываю браузер")

        # Дожидаемся сохранения уже пойманных ответов, пока страница ещё жива
        while pending:
            await asyncio.gather(*list(pending), return_exceptions=True)

        await browser.close()

    print(f"[DONE] готово, файлы в {DEBUG_DIR.resolve()}")


if __name__ == "__main__":
    asyncio.run(main())
