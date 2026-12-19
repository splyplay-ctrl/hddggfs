import asyncio
import hashlib
import logging
import os
import re
from typing import Optional
from urllib.parse import quote, urljoin

import aiohttp
import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from bs4 import BeautifulSoup
from dotenv import load_dotenv

# Локально подтянет .env, на Railway возьмёт переменные из Railway Variables
load_dotenv()


def get_railway_token() -> str:
    raw = os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or ""
    token = raw.strip()
    if not token:
        raise ValueError(
            "Не найден BOT_TOKEN в Railway Variables (или в локальном .env)"
        )
    return token


BOT_TOKEN = get_railway_token()
DB_PATH = os.getenv("DB_PATH", "gdz_cache.db").strip() or "gdz_cache.db"
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "15"))
MAX_IMAGES = int(os.getenv("MAX_IMAGES", "1"))
PLAYWRIGHT_CLEAN = os.getenv("PLAYWRIGHT_CLEAN", "0").strip().lower() in ("1", "true", "yes")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("gdz_bot")

BASE_URL = os.getenv("GDZ_BASE_URL", "https://gdz.ru").rstrip("/")
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
}

SCRAPE_SEMAPHORE = asyncio.Semaphore(3)

PRIORITY_AUTHORS = (
    "макарычев",
    "миндюк",
    "нешков",
    "суворова",
    "мерзляк",
    "полонский",
    "виленкин",
    "жохов",
    "дорофеев",
    "шарыгин",
    "алимов",
    "мордкович",
    "атанасян",
    "бутузов",
    "погорелов",
    "ладыженская",
    "тростенцова",
    "баранов",
    "разумовская",
    "перышкин",
    "габриелян",
    "рудзитис",
)


# ----------------------------- FSM ----------------------------- #
class GDZState(StatesGroup):
    choosing_class = State()
    choosing_subject = State()
    entering_book = State()
    entering_task = State()


# ----------------------------- DB / CACHE ----------------------------- #
async def init_db() -> None:
    db_dir = os.path.dirname(DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS gdz_cache (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                grade TEXT NOT NULL,
                subject TEXT NOT NULL,
                book_url TEXT NOT NULL,
                task_number TEXT NOT NULL,
                result_url TEXT,
                image_urls TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(grade, subject, book_url, task_number)
            )
            """
        )
        await db.commit()


async def get_cached_task(
    grade: str, subject: str, book_url: str, task_number: str
) -> Optional[tuple[str, list[str]]]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """
            SELECT result_url, image_urls
            FROM gdz_cache
            WHERE grade = ? AND subject = ? AND book_url = ? AND task_number = ?
            """,
            (grade, subject, book_url, task_number),
        )
        row = await cursor.fetchone()
        if not row:
            return None
        result_url, img_str = row
        images = [u for u in (img_str or "").split("\n") if u]
        return result_url, images


async def save_cached_task(
    grade: str,
    subject: str,
    book_url: str,
    task_number: str,
    result_url: str,
    images: list[str],
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO gdz_cache
                (grade, subject, book_url, task_number, result_url, image_urls)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (grade, subject, book_url, task_number, result_url, "\n".join(images)),
        )
        await db.commit()


# ----------------------------- PARSER ----------------------------- #
SUBJECTS = {
    "Математика": "matematika",
    "Алгебра": "algebra",
    "Геометрия": "geometria",
    "Русский язык": "russkii_yazik",
    "Английский язык": "english",
    "Физика": "fizika",
    "Химия": "himiya",
    "Информатика": "informatika",
}


async def fetch_html(session: aiohttp.ClientSession, url: str) -> Optional[str]:
    try:
        async with SCRAPE_SEMAPHORE:
            async with session.get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT) as resp:
                if resp.status != 200:
                    logger.warning("HTTP %s для %s", resp.status, url)
                    return None
                return await resp.text()
    except Exception as exc:
        logger.error("Ошибка запроса к %s: %s", url, exc)
        return None


def _book_sort_key(item: tuple[str, str]) -> tuple[int, str]:
    title_lower = item[0].lower()
    url_lower = item[1].lower()
    if "makarychev" in url_lower or "mindyuk" in url_lower:
        return (-1, title_lower)
    for idx, author in enumerate(PRIORITY_AUTHORS):
        if author in title_lower or author in url_lower:
            return (idx, title_lower)
    return (len(PRIORITY_AUTHORS), title_lower)


async def search_books(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    author_query: Optional[str] = None,
) -> list[tuple[str, str]]:
    url = f"{BASE_URL}/class-{grade}/{subject_slug}/"
    html = await fetch_html(session, url)
    if not html:
        return []

    soup = BeautifulSoup(html, "lxml")
    books: list[tuple[str, str]] = []
    seen = set()

    for link in soup.select("a[href]"):
        href = link.get("href", "")
        if f"/class-{grade}/{subject_slug}/" not in href:
            continue
        if href.rstrip("/") == f"/class-{grade}/{subject_slug}":
            continue
        title = " ".join(link.get_text(" ", strip=True).split())
        if len(title) < 5:
            continue
        if any(bad in href.lower() for bad in ("#", "filter", "page-", "feedback")):
            continue

        full_url = urljoin(BASE_URL, href)
        if full_url in seen:
            continue
        seen.add(full_url)
        books.append((title[:70], full_url))

    if author_query:
        q = author_query.strip().lower()
        filtered = [b for b in books if q in b[0].lower() or q in b[1].lower()]
        if filtered:
            books = filtered

    books.sort(key=_book_sort_key)
    return books[:20]


def _canonical_img_key(url: str) -> str:
    base = url.split("?", 1)[0].lower()
    base = re.sub(r"[-_](small|thumb|mini|preview|crop|\d+x\d+)(?=\.)", "", base)
    return base


async def parse_task_solution(
    session: aiohttp.ClientSession, book_url: str, task_number: str
) -> tuple[Optional[str], list[str]]:
    book_html = await fetch_html(session, book_url)
    if not book_html:
        return None, []

    soup = BeautifulSoup(book_html, "lxml")
    task_clean = task_number.strip().lower()
    task_url: Optional[str] = None

    for a in soup.select("a[href]"):
        text = a.get_text(strip=True).lower()
        href = a.get("href", "")
        if text == task_clean or re.search(
            rf"(^|[-_/]){re.escape(task_clean)}([-_/]|$)", href.lower()
        ):
            if (
                book_url.rstrip("/") in urljoin(BASE_URL, href)
                or "task" in href
                or "nomer" in href
                or "zadanie" in href
            ):
                task_url = urljoin(BASE_URL, href)
                break

    if not task_url:
        task_url = urljoin(book_url.rstrip("/") + "/", f"{quote(task_clean)}-task/")

    task_html = await fetch_html(session, task_url)
    if not task_html:
        return book_url, []

    task_soup = BeautifulSoup(task_html, "lxml")

    containers = task_soup.select(
        ".task-img-container, .solution-img, .exercise-img, .task-solution, "
        ".sp-body, .entry-content, article, main"
    )
    img_nodes = []
    for c in containers:
        img_nodes.extend(c.select("img"))
    if not img_nodes:
        img_nodes = task_soup.select("img")

    candidates: list[tuple[int, str]] = []
    seen_keys = set()

    for img in img_nodes:
        raw_src = (
            img.get("data-src")
            or img.get("data-lazy-src")
            or img.get("data-original")
            or img.get("src")
            or ""
        ).strip()
        if not raw_src:
            continue
        full_src = urljoin(BASE_URL, raw_src)
        lower_src = full_src.lower()

        if any(
            bad in lower_src
            for bad in (
                "logo", "icon", "avatar", "banner", "counter", "favicon", ".svg",
                "cover", "book-cover", "books/", "emoji", "smile", "reaction",
                "fire", "like", "dislike", "thumb", "rating", "vote", "ads",
                "promo", "share", "sprite", "placeholder", "blank", "gdz-ru",
            )
        ):
            continue

        if not any(ext in lower_src for ext in (".png", ".jpg", ".jpeg", ".webp")):
            continue

        def _to_int(val: Optional[str]) -> int:
            if not val:
                return 0
            digits = re.findall(r"\d+", val)
            return int(digits[0]) if digits else 0

        w = _to_int(img.get("width") or img.get("data-width"))
        h = _to_int(img.get("height") or img.get("data-height"))
        if (w and w < 220) or (h and h < 120):
            continue

        cls_and_alt = " ".join(
            [
                " ".join(img.get("class") or []),
                img.get("alt") or "",
                " ".join((img.parent.get("class") or []) if img.parent else []),
            ]
        ).lower()
        if any(
            bad in cls_and_alt
            for bad in ("cover", "emoji", "reaction", "rating", "logo", "header", "footer")
        ):
            continue

        score = 0
        if any(good in lower_src for good in ("task", "nomer", "zadanie", "resheb", "otvet", "upload", "img")):
            score += 3
        if w >= 400 or h >= 250:
            score += 2

        key = _canonical_img_key(full_src)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        candidates.append((score, full_src))

    candidates.sort(key=lambda x: x[0], reverse=True)
    images = [u for _, u in candidates[: max(1, MAX_IMAGES)]]

    return task_url, images


async def capture_solution_playwright(task_url: str) -> Optional[BufferedInputFile]:
    """Опциональный рендер блока решения через Playwright без посторонних элементов."""
    if not PLAYWRIGHT_CLEAN:
        return None
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        return None

    try:
        async with SCRAPE_SEMAPHORE:
            async with async_playwright() as p:
                browser = await p.chromium.launch(headless=True)
                page = await browser.new_page(viewport={"width": 1280, "height": 900})
                await page.goto(task_url, wait_until="domcontentloaded", timeout=REQUEST_TIMEOUT * 1000)
                await page.add_style_tag(
                    content="""
                    header, footer, nav, aside, .ads, .banner, .reactions, .rating,
                    [class*="watermark"], [class*="water-mark"], [id*="watermark"] {
                        display: none !important;
                    }
                    """
                )
                locator = page.locator(
                    ".task-img-container, .solution-img, .exercise-img, .task-solution, article, main"
                ).first
                if await locator.count() > 0:
                    shot = await locator.screenshot(type="png")
                else:
                    shot = await page.screenshot(type="png", full_page=False)
                await browser.close()
        digest = hashlib.md5(shot).hexdigest()[:8]
        return BufferedInputFile(shot, filename=f"{digest}_solution.png")
    except Exception as exc:
        logger.warning("Playwright скрин не удался для %s: %s", task_url, exc)
        return None


async def download_image_raw(
    session: aiohttp.ClientSession, img_url: str, referer: str
) -> Optional[BufferedInputFile]:
    try:
        headers = {**HEADERS, "Referer": referer}
        async with SCRAPE_SEMAPHORE:
            async with session.get(img_url, headers=headers, timeout=REQUEST_TIMEOUT) as resp:
                if resp.status != 200:
                    return None
                raw = await resp.read()
        if len(raw) < 1500:
            return None
        ext = ".png" if ".png" in img_url.lower() else ".jpg"
        digest = hashlib.md5(raw).hexdigest()[:8]
        return BufferedInputFile(raw, filename=f"{digest}_solution{ext}")
    except Exception as exc:
        logger.warning("Ошибка загрузки картинки %s: %s", img_url, exc)
        return None


# ----------------------------- KEYBOARDS ----------------------------- #
def grades_kb() -> InlineKeyboardMarkup:
    buttons = []
    row = []
    for g in range(1, 12):
        row.append(InlineKeyboardButton(text=f"{g} класс", callback_data=f"grade:{g}"))
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def subjects_kb() -> InlineKeyboardMarkup:
    buttons = []
    row = []
    for name, slug in SUBJECTS.items():
        row.append(InlineKeyboardButton(text=name, callback_data=f"subj:{slug}"))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton(text="⬅️ Назад к классам", callback_data="back:grades")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def books_kb(books: list[tuple[str, str]], page: int = 0, page_size: int = 8) -> InlineKeyboardMarkup:
    total = len(books)
    start = page * page_size
    end = start + page_size
    slice_books = books[start:end]

    buttons = [
        [InlineKeyboardButton(text=title, callback_data=f"book:{start + idx}")]
        for idx, (title, _) in enumerate(slice_books)
    ]

    nav_row = []
    if page > 0:
        nav_row.append(InlineKeyboardButton(text="⬅️", callback_data=f"books_page:{page - 1}"))
    if end < total:
        nav_row.append(InlineKeyboardButton(text="➡️", callback_data=f"books_page:{page + 1}"))
    if nav_row:
        buttons.append(nav_row)

    buttons.append([InlineKeyboardButton(text="⬅️ Назад к предметам", callback_data="back:subjects")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


# ----------------------------- HANDLERS ----------------------------- #
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext) -> None:
    await state.clear()
    await state.set_state(GDZState.choosing_class)
    await message.answer(
        "Привет! Я бот-помощник с ГДЗ.\nВыбери класс:",
        reply_markup=grades_kb(),
    )


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer("Действие отменено. Чтобы начать заново — /start")


@router.callback_query(F.data == "back:grades")
async def back_to_grades(call: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(GDZState.choosing_class)
    await call.message.edit_text("Выбери класс:", reply_markup=grades_kb())
    await call.answer()


@router.callback_query(F.data.startswith("grade:"))
async def select_grade(call: CallbackQuery, state: FSMContext) -> None:
    grade = call.data.split(":", 1)[1]
    await state.update_data(grade=grade)
    await state.set_state(GDZState.choosing_subject)
    await call.message.edit_text(
        f"Класс: <b>{grade}</b>\nТеперь выбери предмет:",
        reply_markup=subjects_kb(),
    )
    await call.answer()


@router.callback_query(F.data == "back:subjects")
async def back_to_subjects(call: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    grade = data.get("grade", "?")
    await state.set_state(GDZState.choosing_subject)
    await call.message.edit_text(
        f"Класс: <b>{grade}</b>\nВыбери предмет:",
        reply_markup=subjects_kb(),
    )
    await call.answer()


@router.callback_query(F.data.startswith("subj:"))
async def select_subject(
    call: CallbackQuery, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    subject_slug = call.data.split(":", 1)[1]
    data = await state.get_data()
    grade = data.get("grade")
    if not grade:
        await call.message.edit_text("Сессия устарела. Нажми /start")
        await call.answer()
        return

    await call.message.edit_text("Ищу учебники на сайте...")
    books = await search_books(http_session, grade, subject_slug)
    await state.update_data(subject=subject_slug, books=books, books_page=0)

    if not books:
        await state.set_state(GDZState.entering_book)
        await call.message.edit_text(
            "Не удалось автоматически получить список учебников.\n\n"
            "Напиши фамилию автора (например: <code>Макарычев</code>) "
            f"или отправь прямую ссылку с <b>{BASE_URL}</b>."
        )
        await call.answer()
        return

    await state.set_state(GDZState.entering_book)
    await call.message.edit_text(
        f"Найдено учебников для <b>{grade} класса</b> (сначала Макарычев/Миндюк и топ-авторы).\n"
        "Выбери кнопкой, напиши фамилию автора или пришли ссылку:",
        reply_markup=books_kb(books, page=0),
    )
    await call.answer()


@router.callback_query(F.data.startswith("books_page:"))
async def paginate_books(call: CallbackQuery, state: FSMContext) -> None:
    page = int(call.data.split(":", 1)[1])
    data = await state.get_data()
    books = data.get("books", [])
    grade = data.get("grade", "?")
    if not books:
        await call.answer("Список пуст", show_alert=True)
        return
    await state.update_data(books_page=page)
    await call.message.edit_text(
        f"Учебники для <b>{grade} класса</b> (стр. {page + 1}):",
        reply_markup=books_kb(books, page=page),
    )
    await call.answer()


@router.callback_query(F.data.startswith("book:"))
async def select_book_button(call: CallbackQuery, state: FSMContext) -> None:
    idx = int(call.data.split(":", 1)[1])
    data = await state.get_data()
    books = data.get("books", [])
    if idx < 0 or idx >= len(books):
        await call.answer("Учебник не найден", show_alert=True)
        return

    title, book_url = books[idx]
    await state.update_data(book_url=book_url, book_title=title)
    await state.set_state(GDZState.entering_task)
    await call.message.edit_text(
        f"Выбран учебник: <b>{title}</b>\n\nТеперь напиши номер задания (например: <code>42</code> или <code>15</code>):"
    )
    await call.answer()


@router.message(GDZState.entering_book)
async def select_book_url_or_author(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    text = (message.text or "").strip()
    if text.startswith(("http://", "https://")):
        await state.update_data(book_url=text, book_title=text)
        await state.set_state(GDZState.entering_task)
        await message.answer("Ссылка принята. Теперь напиши номер задания:")
        return

    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject = str(data.get("subject", ""))
    if not grade or not subject:
        await message.answer("Сессия устарела. Нажми /start")
        return

    books = await search_books(http_session, grade, subject, author_query=text)
    if not books:
        await message.answer(
            "По этому автору ничего не нашлось. Попробуй другую фамилию или пришли прямую ссылку на учебник."
        )
        return

    await state.update_data(books=books, books_page=0)
    await message.answer(
        f"Результаты по запросу <b>{text}</b>:",
        reply_markup=books_kb(books, page=0),
    )


@router.message(GDZState.entering_task)
async def process_task_number(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    task_number = (message.text or "").strip()
    if not task_number or len(task_number) > 30:
        await message.answer("Введи корректный номер задания.")
        return

    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject = str(data.get("subject", ""))
    book_url = str(data.get("book_url", ""))

    status_msg = await message.answer("Ищу решение...")

    cached = await get_cached_task(grade, subject, book_url, task_number)
    if cached:
        result_url, images = cached
        source_label = "из кэша"
    else:
        result_url, images = await parse_task_solution(http_session, book_url, task_number)
        if result_url:
            await save_cached_task(grade, subject, book_url, task_number, result_url, images)
        source_label = "с сайта"

    if not result_url:
        await status_msg.edit_text(
            "Не удалось получить решение. Проверь ссылку или попробуй другой номер.\n"
            "Чтобы начать заново: /start"
        )
        return

    caption = (
        f"<b>Задание №{task_number}</b> ({source_label})\n"
        f"Ссылка: {result_url}"
    )

    photo_file = await capture_solution_playwright(result_url)
    if photo_file:
        await status_msg.delete()
        await message.answer_photo(photo=photo_file, caption=caption)
        await message.answer("Можешь написать следующий номер задания или нажать /start для смены учебника.")
        return

    sent_any = False
    seen_hashes = set()
    for img_url in images[: max(1, MAX_IMAGES)]:
        raw_photo = await download_image_raw(http_session, img_url, referer=result_url)
        if not raw_photo:
            continue
        file_hash = hashlib.md5(raw_photo.data).hexdigest()
        if file_hash in seen_hashes:
            continue
        seen_hashes.add(file_hash)
        try:
            if not sent_any:
                await status_msg.delete()
            await message.answer_photo(
                photo=raw_photo,
                caption=caption if not sent_any else None,
            )
            sent_any = True
        except Exception as exc:
            logger.warning("Не удалось отправить фото %s: %s", img_url, exc)

    if not sent_any:
        await status_msg.edit_text(
            f"{caption}\n\nПрямые изображения не найдены — открой ссылку выше."
        )

    await message.answer("Можешь написать следующий номер задания или нажать /start для смены учебника.")


# ----------------------------- ENTRYPOINT ----------------------------- #
async def main() -> None:
    await init_db()
    bot = Bot(
        token=BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    dp.include_router(router)

    async with aiohttp.ClientSession() as http_session:
        logger.info("GDZ бот запущен")
        await dp.start_polling(bot, http_session=http_session)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Бот остановлен")
