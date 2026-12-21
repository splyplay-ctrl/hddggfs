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
BAKULIN_URL = os.getenv("BAKULIN_BASE_URL", "https://gdzbakulin.ru").rstrip("/")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
}

SCRAPE_SEMAPHORE = asyncio.Semaphore(3)

# Предметы для ГДЗ (gdz.ru)
SUBJECTS = {
    "Математика": "matematika",
    "Алгебра": "algebra",
    "Геометрия": "geometria",
    "Русский язык": "russkii_yazik",
    "Английский язык": "english",
    "Физика": "fizika",
    "Химия": "himiya",
    "Информатика": "informatika",
    "История": "istoriya",
    "География": "geografiya",
    "Биология": "biologiya",
}

# Предметы, у которых есть краткий пересказ параграфа (gdzbakulin.ru)
SUMMARY_SUBJECT_SLUGS = {
    "istoriya": ("istoriya", "история", "history"),
    "geografiya": ("geografiya", "география", "geography"),
    "biologiya": ("biologiya", "биология", "biology"),
    "fizika": ("fizika", "физика", "physics"),
}

# Приоритет по предметам
PRIORITY_BY_SUBJECT = {
    "algebra": ("макарычев", "миндюк", "нешков", "суворова", "мерзляк", "алимов", "мордкович"),
    "english": ("spotlight", "ваулина", "дули", "биболетова", "афанасьева", "rainbow", "starlight"),
    "istoriya": ("мединский", "торкунов", "арсентьев", "виноградов", "агибалова", "донской"),
    "geografiya": ("алексеев", "николина", "климанова", "дронов", "домогацких"),
    "biologiya": ("пасечник", "пономарева", "сонин", "колесов", "драгомилов"),
    "fizika": ("перышкин", "мякишев", "касьянов", "грачев"),
}

DEFAULT_PRIORITY_AUTHORS = (
    "макарычев",
    "миндюк",
    "spotlight",
    "мерзляк",
    "виленкин",
    "атанасян",
    "ладыженская",
    "перышкин",
    "мединский",
    "алексеев",
    "пасечник",
)


# ----------------------------- FSM ----------------------------- #
class GDZState(StatesGroup):
    choosing_class = State()
    choosing_subject = State()
    choosing_mode = State()   # Упражнения/ответы (gdz.ru) vs Краткий пересказ (gdzbakulin.ru)
    entering_book = State()
    entering_page = State()   # для английского (Spotlight): страница / упражнение
    entering_task = State()   # для остальных предметов: номер задания или §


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
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS summary_cache (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                grade TEXT NOT NULL,
                subject TEXT NOT NULL,
                paragraph TEXT NOT NULL,
                result_url TEXT,
                summary_text TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(grade, subject, paragraph)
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


async def get_cached_summary(
    grade: str, subject: str, paragraph: str
) -> Optional[tuple[str, str]]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """
            SELECT result_url, summary_text
            FROM summary_cache
            WHERE grade = ? AND subject = ? AND paragraph = ?
            """,
            (grade, subject, paragraph),
        )
        row = await cursor.fetchone()
        if not row:
            return None
        return row[0], row[1]


async def save_cached_summary(
    grade: str, subject: str, paragraph: str, result_url: str, summary_text: str
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO summary_cache
                (grade, subject, paragraph, result_url, summary_text)
            VALUES (?, ?, ?, ?, ?)
            """,
            (grade, subject, paragraph, result_url, summary_text),
        )
        await db.commit()


# ----------------------------- HTTP & PARSER ----------------------------- #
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


def _book_sort_key(item: tuple[str, str], subject_slug: str) -> tuple[int, str]:
    title_lower = item[0].lower()
    url_lower = item[1].lower()
    haystack = f"{title_lower} {url_lower}"

    if subject_slug == "algebra":
        if "макарычев" in haystack or "makarychev" in haystack:
            return (-2, title_lower)
        if "миндюк" in haystack or "mindyuk" in haystack:
            return (-1, title_lower)
    elif subject_slug == "english":
        if "spotlight" in haystack or "спотлайт" in haystack:
            return (-2, title_lower)

    authors = PRIORITY_BY_SUBJECT.get(subject_slug, DEFAULT_PRIORITY_AUTHORS)
    for idx, author in enumerate(authors):
        if author in haystack:
            return (idx, title_lower)
    return (len(authors), title_lower)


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

    books.sort(key=lambda it: _book_sort_key(it, subject_slug))
    return books[:20]


def _canonical_img_key(url: str) -> str:
    base = url.split("?", 1)[0].lower()
    base = re.sub(r"[-_](small|thumb|mini|preview|crop|\d+x\d+)(?=\.)", "", base)
    return base


def _extract_images_from_soup(soup: BeautifulSoup) -> list[str]:
    containers = soup.select(
        ".task-img-container, .solution-img, .exercise-img, .task-solution, "
        ".sp-body, .entry-content, article, main"
    )
    img_nodes = []
    for c in containers:
        img_nodes.extend(c.select("img"))
    if not img_nodes:
        img_nodes = soup.select("img")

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
        if any(good in lower_src for good in ("task", "nomer", "zadanie", "resheb", "otvet", "upload", "img", "page")):
            score += 3
        if w >= 400 or h >= 250:
            score += 2

        key = _canonical_img_key(full_src)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        candidates.append((score, full_src))

    candidates.sort(key=lambda x: x[0], reverse=True)
    return [u for _, u in candidates[: max(1, MAX_IMAGES)]]


async def parse_task_solution(
    session: aiohttp.ClientSession,
    book_url: str,
    task_number: str,
    page_number: Optional[str] = None,
) -> tuple[Optional[str], list[str]]:
    book_html = await fetch_html(session, book_url)
    if not book_html:
        return None, []

    soup = BeautifulSoup(book_html, "lxml")
    task_clean = task_number.strip().lower()
    page_clean = (page_number or "").strip().lower()
    task_url: Optional[str] = None

    # Для английского (Spotlight): ищем ТОЛЬКО по странице
    if page_clean:
        page_candidates: list[tuple[int, str]] = []
        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            href = raw_href.lower()
            full_href = urljoin(BASE_URL, raw_href)
            if book_url.rstrip("/") not in full_href and "page" not in href and "str" not in href:
                continue
            text = " ".join(a.get_text(" ", strip=True).lower().split())

            score = 0
            if re.search(rf"(?:page|str|p|s)[-_]?{re.escape(page_clean)}(?:/|$|-|_)", href):
                score += 10
            if re.fullmatch(rf"(?:стр\.?|page|p)?\s*{re.escape(page_clean)}", text):
                score += 8
            if f"стр. {page_clean}" in text or f"страница {page_clean}" in text or f"page {page_clean}" in text:
                score += 6

            if score > 0:
                if task_clean and re.search(
                    rf"(?:ex|task|nomer|u|n)[-_]?{re.escape(task_clean)}(?:/|$|-|_)",
                    href,
                ):
                    score += 4
                page_candidates.append((score, full_href))

        if page_candidates:
            page_candidates.sort(key=lambda x: x[0], reverse=True)
            task_url = page_candidates[0][1]
        else:
            task_url = urljoin(book_url.rstrip("/") + "/", f"page-{quote(page_clean)}/")

    # Обычный поиск по номеру задания / параграфа (только когда страница не задана)
    if not task_url:
        for a in soup.select("a[href]"):
            text = a.get_text(strip=True).lower()
            href = a.get("href", "")
            if text == task_clean or re.search(
                rf"(^|[-_/])(par|p|task|nomer|zadanie)?[-_]?{re.escape(task_clean)}([-_/]|$)",
                href.lower(),
            ):
                if (
                    book_url.rstrip("/") in urljoin(BASE_URL, href)
                    or "task" in href
                    or "nomer" in href
                    or "zadanie" in href
                    or "par" in href
                ):
                    task_url = urljoin(BASE_URL, href)
                    break

    if not task_url:
        task_url = urljoin(book_url.rstrip("/") + "/", f"{quote(task_clean)}-task/")

    logger.info("Выбран URL решения: %s (page=%s, task=%s)", task_url, page_clean, task_clean)

    task_html = await fetch_html(session, task_url)
    if not task_html:
        return book_url, []

    task_soup = BeautifulSoup(task_html, "lxml")
    images = _extract_images_from_soup(task_soup)
    return task_url, images


# -------------------- ПАРСЕР КРАТКИХ ПЕРЕСКАЗОВ (gdzbakulin.ru) -------------------- #
def _extract_summary_text(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for tag in soup.select("script, style, nav, header, footer, aside, form, .ads, .banner, .menu, .comments"):
        tag.decompose()

    container = soup.select_one(
        ".entry-content, .post-content, article, .content, main, #content"
    ) or soup.body
    if not container:
        return ""

    blocks: list[str] = []
    for el in container.find_all(["h1", "h2", "h3", "p", "li"]):
        txt = " ".join(el.get_text(" ", strip=True).split())
        if len(txt) < 15:
            continue
        if any(
            skip in txt.lower()
            for skip in (
                "читать далее",
                "поделиться",
                "комментари",
                "подписаться",
                "все права защищены",
                "содержание",
            )
        ):
            continue
        if el.name in ("h1", "h2", "h3"):
            blocks.append(f"\n<b>{txt}</b>")
        elif el.name == "li":
            blocks.append(f"• {txt}")
        else:
            blocks.append(txt)

    result = "\n".join(blocks).strip()
    return result


async def parse_bakulin_summary(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    paragraph: str,
) -> tuple[Optional[str], str]:
    """
    Ищет краткий пересказ параграфа на gdzbakulin.ru.
    Использует поиск по сайту (/?s=...) и запасной обход главной/категории.
    """
    keywords = SUMMARY_SUBJECT_SLUGS.get(subject_slug, (subject_slug,))
    subject_ru = keywords[1] if len(keywords) > 1 else subject_slug
    par_clean = re.findall(r"\d+", paragraph)
    par_num = par_clean[0] if par_clean else paragraph.strip()

    search_queries = [
        f"{subject_ru} {grade} класс параграф {par_num} краткий пересказ",
        f"{subject_ru} {grade} класс {par_num}",
        f"параграф {par_num} {subject_ru}",
    ]

    candidate_urls: list[tuple[int, str]] = []
    seen = set()

    for query in search_queries:
        search_url = f"{BAKULIN_URL}/?s={quote(query)}"
        html = await fetch_html(session, search_url)
        if not html:
            continue
        soup = BeautifulSoup(html, "lxml")

        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            full_href = urljoin(BAKULIN_URL, raw_href)
            if BAKULIN_URL not in full_href:
                continue
            if any(bad in full_href.lower() for bad in ("?s=", "#", "/tag/", "/author/", "/page/")):
                continue
            if full_href.rstrip("/") == BAKULIN_URL:
                continue
            if full_href in seen:
                continue
            seen.add(full_href)

            title = " ".join(a.get_text(" ", strip=True).lower().split())
            haystack = f"{title} {full_href.lower()}"

            score = 0
            if any(kw in haystack for kw in keywords):
                score += 4
            if re.search(rf"(?:^|\D){re.escape(grade)}(?:\D|$)", haystack):
                score += 3
            if re.search(rf"(?:параграф|§|par|p)?\s*[-_]?\s*{re.escape(par_num)}(?:\D|$)", haystack):
                score += 5
            if "пересказ" in haystack or "кратк" in haystack or "конспект" in haystack:
                score += 2

            if score >= 4:
                candidate_urls.append((score, full_href))

        if candidate_urls:
            break

    if not candidate_urls:
        return f"{BAKULIN_URL}/?s={quote(search_queries[0])}", ""

    candidate_urls.sort(key=lambda x: x[0], reverse=True)
    best_url = candidate_urls[0][1]
    logger.info("Выбран URL пересказа (gdzbakulin): %s", best_url)

    page_html = await fetch_html(session, best_url)
    if not page_html:
        return best_url, ""

    summary_text = _extract_summary_text(page_html)
    return best_url, summary_text


async def capture_solution_playwright(task_url: str) -> Optional[BufferedInputFile]:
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


def mode_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📘 Упражнения и ответы (ГДЗ)", callback_data="mode:gdz")],
            [InlineKeyboardButton(text="📝 Краткий пересказ § (gdzbakulin)", callback_data="mode:summary")],
            [InlineKeyboardButton(text="⬅️ Назад к предметам", callback_data="back:subjects")],
        ]
    )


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


def _split_telegram_text(text: str, limit: int = 3800) -> list[str]:
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    current = ""
    for line in text.split("\n"):
        if len(current) + len(line) + 1 > limit:
            if current:
                chunks.append(current)
            current = line[:limit]
        else:
            current = f"{current}\n{line}" if current else line
    if current:
        chunks.append(current)
    return chunks


# ----------------------------- HANDLERS ----------------------------- #
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext) -> None:
    await state.clear()
    await state.set_state(GDZState.choosing_class)
    await message.answer(
        "Привет! Я бот-помощник с ГДЗ и краткими пересказами.\nВыбери класс:",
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


async def _load_books_for_subject(
    call: CallbackQuery, state: FSMContext, http_session: aiohttp.ClientSession, grade: str, subject_slug: str
) -> None:
    await call.message.edit_text("Ищу учебники на сайте...")
    books = await search_books(http_session, grade, subject_slug)
    await state.update_data(subject=subject_slug, mode="gdz", books=books, books_page=0)

    if not books:
        await state.set_state(GDZState.entering_book)
        hint = "Spotlight" if subject_slug == "english" else "Макарычев"
        await call.message.edit_text(
            "Не удалось автоматически получить список учебников.\n\n"
            f"Напиши автора (например: <code>{hint}</code>) "
            f"или отправь прямую ссылку с <b>{BASE_URL}</b>."
        )
        return

    await state.set_state(GDZState.entering_book)
    if subject_slug == "algebra":
        priority_note = "сначала Макарычев и Миндюк"
    elif subject_slug == "english":
        priority_note = "сначала Spotlight"
    else:
        priority_note = "топ-авторы"

    await call.message.edit_text(
        f"Учебники для <b>{grade} класса</b> ({priority_note}).\n"
        "Выбери кнопкой, напиши автора или пришли ссылку:",
        reply_markup=books_kb(books, page=0),
    )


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

    await state.update_data(subject=subject_slug)

    # Для истории, географии, биологии и физики предлагаем выбор: ГДЗ или краткий пересказ
    if subject_slug in SUMMARY_SUBJECT_SLUGS:
        await state.set_state(GDZState.choosing_mode)
        await call.message.edit_text(
            f"Класс: <b>{grade}</b>\nЧто тебе нужно по этому предмету?",
            reply_markup=mode_kb(),
        )
        await call.answer()
        return

    await _load_books_for_subject(call, state, http_session, str(grade), subject_slug)
    await call.answer()


@router.callback_query(F.data.startswith("mode:"))
async def select_mode(
    call: CallbackQuery, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    mode = call.data.split(":", 1)[1]
    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject_slug = str(data.get("subject", ""))
    if not grade or not subject_slug:
        await call.message.edit_text("Сессия устарела. Нажми /start")
        await call.answer()
        return

    if mode == "summary":
        await state.update_data(mode="summary")
        await state.set_state(GDZState.entering_task)
        await call.message.edit_text(
            f"Режим: <b>Краткий пересказ параграфа</b> (gdzbakulin.ru)\n\n"
            "Напиши номер параграфа (например: <code>5</code> или <code>12</code>):"
        )
        await call.answer()
        return

    await _load_books_for_subject(call, state, http_session, grade, subject_slug)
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
    subject_slug = str(data.get("subject", ""))
    if idx < 0 or idx >= len(books):
        await call.answer("Учебник не найден", show_alert=True)
        return

    title, book_url = books[idx]
    await state.update_data(book_url=book_url, book_title=title, english_page=None, mode="gdz")

    if subject_slug == "english":
        await state.set_state(GDZState.entering_page)
        await call.message.edit_text(
            f"Выбран учебник: <b>{title}</b>\n\n"
            "В Spotlight нумерация сбрасывается на каждой странице (1–10).\n"
            "Напиши <b>страницу и номер</b> (например: <code>42 3</code>) или просто <b>страницу</b>:"
        )
    else:
        await state.set_state(GDZState.entering_task)
        await call.message.edit_text(
            f"Выбран учебник: <b>{title}</b>\n\n"
            "Теперь напиши номер задания или параграфа (например: <code>42</code> или <code>15</code>):"
        )
    await call.answer()


@router.message(GDZState.entering_book)
async def select_book_url_or_author(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    text = (message.text or "").strip()
    data = await state.get_data()
    subject_slug = str(data.get("subject", ""))

    if text.startswith(("http://", "https://")):
        await state.update_data(book_url=text, book_title=text, english_page=None, mode="gdz")
        if subject_slug == "english":
            await state.set_state(GDZState.entering_page)
            await message.answer(
                "Ссылка принята. Напиши <b>страницу и номер</b> (например: <code>42 3</code>) или просто <b>страницу</b>:"
            )
        else:
            await state.set_state(GDZState.entering_task)
            await message.answer("Ссылка принята. Теперь напиши номер задания или параграфа:")
        return

    grade = str(data.get("grade", ""))
    if not grade or not subject_slug:
        await message.answer("Сессия устарела. Нажми /start")
        return

    books = await search_books(http_session, grade, subject_slug, author_query=text)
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


async def _send_summary(
    message: Message,
    state: FSMContext,
    http_session: aiohttp.ClientSession,
    paragraph: str,
) -> None:
    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject = str(data.get("subject", ""))

    status_msg = await message.answer("Ищу краткий пересказ на gdzbakulin.ru...")

    cached = await get_cached_summary(grade, subject, paragraph)
    if cached:
        result_url, summary_text = cached
        source_label = "из кэша"
    else:
        result_url, summary_text = await parse_bakulin_summary(
            http_session, grade, subject, paragraph
        )
        if result_url and summary_text:
            await save_cached_summary(grade, subject, paragraph, result_url, summary_text)
        source_label = "с gdzbakulin.ru"

    header = f"<b>§{paragraph} — краткий пересказ</b> ({source_label})\nСсылка: {result_url}"

    if not summary_text:
        await status_msg.edit_text(
            f"{header}\n\nНе удалось автоматически вытащить текст — открой ссылку выше."
        )
        await message.answer("Можешь написать другой номер параграфа или /start для смены предмета.")
        return

    await status_msg.delete()
    full_text = f"{header}\n\n{summary_text}"
    for chunk in _split_telegram_text(full_text):
        await message.answer(chunk, disable_web_page_preview=True)

    await message.answer("Можешь написать следующий номер параграфа или /start для смены предмета.")


async def _send_solution(
    message: Message,
    state: FSMContext,
    http_session: aiohttp.ClientSession,
    task_number: str,
    page_number: Optional[str] = None,
) -> None:
    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject = str(data.get("subject", ""))
    book_url = str(data.get("book_url", ""))

    cache_key = f"p{page_number}:t{task_number}" if page_number else task_number
    status_msg = await message.answer("Ищу решение...")

    cached = await get_cached_task(grade, subject, book_url, cache_key)
    if cached:
        result_url, images = cached
        source_label = "из кэша"
    else:
        result_url, images = await parse_task_solution(
            http_session, book_url, task_number, page_number=page_number
        )
        if result_url:
            await save_cached_task(grade, subject, book_url, cache_key, result_url, images)
        source_label = "с сайта"

    if not result_url:
        await status_msg.edit_text(
            "Не удалось получить решение. Проверь ссылку или попробуй другой номер.\n"
            "Чтобы начать заново: /start"
        )
        return

    title_part = (
        f"Стр. {page_number}, упр. №{task_number}"
        if page_number and task_number
        else (f"Стр. {page_number}" if page_number else f"Задание №{task_number}")
    )
    caption = (
        f"<b>{title_part}</b> ({source_label})\n"
        f"Ссылка: {result_url}"
    )

    photo_file = await capture_solution_playwright(result_url)
    if photo_file:
        await status_msg.delete()
        await message.answer_photo(photo=photo_file, caption=caption)
        await message.answer("Можешь написать следующий запрос или нажать /start для смены учебника.")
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

    await message.answer("Можешь написать следующий запрос или нажать /start для смены учебника.")


@router.message(GDZState.entering_page)
async def process_english_page_and_task(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    raw = (message.text or "").strip().lower()
    if not raw or len(raw) > 40:
        await message.answer("Напиши страницу и номер, например: <code>42 3</code>")
        return

    nums = re.findall(r"\d+", raw)
    if not nums:
        await message.answer("Не нашёл номер страницы. Пример: <code>42 3</code>")
        return

    page_number = nums[0]
    task_number = nums[1] if len(nums) > 1 else ""
    await state.update_data(english_page=page_number)
    await _send_solution(message, state, http_session, task_number=task_number, page_number=page_number)


@router.message(GDZState.entering_task)
async def process_task_number(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    task_number = (message.text or "").strip()
    if not task_number or len(task_number) > 30:
        await message.answer("Введи корректный номер задания или параграфа.")
        return

    data = await state.get_data()
    if data.get("mode") == "summary":
        await _send_summary(message, state, http_session, paragraph=task_number)
        return

    await _send_solution(message, state, http_session, task_number=task_number, page_number=None)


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
