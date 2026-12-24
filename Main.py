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
MAX_IMAGES = int(os.getenv("MAX_IMAGES", "4"))
PLAYWRIGHT_CLEAN = os.getenv("PLAYWRIGHT_CLEAN", "0").strip().lower() in ("1", "true", "yes")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("gdz_bot")

BASE_URL = os.getenv("GDZ_BASE_URL", "https://gdz.ru").rstrip("/")
BAKULIN_URL = os.getenv("BAKULIN_BASE_URL", "https://gdzbakulin.ru").rstrip("/")
GDZTUBE_URL = os.getenv("GDZTUBE_BASE_URL", "https://gdztube.com").rstrip("/")
KRATKOED_URL = os.getenv("KRATKOED_BASE_URL", "https://kratkoed.ru").rstrip("/")
GDZKING_URL = os.getenv("GDZKING_BASE_URL", "https://gdzking.ru").rstrip("/")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
}

SCRAPE_SEMAPHORE = asyncio.Semaphore(3)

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


SUBJECT_GRADE_RANGES: dict[str, tuple[int, int]] = {
    "matematika": (1, 6),       # с 7 класса разделяется на Алгебру и Геометрию
    "algebra": (7, 11),
    "geometria": (7, 11),
    "russkii_yazik": (1, 11),
    "english": (2, 11),
    "fizika": (7, 11),
    "himiya": (8, 11),
    "informatika": (5, 11),
    "istoriya": (5, 11),
    "geografiya": (5, 11),
    "biologiya": (5, 11),
}

def get_subjects_for_grade(grade: str | int) -> list[tuple[str, str]]:
    try:
        g = int(grade)
    except (TypeError, ValueError):
        return list(SUBJECTS.items())
    return [
        (name, slug)
        for name, slug in SUBJECTS.items()
        if SUBJECT_GRADE_RANGES.get(slug, (1, 11))[0] <= g <= SUBJECT_GRADE_RANGES.get(slug, (1, 11))[1]
    ]

SUMMARY_SUBJECT_SLUGS = {
    "istoriya": ("istoriya", "история", "history"),
    "geografiya": ("geografiya", "география", "geography"),
    "biologiya": ("biologiya", "биология", "biology"),
    "fizika": ("fizika", "физика", "physics"),
}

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
    choosing_mode = State()        # ГДЗ (gdz.ru) или Краткий пересказ (gdzbakulin.ru)
    entering_book = State()        # выбор учебника (для ГДЗ и для пересказа)
    choosing_lookup_type = State() # выбор типа поиска: Страница / Параграф / Номер
    entering_page = State()        # для английского (Spotlight): страница и упражнение
    entering_task = State()        # ввод номера задания, страницы или параграфа
    translating = State()          # встроенный переводчик RU <-> EN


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
                book_url TEXT NOT NULL,
                paragraph TEXT NOT NULL,
                result_url TEXT,
                summary_text TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(grade, subject, book_url, paragraph)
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
    grade: str, subject: str, book_url: str, paragraph: str
) -> Optional[tuple[str, str]]:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """
            SELECT result_url, summary_text
            FROM summary_cache
            WHERE grade = ? AND subject = ? AND book_url = ? AND paragraph = ?
            """,
            (grade, subject, book_url, paragraph),
        )
        row = await cursor.fetchone()
        if not row:
            return None
        return row[0], row[1]


async def save_cached_summary(
    grade: str, subject: str, book_url: str, paragraph: str, result_url: str, summary_text: str
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO summary_cache
                (grade, subject, book_url, paragraph, result_url, summary_text)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (grade, subject, book_url, paragraph, result_url, summary_text),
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


def _year_penalty(haystack: str) -> int:
    # Предпочитаем 2024–2026, штрафуем 2022 и более старые издания
    years = [int(y) for y in re.findall(r"\b(201\d|202\d)\b", haystack)]
    if not years:
        return 0
    best_year = max(years)
    if best_year >= 2024:
        return -5
    if best_year == 2023:
        return -1
    if best_year <= 2022:
        return 12
    return 0


def _book_sort_key(item: tuple[str, str], subject_slug: str) -> tuple[int, int, str]:
    title_lower = item[0].lower()
    url_lower = item[1].lower()
    haystack = f"{title_lower} {url_lower}"
    year_pen = _year_penalty(haystack)

    if subject_slug == "algebra":
        if "макарычев" in haystack or "makarychev" in haystack:
            return (-20 + year_pen, 0, title_lower)
        if "миндюк" in haystack or "mindyuk" in haystack:
            return (-15 + year_pen, 0, title_lower)
    elif subject_slug == "english":
        if "spotlight" in haystack or "спотлайт" in haystack:
            sb_bonus = -4 if ("student" in haystack or "учебник" in haystack) else 0
            wb_pen = 6 if ("workbook" in haystack or "рабочая тетрадь" in haystack or "test" in haystack or "контроль" in haystack) else 0
            return (-20 + year_pen + sb_bonus + wb_pen, 0, title_lower)

    authors = PRIORITY_BY_SUBJECT.get(subject_slug, DEFAULT_PRIORITY_AUTHORS)
    for idx, author in enumerate(authors):
        if author in haystack:
            return (idx * 2 + year_pen, idx, title_lower)
    return (len(authors) * 2 + year_pen, len(authors), title_lower)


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
    fresh_books = [
        b for b in books
        if not re.search(r"\b(201\d|202[0-2])\b", f"{b[0].lower()} {b[1].lower()}")
        or re.search(r"\b(202[4-9])\b", f"{b[0].lower()} {b[1].lower()}")
    ]
    # Если свежих достаточно, не примешиваем 2022 в топ; иначе оставляем как запасной вариант
    if len(fresh_books) >= 5:
        return fresh_books[:20]
    return books[:20]


async def search_bakulin_books(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    author_query: Optional[str] = None,
) -> list[tuple[str, str]]:
    """Ищет учебники на gdzbakulin.ru по предмету и классу."""
    keywords = SUMMARY_SUBJECT_SLUGS.get(subject_slug, (subject_slug,))
    subject_ru = keywords[1] if len(keywords) > 1 else subject_slug
    query = f"{subject_ru} {grade} класс"
    if author_query:
        query = f"{query} {author_query.strip()}"

    search_url = f"{BAKULIN_URL}/?s={quote(query)}"
    html = await fetch_html(session, search_url)
    if not html:
        return []

    soup = BeautifulSoup(html, "lxml")
    books: list[tuple[int, str, str]] = []
    seen = set()

    for a in soup.select("a[href]"):
        raw_href = a.get("href", "")
        full_href = urljoin(BAKULIN_URL, raw_href)
        if BAKULIN_URL not in full_href:
            continue
        if any(bad in full_href.lower() for bad in ("?s=", "#", "/tag/", "/author/", "/page/")):
            continue
        if full_href.rstrip("/") == BAKULIN_URL:
            continue

        title = " ".join(a.get_text(" ", strip=True).split())
        if len(title) < 8:
            continue
        if full_href in seen:
            continue

        haystack = f"{title.lower()} {full_href.lower()}"
        score = 0
        if any(kw in haystack for kw in keywords):
            score += 4
        if re.search(rf"(?:^|\D){re.escape(grade)}(?:\D|$)", haystack):
            score += 3
        if author_query and author_query.strip().lower() in haystack:
            score += 5
        if score < 4:
            continue

        seen.add(full_href)
        books.append((score, title[:70], full_href))

    books.sort(key=lambda x: (-x[0], x[1].lower()))
    return [(t, u) for _, t, u in books[:20]]


def _canonical_img_key(url: str) -> str:
    base = url.split("?", 1)[0].lower()
    base = re.sub(r"[-_](small|thumb|mini|preview|crop|\d+x\d+)(?=\.)", "", base)
    return base


def _is_inside_junk_block(img) -> bool:
    for parent in img.parents:
        if not getattr(parent, "name", None):
            continue
        cls_id = " ".join(
            [
                " ".join(parent.get("class") or []),
                str(parent.get("id") or ""),
            ]
        ).lower()
        if any(
            bad in cls_id
            for bad in (
                "header", "footer", "sidebar", "aside", "nav", "menu",
                "related", "recommend", "similar", "other-books", "books-list",
                "comment", "promo", "banner", "ads", "photo-gdz", "gdz-photo",
            )
        ):
            return True
    return False


def _extract_images_from_soup(
    soup: BeautifulSoup, target_num: Optional[str] = None, max_items: int = 4
) -> list[str]:
    # Сначала ищем строго внутри контейнеров решения (без обложек и блоков «похожие/фото»)
    strict_containers = soup.select(
        ".task-img-container, .solution-img, .exercise-img, .task-solution, .task-body"
    )
    img_nodes = []
    for c in strict_containers:
        img_nodes.extend(c.select("img"))

    if not img_nodes:
        fallback_containers = soup.select(".sp-body, .entry-content, article, main")
        for c in fallback_containers:
            img_nodes.extend(c.select("img"))
    if not img_nodes:
        img_nodes = soup.select("img")

    candidates: list[tuple[int, int, str]] = []
    seen_keys = set()
    target_clean = (target_num or "").strip().lower()

    for idx, img in enumerate(img_nodes):
        if _is_inside_junk_block(img):
            continue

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
                "photo", "camera", "qr",
            )
        ):
            continue
        if re.search(r"[-_/]202[0-2](?:[-_/]|$)", lower_src) and "2024" not in lower_src:
            continue

        if not any(ext in lower_src for ext in (".png", ".jpg", ".jpeg", ".webp")) and "upload" not in lower_src:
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
            for bad in ("cover", "emoji", "reaction", "rating", "logo", "header", "footer", "photo")
        ):
            continue

        # Проверяем ближайший заголовок/текст перед картинкой (для страниц где 5., 6., 7. идут отдельно)
        context_txt = ""
        prev = img.find_previous(["h1", "h2", "h3", "h4", "p", "div", "span"])
        if prev:
            context_txt = " ".join(prev.get_text(" ", strip=True).lower().split())[-60:]

        score = 0
        if any(good in lower_src for good in ("task", "nomer", "zadanie", "resheb", "otvet", "upload", "img", "page")):
            score += 3
        if w >= 400 or h >= 250:
            score += 2
        if target_clean and (
            re.search(rf"(^|[^\d]){re.escape(target_clean)}[.)\s]", context_txt)
            or re.search(rf"[-_]{re.escape(target_clean)}(?:[-_.]|$)", lower_src)
        ):
            score += 10

        key = _canonical_img_key(full_src)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        candidates.append((score, idx, full_src))

    if not candidates:
        return []

    # Если нашли точное совпадение по номеру задания (например 5. или 6.) — берём его первым
    max_score = max(c[0] for c in candidates)
    if target_clean and max_score >= 10:
        matched = [c for c in candidates if c[0] >= 10]
        matched.sort(key=lambda x: (-x[0], x[1]))
        return [u for _, _, u in matched[: max(1, min(max_items, MAX_IMAGES))]]

    candidates.sort(key=lambda x: (-x[0], x[1]))
    return [u for _, _, u in candidates[: max(1, min(max_items, MAX_IMAGES))]]


async def parse_task_solution(
    session: aiohttp.ClientSession,
    book_url: str,
    task_number: str,
    page_number: Optional[str] = None,
    lookup_type: str = "task",  # "task" | "paragraph" | "page"
) -> tuple[Optional[str], list[str]]:
    """
    Ищет ссылку на решение в зависимости от lookup_type:
    - "page": строго по странице (page/str/стр.)
    - "paragraph": строго по параграфу (par/§/параграф) — НЕ путает с page!
    - "task": по номеру задания (task/nomer/zadanie) — НЕ перехватывает page/par без надобности
    """
    book_html = await fetch_html(session, book_url)
    if not book_html:
        return None, []

    soup = BeautifulSoup(book_html, "lxml")
    num_clean = re.findall(r"\d+", (task_number or ""))
    num_str = num_clean[0] if num_clean else (task_number or "").strip().lower()
    page_clean = (page_number or "").strip().lower()
    task_url: Optional[str] = None

    def _is_book_link(href: str, full_href: str) -> bool:
        return (
            book_url.rstrip("/") in full_href
            or any(k in href for k in ("task", "nomer", "zadanie", "par", "page", "str"))
        )

    # 1. Режим СТРАНИЦА (включая Spotlight)
    if lookup_type == "page" or page_clean:
        target_page = page_clean or num_str
        page_candidates: list[tuple[int, str]] = []
        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            href = raw_href.lower()
            full_href = urljoin(BASE_URL, raw_href)
            if not _is_book_link(href, full_href):
                continue
            text = " ".join(a.get_text(" ", strip=True).lower().split())

            score = 0
            # Более строгий матчинг страницы, чтобы не открывало другой учебник/раздел
            if re.search(rf"(?:/|[-_])(?:page|str)[-_]?{re.escape(target_page)}(?:/|$|-|_)", href):
                score += 12
            elif re.search(rf"(?:/|[-_])(?:s|p)[-_]?{re.escape(target_page)}(?:/|$|-|_)", href):
                score += 9
            if re.fullmatch(rf"(?:стр\.?|страница|page|p\.?|с\.?)?\s*{re.escape(target_page)}", text):
                score += 8
            if f"стр. {target_page}" in text or f"страница {target_page}" in text or f"page {target_page}" in text:
                score += 6
            # Если пользователь указал ещё и номер упражнения (например "42 3"), сильно повышаем точное совпадение
            if score > 0 and page_clean and num_str:
                if re.search(rf"(?:ex|upr|task|nomer|u|n)[-_]?{re.escape(num_str)}(?:/|$|-|_)", href):
                    score += 8
                if re.search(rf"\b(?:ex|упр|зад)\.?\s*{re.escape(num_str)}\b", text):
                    score += 6
            if score > 0:
                # Небольшой приоритет ссылкам с теми же годами (2024/2025/2026)
                if re.search(r"202[4-6]", href):
                    score += 2
                page_candidates.append((score, full_href))

        if page_candidates:
            page_candidates.sort(key=lambda x: x[0], reverse=True)
            task_url = page_candidates[0][1]
        else:
            task_url = urljoin(book_url.rstrip("/") + "/", f"page-{quote(target_page)}/")

    # 2. Режим ПАРАГРАФ (строго исключаем page/str!)
    elif lookup_type == "paragraph":
        par_candidates: list[tuple[int, str]] = []
        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            href = raw_href.lower()
            full_href = urljoin(BASE_URL, raw_href)
            if not _is_book_link(href, full_href):
                continue
            if re.search(rf"(?:page|str|s)[-_]?{re.escape(num_str)}(?:/|$|-|_)", href):
                continue
            text = " ".join(a.get_text(" ", strip=True).lower().split())
            if f"стр. {num_str}" in text or f"страница {num_str}" in text:
                continue

            score = 0
            if re.search(rf"(?:par|paragraf|p)[-_]?{re.escape(num_str)}(?:/|$|-|_)", href):
                score += 12
            if re.search(rf"(?:§|параграф|пар\.?)\s*{re.escape(num_str)}(?:\D|$)", text):
                score += 10
            if re.fullmatch(rf"{re.escape(num_str)}(?:\s*[-–.]\s*\d+)?", text):
                score += 4
            if score > 0:
                par_candidates.append((score, full_href))

        if par_candidates:
            par_candidates.sort(key=lambda x: x[0], reverse=True)
            task_url = par_candidates[0][1]
        else:
            task_url = urljoin(book_url.rstrip("/") + "/", f"par-{quote(num_str)}/")

    # 3. Режим НОМЕР ЗАДАНИЯ (исключаем page/str!)
    else:
        task_candidates: list[tuple[int, str]] = []
        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            href = raw_href.lower()
            full_href = urljoin(BASE_URL, raw_href)
            if not _is_book_link(href, full_href):
                continue
            if re.search(rf"(?:page|str)[-_]?{re.escape(num_str)}(?:/|$|-|_)", href):
                continue
            text = a.get_text(strip=True).lower()
            score = 0
            if re.search(rf"(?:^|[-_/]){re.escape(num_str)}[-_](?:task|nomer|zadanie)(?:/|$|-)", href):
                score += 12
            if re.search(rf"(?:task|nomer|zadanie)[-_]?{re.escape(num_str)}(?:/|$|-|_)", href):
                score += 10
            if text == num_str:
                score += 6
            if score > 0:
                task_candidates.append((score, full_href))

        if task_candidates:
            task_candidates.sort(key=lambda x: x[0], reverse=True)
            task_url = task_candidates[0][1]
        else:
            task_url = urljoin(book_url.rstrip("/") + "/", f"{quote(num_str)}-task/")

    logger.info("Выбран URL решения: %s (lookup=%s, page=%s, num=%s)", task_url, lookup_type, page_clean, num_str)

    task_html = await fetch_html(session, task_url)
    if not task_html:
        return book_url, []

    task_soup = BeautifulSoup(task_html, "lxml")
    images = _extract_images_from_soup(task_soup, target_num=num_str or page_clean, max_items=MAX_IMAGES)
    return task_url, images


# -------------------- ПАРСЕР КРАТКИХ ПЕРЕСКАЗОВ (gdzbakulin.ru) -------------------- #
def _pick_best_from_srcset(srcset: str, base_url: str) -> str:
    parts = [p.strip() for p in (srcset or "").split(",") if p.strip()]
    best_url = ""
    best_w = -1
    for p in parts:
        tokens = p.split()
        if not tokens:
            continue
        u = urljoin(base_url, tokens[0])
        w = 0
        if len(tokens) > 1 and tokens[1].endswith("w"):
            digits = re.findall(r"\d+", tokens[1])
            w = int(digits[0]) if digits else 0
        if w >= best_w:
            best_w = w
            best_url = u
    return best_url


def _extract_bakulin_images(soup: BeautifulSoup, base_url: str, max_items: int = 4) -> list[str]:
    container = soup.select_one(
        ".entry-content, .post-content, article, .content, main, #content"
    ) or soup
    img_nodes = container.select("img")
    results: list[tuple[int, int, str]] = []
    seen: set[str] = set()

    bad_tokens = (
        "logo", "icon", "avatar", "banner", "counter", "favicon", ".svg",
        "emoji", "smile", "reaction", "thumb", "rating", "ads", "promo",
        "share", "sprite", "placeholder", "blank", "qr", "gravatar",
    )

    for idx, img in enumerate(img_nodes):
        if _is_inside_junk_block(img):
            continue
        raw_src = (
            img.get("data-src")
            or img.get("data-lazy-src")
            or img.get("data-original")
            or img.get("data-full")
            or img.get("data-large")
            or _pick_best_from_srcset(img.get("data-srcset") or img.get("srcset") or "", base_url)
            or img.get("src")
            or ""
        ).strip()
        if not raw_src or raw_src.startswith("data:image"):
            continue
        full_src = urljoin(base_url, raw_src)
        low = full_src.lower()
        if any(bad in low for bad in bad_tokens):
            continue

        def _to_int(val: Optional[str]) -> int:
            if not val:
                return 0
            digits = re.findall(r"\d+", val)
            return int(digits[0]) if digits else 0

        w = _to_int(img.get("width") or img.get("data-width"))
        h = _to_int(img.get("height") or img.get("data-height"))
        if (w and w < 140) or (h and h < 90):
            continue

        score = 0
        if any(ext in low for ext in (".png", ".jpg", ".jpeg", ".webp")):
            score += 3
        if any(g in low for g in ("upload", "wp-content", "pereskaz", "kratk", "prt", "par", "img", "page", "medinsk", "istor")):
            score += 4
        if w >= 400 or h >= 250:
            score += 3
        if "2025" in low or "2024" in low:
            score += 1

        key = _canonical_img_key(full_src)
        if key in seen:
            continue
        seen.add(key)
        results.append((score, idx, full_src))

    # Запасной сбор: ссылки <a>, ведущие напрямую на картинки внутри статьи
    if not results:
        for idx, a in enumerate(container.select("a[href]")):
            href = urljoin(base_url, (a.get("href") or "").strip())
            low = href.lower()
            if re.search(r"\.(png|jpe?g|webp)(\?|$)", low) and not any(b in low for b in bad_tokens):
                key = _canonical_img_key(href)
                if key not in seen:
                    seen.add(key)
                    results.append((2, 1000 + idx, href))

    # Запасной сбор: og:image / twitter:image
    if not results:
        for meta in soup.select('meta[property="og:image"], meta[name="twitter:image"]'):
            content = (meta.get("content") or "").strip()
            if content:
                full_src = urljoin(base_url, content)
                low = full_src.lower()
                if not any(b in low for b in bad_tokens):
                    results.append((1, 2000, full_src))

    results.sort(key=lambda x: (-x[0], x[1]))
    return [u for _, _, u in results[: max(1, max_items)]]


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

    return "\n".join(blocks).strip()


def _parse_paragraph_ranges_from_soup(soup: BeautifulSoup, base_url: str) -> list[tuple[str, str, int, int]]:
    """
    Возвращает список (label, full_url, start_num, end_num) для страниц параграфов,
    включая сдвоенные диапазоны вида 14-15, 14–15, prt-14-15.
    """
    results: list[tuple[str, str, int, int]] = []
    seen_urls: set[str] = set()

    for a in soup.select("a[href]"):
        raw_href = (a.get("href") or "").strip()
        if not raw_href or raw_href.startswith("#"):
            continue
        full_url = urljoin(base_url, raw_href)
        if BAKULIN_URL not in full_url:
            continue
        low_url = full_url.lower()
        if any(bad in low_url for bad in ("?s=", "/tag/", "/author/", "/page/", "feed")):
            continue
        if not _is_bakulin_chapter_url(full_url):
            continue

        text = " ".join(a.get_text(" ", strip=True).split())
        text_l = text.lower()
        haystack = f"{text_l} {low_url}"

        ranges: list[tuple[int, int]] = []

        # 1) Диапазоны вида 14-15 / 14–15 / 14—15 / 14/15
        for m in re.finditer(r"(?<!\d)(\d{1,3})\s*[-–—/]\s*(\d{1,3})(?!\d)", haystack):
            start_n, end_n = int(m.group(1)), int(m.group(2))
            # Отсекаем годы вида 2024-2025
            if start_n >= 1900 or end_n >= 1900:
                continue
            if 0 < start_n <= end_n <= start_n + 5:
                ranges.append((start_n, end_n))

        # 2) Одиночные параграфы (если в ссылке/тексте явно параграф/prt, но без диапазона)
        if not ranges:
            m_prt = re.search(r"(?:prt|par|paragraf|параграф|§)[-_/\s]*(\d{1,3})(?!\d)", haystack)
            if m_prt:
                n = int(m_prt.group(1))
                if 0 < n < 300:
                    ranges.append((n, n))

        if not ranges:
            continue

        # Предпочитаем первый найденный диапазон в тексте/ссылке
        start_n, end_n = ranges[0]
        if full_url in seen_urls:
            continue
        seen_urls.add(full_url)
        label = text[:60] if text else f"§{start_n}-{end_n}"
        results.append((label, full_url, start_n, end_n))

    return results


def _pick_best_paragraph_url(
    entries: list[tuple[str, str, int, int]], target_num: int
) -> Optional[tuple[str, str]]:
    """
    Подбирает лучшую ссылку под запрошенный номер параграфа:
    - точное попадание в диапазон [start, end] (включая сдвоенные 14-15)
    - при прочих равных предпочитает более узкий диапазон (например 14-15 лучше 1-30)
    """
    matching = [e for e in entries if e[2] <= target_num <= e[3]]
    if not matching:
        return None
    matching.sort(key=lambda e: (e[3] - e[2], 0 if e[2] == e[3] else 1, e[2]))
    best = matching[0]
    return best[1], best[0]



def _is_bakulin_chapter_url(url: str) -> bool:
    path = url.replace(BAKULIN_URL, "").strip("/").lower()
    if not path:
        return False
    # Отсекаем архивные/каталожные страницы вида /7-klass/geografiya/
    if re.fullmatch(r"\d+-klass/[a-z0-9_-]+", path):
        return False
    return (
        "kratk" in path
        or "pereskaz" in path
        or "prt-" in path
        or "par" in path
        or "medinskiy" in path
        or len(path.split("/")) >= 3
    )


async def parse_bakulin_summary_from_book(
    session: aiohttp.ClientSession,
    book_url: str,
    grade: str,
    subject_slug: str,
    paragraph: str,
) -> tuple[Optional[str], str, list[str]]:
    """
    Ищет конкретную страницу пересказа параграфа на gdzbakulin.ru:
    1) внутри оглавления выбранного учебника (с поддержкой сдвоенных параграфов 14-15);
    2) через поиск по /kratkie-soderzhaniya/ и диапазонам;
    3) никогда не возвращает каталог /7-klass/geografiya/ как готовый пересказ.
    """
    par_clean = re.findall(r"\d+", paragraph)
    par_num = par_clean[0] if par_clean else paragraph.strip()
    target_num = int(par_num) if par_num.isdigit() else -1
    keywords = SUMMARY_SUBJECT_SLUGS.get(subject_slug, (subject_slug,))
    subject_ru = keywords[1] if len(keywords) > 1 else subject_slug

    # 1. Пробуем найти ссылку на параграф (в т.ч. сдвоенный 14-15) внутри выбранного учебника
    if book_url and BAKULIN_URL in book_url:
        book_html = await fetch_html(session, book_url)
        if book_html:
            soup = BeautifulSoup(book_html, "lxml")
            entries = _parse_paragraph_ranges_from_soup(soup, book_url)
            picked = _pick_best_paragraph_url(entries, target_num) if target_num > 0 else None
            if picked:
                best_url, _ = picked
                page_html = await fetch_html(session, best_url)
                if page_html:
                    imgs = _extract_bakulin_images(BeautifulSoup(page_html, "lxml"), best_url, max_items=MAX_IMAGES)
                    txt = _extract_summary_text(page_html)
                    if imgs or txt:
                        return best_url, txt, imgs

            # Запасной текстовый/href-матчинг внутри учебника (на случай нестандартных ссылок)
            par_candidates: list[tuple[int, str]] = []
            for a in soup.select("a[href]"):
                raw_href = a.get("href", "")
                full_href = urljoin(BAKULIN_URL, raw_href)
                if BAKULIN_URL not in full_href or full_href.rstrip("/") == book_url.rstrip("/"):
                    continue
                if not _is_bakulin_chapter_url(full_href):
                    continue
                href_l = full_href.lower()
                text_l = " ".join(a.get_text(" ", strip=True).lower().split())

                score = 0
                if re.search(rf"(?:prt|par|paragraf|p)[-_]{re.escape(par_num)}(?:[-_/]|$)", href_l):
                    score += 14
                if re.search(rf"(?:§|параграф|пар\.?)\s*{re.escape(par_num)}(?:\D|$)", text_l):
                    score += 12
                if re.search(rf"\b{re.escape(par_num)}\s*[-–.]", text_l):
                    score += 6
                if score > 0:
                    par_candidates.append((score, full_href))

            if par_candidates:
                par_candidates.sort(key=lambda x: x[0], reverse=True)
                best_url = par_candidates[0][1]
                page_html = await fetch_html(session, best_url)
                if page_html:
                    imgs = _extract_bakulin_images(BeautifulSoup(page_html, "lxml"), best_url, max_items=MAX_IMAGES)
                    txt = _extract_summary_text(page_html)
                    if imgs or txt:
                        return best_url, txt, imgs

    # 2. Целевой поиск по сайту именно краткого содержания параграфа
    queries = [
        f"kratkiy-pereskaz {subject_ru} {grade} класс {par_num}",
        f"{subject_ru} {grade} класс краткое содержание параграф {par_num}",
    ]
    candidates: list[tuple[int, str]] = []
    seen = set()
    last_search_url = ""

    for q in queries:
        search_url = f"{BAKULIN_URL}/?s={quote(q)}"
        last_search_url = search_url
        html = await fetch_html(session, search_url)
        if not html:
            continue
        soup = BeautifulSoup(html, "lxml")
        for a in soup.select("a[href]"):
            raw_href = a.get("href", "")
            full_href = urljoin(BAKULIN_URL, raw_href)
            if BAKULIN_URL not in full_href or full_href in seen:
                continue
            if any(bad in full_href.lower() for bad in ("?s=", "#", "/tag/", "/author/", "/page/")):
                continue
            if not _is_bakulin_chapter_url(full_href):
                continue
            seen.add(full_href)
            haystack = f"{a.get_text(' ', strip=True).lower()} {full_href.lower()}"
            score = 0
            if any(kw in haystack for kw in keywords):
                score += 4
            if re.search(rf"(?:^|\D){re.escape(grade)}(?:\D|$)", haystack):
                score += 3
            if "kratk" in haystack or "pereskaz" in haystack:
                score += 4
            if re.search(rf"(?:prt|par|paragraf|параграф|§)[-_\s]*{re.escape(par_num)}(?:\D|$)", haystack):
                score += 8
            if score >= 8:
                candidates.append((score, full_href))
        if candidates:
            break

    if not candidates:
        return last_search_url or f"{BAKULIN_URL}/?s={quote(f'{subject_ru} {grade} {par_num}')}", "", []

    candidates.sort(key=lambda x: x[0], reverse=True)
    best_url = candidates[0][1]
    page_html = await fetch_html(session, best_url)
    if not page_html:
        return best_url, "", []
    imgs = _extract_bakulin_images(BeautifulSoup(page_html, "lxml"), best_url, max_items=MAX_IMAGES)
    return best_url, _extract_summary_text(page_html), imgs


async def capture_solution_playwright(task_url: str) -> Optional[BufferedInputFile]:
    if not PLAYWRIGHT_CLEAN:
        return None
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        return None

    browser = None
    try:
        async with SCRAPE_SEMAPHORE:
            async with async_playwright() as p:
                browser = await p.chromium.launch(
                    headless=True,
                    args=[
                        "--no-sandbox",
                        "--disable-setuid-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--no-zygote",
                    ],
                )
                context = await browser.new_context(
                    viewport={"width": 1280, "height": 900},
                    user_agent=HEADERS["User-Agent"],
                    ignore_https_errors=True,
                )
                page = await context.new_page()
                page.set_default_timeout(min(REQUEST_TIMEOUT, 20) * 1000)

                async def _route_filter(route):
                    req_url = route.request.url.lower()
                    if any(
                        bad in req_url
                        for bad in (
                            "googletagmanager", "google-analytics", "yandex.ru/metrika",
                            "doubleclick", "adsystem", "prebid", "mc.yandex",
                        )
                    ):
                        await route.abort()
                        return
                    await route.continue_()

                await page.route("**/*", _route_filter)
                await page.goto(task_url, wait_until="domcontentloaded", timeout=min(REQUEST_TIMEOUT, 20) * 1000)
                await page.wait_for_timeout(800)
                await page.add_style_tag(
                    content="""
                    header, footer, nav, aside, .ads, .banner, .reactions, .rating,
                    .comments, .comment-respond, #comments,
                    [class*="watermark"], [class*="water-mark"], [id*="watermark"] {
                        display: none !important;
                    }
                    """
                )
                locator = page.locator(
                    ".task-img-container, .solution-img, .exercise-img, .task-solution, .entry-content, article, main"
                ).first
                if await locator.count() > 0:
                    box = await locator.bounding_box()
                    if box and box.get("height", 0) > 2600:
                        shot = await page.screenshot(type="jpeg", quality=82, full_page=False)
                    else:
                        shot = await locator.screenshot(type="jpeg", quality=85)
                else:
                    shot = await page.screenshot(type="jpeg", quality=82, full_page=False)
                await context.close()
                await browser.close()
                browser = None
        if not shot or len(shot) < 1000:
            return None
        digest = hashlib.md5(shot).hexdigest()[:8]
        return BufferedInputFile(shot, filename=f"{digest}_solution.jpg")
    except Exception as exc:
        logger.warning("Playwright (1.50.0) скрин не удался для %s: %s", task_url, exc)
        return None
    finally:
        if browser is not None:
            try:
                await browser.close()
            except Exception:
                pass


async def download_image_raw(
    session: aiohttp.ClientSession, img_url: str, referer: str
) -> Optional[BufferedInputFile]:
    if not img_url or not img_url.startswith(("http://", "https://")):
        return None
    try:
        headers = {**HEADERS, "Referer": referer}
        async with SCRAPE_SEMAPHORE:
            async with session.get(img_url, headers=headers, timeout=REQUEST_TIMEOUT) as resp:
                if resp.status != 200:
                    logger.debug("IMG HTTP %s: %s", resp.status, img_url)
                    return None
                ctype = (resp.headers.get("Content-Type") or "").lower()
                if ctype and not ctype.startswith("image/"):
                    logger.debug("IMG non-image Content-Type %s: %s", ctype, img_url)
                    return None
                raw = await resp.read()
        if len(raw) < 800:
            return None
        # Отсекаем случайные HTML-ответы
        if raw[:32].lstrip().lower().startswith((b"<!doctype", b"<html", b"<?xml")):
            return None
        ext = ".png" if ".png" in img_url.lower() or "png" in ctype else ".jpg"
        digest = hashlib.md5(raw).hexdigest()[:8]
        return BufferedInputFile(raw, filename=f"{digest}_solution{ext}")
    except Exception as exc:
        logger.debug("Ошибка загрузки картинки %s: %s", img_url, exc)
        return None



# -------------------- ПАРСЕР КРАТКИХ ПЕРЕСКАЗОВ (gdztube.com) -------------------- #
def _is_gdztube_captcha_or_block(html: str) -> bool:
    if not html:
        return True
    low = html.lower()
    if len(html) < 400:
        return True
    markers = (
        "smartcaptcha",
        "showcaptcha",
        "g-recaptcha",
        "hcaptcha",
        "cf-turnstile",
        "challenge-platform",
        "подтвердите, что вы не робот",
        "проверка безопасности",
        "вы не робот",
        "captcha",
    )
    if any(m in low for m in markers):
        # Если на странице уже есть нормальный контент статьи — не считаем это блокировкой
        if "тезисы" in low or "параграф" in low and len(html) > 8000:
            return False
        return True
    return False


async def fetch_html_playwright(url: str) -> Optional[str]:
    """Открывает страницу через Playwright 1.50.0 (fallback при капче/JS-защите)."""
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        return None

    browser = None
    try:
        async with SCRAPE_SEMAPHORE:
            async with async_playwright() as p:
                browser = await p.chromium.launch(
                    headless=True,
                    args=[
                        "--no-sandbox",
                        "--disable-setuid-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--no-zygote",
                    ],
                )
                context = await browser.new_context(
                    viewport={"width": 1280, "height": 900},
                    user_agent=HEADERS["User-Agent"],
                    locale="ru-RU",
                    ignore_https_errors=True,
                )
                page = await context.new_page()
                page.set_default_timeout(min(REQUEST_TIMEOUT, 20) * 1000)

                async def _route_filter(route):
                    req_url = route.request.url.lower()
                    if any(
                        bad in req_url
                        for bad in (
                            "googletagmanager", "google-analytics", "yandex.ru/metrika",
                            "doubleclick", "adsystem", "prebid", "mc.yandex",
                        )
                    ):
                        await route.abort()
                        return
                    await route.continue_()

                await page.route("**/*", _route_filter)
                await page.goto(url, wait_until="domcontentloaded", timeout=min(REQUEST_TIMEOUT, 20) * 1000)
                await page.wait_for_timeout(1200)
                html = await page.content()
                await context.close()
                await browser.close()
                browser = None
                return html
    except Exception as exc:
        logger.debug("Playwright fetch не удался для %s: %s", url, exc)
        return None
    finally:
        if browser is not None:
            try:
                await browser.close()
            except Exception:
                pass


async def fetch_gdztube_html(session: aiohttp.ClientSession, url: str) -> tuple[Optional[str], bool]:
    """
    Загружает HTML с gdztube.com.
    Возвращает (html, is_captcha).
    Если aiohttp наткнулся на капчу/JS-проверку — пробует Playwright.
    """
    html = await fetch_html(session, url)
    if html and not _is_gdztube_captcha_or_block(html):
        return html, False

    pw_html = await fetch_html_playwright(url)
    if pw_html and not _is_gdztube_captcha_or_block(pw_html):
        return pw_html, False

    return html or pw_html, True


def _extract_gdztube_summary_no_theses(html: str) -> str:
    """
    Извлекает краткий пересказ с gdztube.com, полностью ВЫРЕЗАЯ разделы «Тезисы»
    (как сам заголовок «Тезисы», так и последующий список пунктов ul/ol до следующего заголовка).
    """
    soup = BeautifulSoup(html, "lxml")
    for tag in soup.select(
        "script, style, nav, header, footer, aside, form, .ads, .banner, .menu, "
        ".comments, .comment-respond, .cookie, .cookies, .cookie-banner, "
        ".privacy, .share, .social, .breadcrumbs, .toc, .table-of-contents"
    ):
        tag.decompose()

    container = soup.select_one(
        ".entry-content, .post-content, article, .content, main, #content"
    ) or soup.body
    if not container:
        return ""

    # Удаляем cookie-баннер по тексту, если не попал под CSS-класс
    for el in list(container.find_all(["div", "section", "p"])):
        t = " ".join(el.get_text(" ", strip=True).lower().split())
        if len(t) < 220 and (
            "использование файлов cookie" in t
            or "политикой конфиденциальности" in t
            or "находясь на сайте, вы даёте согласие" in t
        ):
            el.decompose()

    blocks: list[str] = []
    skip_theses_list = False
    theses_heading_level: Optional[int] = None

    for el in container.find_all(["h1", "h2", "h3", "h4", "p", "ul", "ol"]):
        if el.name == "p" and el.find_parent(["ul", "ol"]):
            continue

        txt = " ".join(el.get_text(" ", strip=True).split())
        if not txt:
            continue
        low = txt.lower().strip(" :.—-")

        # Если встретили заголовок или строку «Тезисы» — включаем режим вырезания
        if el.name in ("h2", "h3", "h4", "p") and re.fullmatch(r"(?:краткие\s+)?тезис(?:ы)?(?:\s+к\s+пункту|\s+параграфа)?", low):
            skip_theses_list = True
            theses_heading_level = int(el.name[1]) if el.name.startswith("h") else 4
            continue

        if skip_theses_list:
            # Пропускаем списки и короткие строки тезисов
            if el.name in ("ul", "ol"):
                skip_theses_list = False
                continue
            if el.name in ("h1", "h2", "h3", "h4"):
                cur_level = int(el.name[1])
                if theses_heading_level is None or cur_level <= theses_heading_level or not low.startswith("тезис"):
                    skip_theses_list = False
                    theses_heading_level = None
                else:
                    continue
            else:
                # Обычный абзац после «Тезисы» (например «• 1552 г. — ...»): пропускаем
                if txt.startswith(("•", "-", "—", "*")) or len(txt) < 160:
                    continue
                skip_theses_list = False

        if el.name in ("ul", "ol"):
            # Если внутри списка явно тезисы (или он идёт без вводного текста), не добавляем
            items = [" ".join(li.get_text(" ", strip=True).split()) for li in el.find_all("li")]
            if not items:
                continue
            for it in items:
                if len(it) >= 15:
                    blocks.append(f"• {it}")
            continue

        if len(txt) < 12:
            continue
        if any(
            skip in low
            for skip in (
                "читать далее",
                "поделиться",
                "комментари",
                "подписаться",
                "все права защищены",
                "содержание",
                "политикой конфиденциальности",
                "файлов cookie",
                "согласен",
            )
        ):
            continue

        if el.name in ("h1", "h2", "h3", "h4"):
            blocks.append(f"\n<b>{txt}</b>")
        else:
            blocks.append(txt)

    return "\n".join(blocks).strip()


async def search_gdztube_books(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    author_query: Optional[str] = None,
) -> tuple[list[tuple[str, str]], bool]:
    """
    Ищет учебники на gdztube.com:
    - для географии сначала заходит на https://gdztube.com/geografiya/
    - для остальных предметов (история и др.) на /kratkij-pereskaz/{grade}-klass/ или /kratkij-pereskaz/
    Возвращает (books, is_captcha).
    """
    if subject_slug == "geografiya":
        index_urls = [
            f"{GDZTUBE_URL}/geografiya/",
            f"{GDZTUBE_URL}/kratkij-pereskaz/{grade}-klass/",
        ]
    else:
        index_urls = [
            f"{GDZTUBE_URL}/kratkij-pereskaz/{grade}-klass/",
            f"{GDZTUBE_URL}/kratkij-pereskaz/",
        ]

    keywords = SUMMARY_SUBJECT_SLUGS.get(subject_slug, (subject_slug,))
    books: list[tuple[int, str, str]] = []
    seen: set[str] = set()
    any_captcha = False

    for idx_url in index_urls:
        html, is_cap = await fetch_gdztube_html(session, idx_url)
        if is_cap:
            any_captcha = True
        if not html:
            continue

        soup = BeautifulSoup(html, "lxml")
        for a in soup.select("a[href]"):
            raw_href = (a.get("href") or "").strip()
            if not raw_href or raw_href.startswith("#"):
                continue
            full_href = urljoin(idx_url, raw_href)
            if GDZTUBE_URL not in full_href:
                continue
            low_href = full_href.lower()
            if any(bad in low_href for bad in ("/tag/", "/author/", "/page/", "policy", "privacy", "cookie")):
                continue
            # Отсекаем конкретные страницы параграфов, нам нужны страницы учебников
            if re.search(r"/paragraf-\d+", low_href):
                continue
            if full_href.rstrip("/") in (GDZTUBE_URL, f"{GDZTUBE_URL}/geografiya", f"{GDZTUBE_URL}/kratkij-pereskaz"):
                continue

            title = " ".join(a.get_text(" ", strip=True).split())
            if len(title) < 4:
                continue
            if full_href in seen:
                continue

            haystack = f"{title.lower()} {low_href}"
            score = 0
            if subject_slug == "geografiya" and "/geografiya/" in low_href:
                score += 6
            if "/kratkij-pereskaz/" in low_href:
                score += 4
            if any(kw in haystack for kw in keywords):
                score += 4
            if re.search(rf"(?:^|\D){re.escape(grade)}(?:\D|$)", haystack):
                score += 5
            if author_query and author_query.strip().lower() in haystack:
                score += 8
            if score < 5:
                continue

            seen.add(full_href)
            books.append((score, title[:70], full_href))

        if books:
            break

    books.sort(key=lambda x: (-x[0], x[1].lower()))
    return [(t, u) for _, t, u in books[:20]], any_captcha and not books


async def parse_gdztube_summary_from_book(
    session: aiohttp.ClientSession,
    book_url: str,
    grade: str,
    subject_slug: str,
    paragraph: str,
) -> tuple[Optional[str], str, bool]:
    """
    Ищет конкретный параграф на gdztube.com (поддерживает сдвоенные /paragraf-10-11/).
    Возвращает (result_url, clean_text_without_theses, is_captcha).
    """
    par_digits = re.findall(r"\d+", paragraph)
    target_num = int(par_digits[0]) if par_digits else -1

    # Если передана уже прямая ссылка на параграф
    if book_url and re.search(r"/paragraf-\d+", book_url.lower()):
        html, is_cap = await fetch_gdztube_html(session, book_url)
        if html and not is_cap:
            return book_url, _extract_gdztube_summary_no_theses(html), False
        return book_url, "", is_cap

    if not book_url or GDZTUBE_URL not in book_url:
        return None, "", False

    book_html, is_cap = await fetch_gdztube_html(session, book_url)
    if is_cap and not book_html:
        return book_url, "", True
    if not book_html:
        return book_url, "", is_cap

    soup = BeautifulSoup(book_html, "lxml")
    entries: list[tuple[str, str, int, int]] = []
    seen_urls: set[str] = set()

    for a in soup.select("a[href]"):
        raw_href = (a.get("href") or "").strip()
        if not raw_href or raw_href.startswith("#"):
            continue
        full_href = urljoin(book_url, raw_href)
        if GDZTUBE_URL not in full_href or full_href in seen_urls:
            continue
        low_href = full_href.lower()
        text = " ".join(a.get_text(" ", strip=True).split())
        haystack = f"{text.lower()} {low_href}"

        # Поддержка /paragraf-10-11/ и одиночных /paragraf-10/
        m_range = re.search(r"paragraf[-_/](\d{1,3})[-–—](\d{1,3})(?:/|$|\?)", low_href)
        if not m_range:
            m_range = re.search(r"(?:§|параграф)\s*(\d{1,3})\s*[-–—/]\s*(\d{1,3})", haystack)
        if m_range:
            s_n, e_n = int(m_range.group(1)), int(m_range.group(2))
            if 0 < s_n <= e_n <= s_n + 5:
                seen_urls.add(full_href)
                entries.append((text[:60] or f"§{s_n}-{e_n}", full_href, s_n, e_n))
                continue

        m_single = re.search(r"paragraf[-_/](\d{1,3})(?:/|$|\?)", low_href)
        if not m_single:
            m_single = re.search(r"(?:§|параграф)\s*(\d{1,3})(?!\d)", haystack)
        if m_single:
            n = int(m_single.group(1))
            if 0 < n < 300:
                seen_urls.add(full_href)
                entries.append((text[:60] or f"§{n}", full_href, n, n))

    picked = _pick_best_paragraph_url(entries, target_num) if (entries and target_num > 0) else None
    if picked:
        best_url, _ = picked
    elif target_num > 0:
        best_url = urljoin(book_url.rstrip("/") + "/", f"paragraf-{target_num}/")
    else:
        return book_url, "", is_cap

    page_html, page_cap = await fetch_gdztube_html(session, best_url)
    if not page_html:
        return best_url, "", page_cap
    txt = _extract_gdztube_summary_no_theses(page_html)
    return best_url, txt, page_cap and not bool(txt)


# -------------------- ПАРСЕР КРАТКИХ ПЕРЕСКАЗОВ (kratkoed.ru) -------------------- #
def _is_kratkoed_blocked(html: str) -> bool:
    if not html:
        return True
    low = html.lower()
    if len(html) < 400:
        return True
    markers = (
        "smartcaptcha",
        "showcaptcha",
        "g-recaptcha",
        "hcaptcha",
        "cf-turnstile",
        "challenge-platform",
        "ddos-guard",
        "подтвердите, что вы не робот",
        "проверка безопасности",
        "captcha",
    )
    if any(m in low for m in markers):
        if "kratkoe-soderzhanie" in low or "содержание" in low and len(html) > 10000:
            return False
        return True
    return False


async def fetch_kratkoed_html(session: aiohttp.ClientSession, url: str) -> tuple[Optional[str], bool]:
    html = await fetch_html(session, url)
    if html and not _is_kratkoed_blocked(html):
        return html, False

    pw_html = await fetch_html_playwright(url)
    if pw_html and not _is_kratkoed_blocked(pw_html):
        return pw_html, False

    return html or pw_html, True


def _extract_kratkoed_text(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for tag in soup.select(
        "script, style, nav, header, footer, aside, form, .ads, .banner, .menu, "
        ".comments, .comment-respond, .cookie, .cookies, .share, .social, "
        ".breadcrumbs, .toc, .table-of-contents, .related, .sidebar"
    ):
        tag.decompose()

    container = soup.select_one(
        ".entry-content, .post-content, article, .content, main, #content"
    ) or soup.body
    if not container:
        return ""

    blocks: list[str] = []
    for el in container.find_all(["h1", "h2", "h3", "h4", "p", "ul", "ol"]):
        if el.name == "p" and el.find_parent(["ul", "ol"]):
            continue
        txt = " ".join(el.get_text(" ", strip=True).split())
        if not txt:
            continue
        low = txt.lower()
        if any(
            skip in low
            for skip in (
                "читать далее",
                "поделиться",
                "комментари",
                "подписаться",
                "все права защищены",
                "политикой конфиденциальности",
                "файлов cookie",
                "навигация по параграфам",
                "похожие записи",
            )
        ):
            continue

        if el.name in ("ul", "ol"):
            items = [" ".join(li.get_text(" ", strip=True).split()) for li in el.find_all("li")]
            for it in items:
                if len(it) >= 12:
                    blocks.append(f"• {it}")
            continue

        if len(txt) < 12:
            continue

        if el.name in ("h1", "h2", "h3", "h4"):
            blocks.append(f"\n<b>{txt}</b>")
        else:
            blocks.append(txt)

    return "\n".join(blocks).strip()


async def search_kratkoed_books(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    author_query: Optional[str] = None,
) -> tuple[list[tuple[str, str]], bool]:
    keywords = SUMMARY_SUBJECT_SLUGS.get(subject_slug, (subject_slug,))
    subj_path = keywords[0]
    index_urls = [
        f"{KRATKOED_URL}/{subj_path}/{subj_path}-{grade}-klass/",
        f"{KRATKOED_URL}/{subj_path}/",
        f"{KRATKOED_URL}/",
    ]

    books: list[tuple[int, str, str]] = []
    seen: set[str] = set()
    any_blocked = False

    for idx_url in index_urls:
        html, blocked = await fetch_kratkoed_html(session, idx_url)
        if blocked:
            any_blocked = True
        if not html:
            continue

        soup = BeautifulSoup(html, "lxml")
        for a in soup.select("a[href]"):
            raw_href = (a.get("href") or "").strip()
            if not raw_href or raw_href.startswith("#"):
                continue
            full_href = urljoin(idx_url, raw_href)
            if KRATKOED_URL not in full_href:
                continue
            low_href = full_href.lower()
            if any(bad in low_href for bad in ("/tag/", "/author/", "/page/", "kratkoe-soderzhanie", "policy")):
                continue
            if full_href.rstrip("/") in (KRATKOED_URL, f"{KRATKOED_URL}/{subj_path}"):
                continue

            title = " ".join(a.get_text(" ", strip=True).split())
            if len(title) < 5 or full_href in seen:
                continue

            haystack = f"{title.lower()} {low_href}"
            score = 0
            if any(kw in haystack for kw in keywords):
                score += 5
            if re.search(rf"(?:^|\D){re.escape(grade)}(?:\D|$)", haystack):
                score += 4
            if author_query and author_query.strip().lower() in haystack:
                score += 8
            if score < 5:
                continue

            seen.add(full_href)
            books.append((score, title[:70], full_href))

        if books:
            break

    books.sort(key=lambda x: (-x[0], x[1].lower()))
    return [(t, u) for _, t, u in books[:20]], any_blocked and not books


async def parse_kratkoed_summary_from_book(
    session: aiohttp.ClientSession,
    book_url: str,
    grade: str,
    subject_slug: str,
    paragraph: str,
) -> tuple[Optional[str], str, bool]:
    par_digits = re.findall(r"\d+", paragraph)
    target_num = int(par_digits[0]) if par_digits else -1

    # Прямая ссылка на параграф
    if book_url and "kratkoe-soderzhanie" in book_url.lower():
        html, blocked = await fetch_kratkoed_html(session, book_url)
        if html and not blocked:
            return book_url, _extract_kratkoed_text(html), False
        return book_url, "", blocked

    if not book_url or KRATKOED_URL not in book_url:
        return None, "", False

    book_html, blocked = await fetch_kratkoed_html(session, book_url)
    if not book_html:
        return book_url, "", blocked

    soup = BeautifulSoup(book_html, "lxml")
    entries: list[tuple[str, str, int, int]] = []
    seen_urls: set[str] = set()

    for a in soup.select("a[href]"):
        raw_href = (a.get("href") or "").strip()
        if not raw_href or raw_href.startswith("#"):
            continue
        full_href = urljoin(book_url, raw_href)
        if KRATKOED_URL not in full_href or full_href in seen_urls:
            continue
        low_href = full_href.lower()
        text = " ".join(a.get_text(" ", strip=True).split())
        haystack = f"{text.lower()} {low_href}"

        # Поддержка диапазонов §10-11 / 10-11 / %c2%a710-11
        m_range = re.search(r"(?:%c2%a7|§|par|paragraf)?[-_]?(\d{1,3})[-–—](\d{1,3})(?:/|$|-|\?)", haystack)
        if m_range:
            s_n, e_n = int(m_range.group(1)), int(m_range.group(2))
            if 0 < s_n <= e_n <= s_n + 5 and s_n < 1900:
                seen_urls.add(full_href)
                entries.append((text[:60] or f"§{s_n}-{e_n}", full_href, s_n, e_n))
                continue

        m_single = re.search(r"(?:%c2%a7|§|paragraf)[-_\s]*(\d{1,3})(?!\d)", haystack)
        if m_single:
            n = int(m_single.group(1))
            if 0 < n < 300:
                seen_urls.add(full_href)
                entries.append((text[:60] or f"§{n}", full_href, n, n))

    picked = _pick_best_paragraph_url(entries, target_num) if (entries and target_num > 0) else None
    if not picked:
        return book_url, "", blocked

    best_url, _ = picked
    page_html, page_blocked = await fetch_kratkoed_html(session, best_url)
    if not page_html:
        return best_url, "", page_blocked
    txt = _extract_kratkoed_text(page_html)
    return best_url, txt, page_blocked and not bool(txt)



# -------------------- ПАРСЕР КРАТКИХ ПЕРЕСКАЗОВ (gdzking.ru) -------------------- #
def _clean_text_for_html_card(text: str) -> str:
    """Готовит текст пересказа к аккуратному рендеру в HTML-карточке."""
    safe = (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )
    # Возвращаем теги <b>...</b>, которые мы сами расставили для заголовков
    safe = safe.replace("&lt;b&gt;", "<b>").replace("&lt;/b&gt;", "</b>")
    return safe


async def render_summary_card_playwright(title: str, summary_text: str) -> Optional[BufferedInputFile]:
    """
    Генерирует удобную для чтения с телефона картинку-карточку из текста пересказа
    через Playwright (без внешних шаблонов и без лишних зависимостей).
    """
    if not summary_text or len(summary_text.strip()) < 20:
        return None
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        return None

    # Ограничиваем объём, чтобы картинка не получилась гигантской
    body_text = summary_text.strip()
    if len(body_text) > 4200:
        body_text = body_text[:4200].rsplit(" ", 1)[0] + "…"

    paragraphs_html = []
    for line in body_text.split("\n"):
        l = line.strip()
        if not l:
            continue
        l_safe = _clean_text_for_html_card(l)
        if l.startswith("<b>") and l.endswith("</b>"):
            paragraphs_html.append(f"<h2>{l_safe[3:-4]}</h2>")
        elif l.startswith("•"):
            paragraphs_html.append(f"<p class='bullet'>{l_safe}</p>")
        else:
            paragraphs_html.append(f"<p>{l_safe}</p>")

    html_doc = f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8" />
<style>
  body {{
    margin: 0;
    padding: 28px;
    background: #0f172a;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
    color: #e2e8f0;
  }}
  .card {{
    max-width: 760px;
    margin: 0 auto;
    background: #1e293b;
    border: 1px solid #334155;
    border-radius: 18px;
    padding: 28px 32px;
    box-shadow: 0 18px 40px rgba(0,0,0,0.45);
  }}
  h1 {{
    margin: 0 0 16px 0;
    font-size: 26px;
    line-height: 1.25;
    color: #38bdf8;
    border-bottom: 1px solid #334155;
    padding-bottom: 12px;
  }}
  h2 {{
    margin: 18px 0 8px 0;
    font-size: 20px;
    color: #f8fafc;
  }}
  p {{
    margin: 0 0 10px 0;
    font-size: 17px;
    line-height: 1.55;
    color: #cbd5e1;
  }}
  p.bullet {{
    padding-left: 14px;
    border-left: 3px solid #38bdf8;
    color: #e2e8f0;
  }}
</style>
</head>
<body>
  <div class="card">
    <h1>{_clean_text_for_html_card(title)}</h1>
    {"".join(paragraphs_html)}
  </div>
</body>
</html>"""

    browser = None
    try:
        async with SCRAPE_SEMAPHORE:
            async with async_playwright() as p:
                browser = await p.chromium.launch(
                    headless=True,
                    args=[
                        "--no-sandbox",
                        "--disable-setuid-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--no-zygote",
                    ],
                )
                context = await browser.new_context(
                    viewport={"width": 860, "height": 900},
                    device_scale_factor=2,
                    ignore_https_errors=True,
                )
                page = await context.new_page()
                await page.set_content(html_doc, wait_until="load")
                await page.wait_for_timeout(150)
                card = page.locator(".card")
                shot = await card.screenshot(type="png")
                await context.close()
                await browser.close()
                browser = None
        if not shot or len(shot) < 1000:
            return None
        digest = hashlib.md5(shot).hexdigest()[:8]
        return BufferedInputFile(shot, filename=f"{digest}_summary.png")
    except Exception as exc:
        logger.warning("Не удалось отрендерить карточку пересказа через Playwright: %s", exc)
        return None
    finally:
        if browser is not None:
            try:
                await browser.close()
            except Exception:
                pass


def _extract_gdzking_text(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for tag in soup.select(
        "script, style, nav, header, footer, aside, form, .ads, .banner, .menu, "
        ".comments, .comment-respond, .cookie, .cookies, .share, .social, "
        ".breadcrumbs, .toc, .related, .sidebar"
    ):
        tag.decompose()
    container = soup.select_one(
        ".entry-content, .post-content, article, .content, main, #content"
    ) or soup.body
    if not container:
        return ""

    blocks: list[str] = []
    for el in container.find_all(["h1", "h2", "h3", "h4", "p", "ul", "ol"]):
        if el.name == "p" and el.find_parent(["ul", "ol"]):
            continue
        txt = " ".join(el.get_text(" ", strip=True).split())
        if not txt:
            continue
        low = txt.lower()
        if any(
            skip in low
            for skip in (
                "читать далее", "поделиться", "комментари", "подписаться",
                "все права защищены", "файлов cookie", "политикой конфиденциальности",
            )
        ):
            continue
        if el.name in ("ul", "ol"):
            for li in el.find_all("li"):
                it = " ".join(li.get_text(" ", strip=True).split())
                if len(it) >= 10:
                    blocks.append(f"• {it}")
            continue
        if len(txt) < 10:
            continue
        if el.name in ("h1", "h2", "h3", "h4"):
            blocks.append(f"\n<b>{txt}</b>")
        else:
            blocks.append(txt)
    return "\n".join(blocks).strip()


async def search_gdzking_books(
    session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    author_query: Optional[str] = None,
) -> list[tuple[str, str]]:
    """Ищет учебники пересказов на gdzking.ru (приоритет географии и физики)."""
    # Известный прямой учебник по географии 7 класс Алексеев
    known_books: list[tuple[str, str]] = []
    if subject_slug == "geografiya" and str(grade) == "7":
        known_books.append((
            "География 7 класс Алексеев (пересказы)",
            f"{GDZKING_URL}/pereskazy/geography-7kl-alekseev",
        ))

    index_url = f"{GDZKING_URL}/pereskazy/"
    html = await fetch_html(session, index_url)
    if not html:
        return known_books

    subj_tokens = {
        "geografiya": ("geography", "geograf", "географ"),
        "fizika": ("physics", "fizik", "физик"),
        "istoriya": ("history", "istor", "истор"),
        "biologiya": ("biology", "biolog", "биолог"),
    }.get(subject_slug, (subject_slug,))

    soup = BeautifulSoup(html, "lxml")
    results: list[tuple[int, str, str]] = []
    seen = {u for _, u in known_books}

    for a in soup.select("a[href]"):
        raw_href = (a.get("href") or "").strip()
        if not raw_href or raw_href.startswith("#"):
            continue
        full_href = urljoin(index_url, raw_href).split("?", 1)[0]
        if GDZKING_URL not in full_href or "/pereskazy/" not in full_href:
            continue
        if "paragraph-" in full_href.lower() or full_href.rstrip("/") == f"{GDZKING_URL}/pereskazy":
            continue
        if full_href in seen:
            continue

        title = " ".join(a.get_text(" ", strip=True).split())
        haystack = f"{title.lower()} {full_href.lower()}"
        score = 0
        if any(t in haystack for t in subj_tokens):
            score += 6
        if re.search(rf"(?:^|\D){re.escape(str(grade))}(?:kl|klass|-|\D|$)", haystack):
            score += 5
        if author_query and author_query.strip().lower() in haystack:
            score += 8
        if score < 6:
            continue

        seen.add(full_href)
        results.append((score, title[:70] or full_href.split("/")[-1], full_href))

    results.sort(key=lambda x: (-x[0], x[1].lower()))
    return known_books + [(t, u) for _, t, u in results[:19]]


async def parse_gdzking_summary_from_book(
    session: aiohttp.ClientSession,
    book_url: str,
    paragraph: str,
) -> tuple[Optional[str], str]:
    """Загружает параграф пересказа с gdzking.ru (формат /paragraph-16)."""
    par_digits = re.findall(r"\d+", paragraph)
    par_num = par_digits[0] if par_digits else paragraph.strip()
    clean_book = (book_url or "").split("?", 1)[0].rstrip("/")

    # Если уже передали прямую ссылку на paragraph-XX
    if "/paragraph-" in clean_book.lower():
        target_url = clean_book
    else:
        target_url = f"{clean_book}/paragraph-{par_num}"

    html = await fetch_html(session, target_url)
    if not html:
        html = await fetch_html_playwright(target_url)
    if not html:
        return target_url, ""
    return target_url, _extract_gdzking_text(html)

# ----------------------------- TRANSLATOR ----------------------------- #
async def translate_text_auto(
    session: aiohttp.ClientSession, text: str, target_lang: Optional[str] = None
) -> tuple[str, str, str]:
    """
    Переводит текст через Google Translate API (gtx).
    Если target_lang не задан: кириллица -> en, иначе -> ru.
    Возвращает (translated_text, src_lang, dst_lang).
    """
    clean = (text or "").strip()
    if not clean:
        return "", "", ""
    if not target_lang:
        has_cyrillic = bool(re.search(r"[а-яёА-ЯЁ]", clean))
        target_lang = "en" if has_cyrillic else "ru"

    url = "https://translate.googleapis.com/translate_a/single"
    params = {
        "client": "gtx",
        "sl": "auto",
        "tl": target_lang,
        "dt": "t",
        "q": clean[:2000],
    }
    try:
        async with session.get(url, params=params, headers=HEADERS, timeout=REQUEST_TIMEOUT) as resp:
            if resp.status != 200:
                logger.warning("Translator HTTP %s", resp.status)
                return "", "", target_lang
            data = await resp.json(content_type=None)
        translated_parts = [chunk[0] for chunk in (data[0] or []) if chunk and chunk[0]]
        translated = "".join(translated_parts).strip()
        detected = str(data[2] or "auto") if len(data) > 2 else "auto"
        return translated, detected, target_lang
    except Exception as exc:
        logger.warning("Ошибка переводчика: %s", exc)
        return "", "", target_lang


def translator_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Назад к классам", callback_data="back:grades")],
        ]
    )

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
    buttons.append([InlineKeyboardButton(text="🌐 Переводчик (RU ↔ EN)", callback_data="open:translator")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def subjects_kb(grade: str | int = 7) -> InlineKeyboardMarkup:
    buttons = []
    row = []
    for name, slug in get_subjects_for_grade(grade):
        row.append(InlineKeyboardButton(text=name, callback_data=f"subj:{slug}"))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton(text="⬅️ Назад к классам", callback_data="back:grades")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def mode_kb(subject_slug: str = "") -> InlineKeyboardMarkup:
    summary_label = (
        "📝 Краткий пересказ § (gdzking)"
        if subject_slug in ("geografiya", "fizika")
        else "📝 Краткий пересказ § (kratkoed)"
    )
    rows = [
        [InlineKeyboardButton(text="📘 Упражнения и ответы (ГДЗ)", callback_data="mode:gdz")],
        [InlineKeyboardButton(text=summary_label, callback_data="mode:summary")],
    ]
    if subject_slug == "geografiya":
        rows.append([InlineKeyboardButton(text="🗺 Контурные карты (ГДЗ)", callback_data="mode:maps")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к предметам", callback_data="back:subjects")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def lookup_type_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="§ Параграф", callback_data="lookup:paragraph")],
            [InlineKeyboardButton(text="📄 Страница", callback_data="lookup:page")],
            [InlineKeyboardButton(text="🔢 Номер задания", callback_data="lookup:task")],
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
        reply_markup=subjects_kb(grade),
    )
    await call.answer()


@router.callback_query(F.data == "back:subjects")
async def back_to_subjects(call: CallbackQuery, state: FSMContext) -> None:
    data = await state.get_data()
    grade = data.get("grade", "?")
    await state.set_state(GDZState.choosing_subject)
    await call.message.edit_text(
        f"Класс: <b>{grade}</b>\nВыбери предмет:",
        reply_markup=subjects_kb(grade),
    )
    await call.answer()


async def _load_books_for_subject(
    call: CallbackQuery,
    state: FSMContext,
    http_session: aiohttp.ClientSession,
    grade: str,
    subject_slug: str,
    mode: str = "gdz",
) -> None:
    site_label = "gdzking.ru" if (mode == "summary" and subject_slug in ("geografiya", "fizika")) else ("kratkoed.ru" if mode == "summary" else "gdz.ru")
    await call.message.edit_text(f"Ищу учебники на {site_label}...")

    summary_captcha = False
    if mode == "summary":
        if subject_slug in ("geografiya", "fizika"):
            books = await search_gdzking_books(http_session, grade, subject_slug)
        else:
            books, summary_captcha = await search_kratkoed_books(http_session, grade, subject_slug)
            if not books:
                books, summary_captcha = await search_gdztube_books(http_session, grade, subject_slug)
    elif mode == "maps":
        all_geo = await search_books(http_session, grade, "geografiya")
        books = [
            b for b in all_geo
            if any(k in f"{b[0].lower()} {b[1].lower()}" for k in ("контурн", "карт", "atlas", "атлас"))
        ] or all_geo
    else:
        books = await search_books(http_session, grade, subject_slug)

    await state.update_data(subject=subject_slug, mode=mode, books=books, books_page=0)
    await state.set_state(GDZState.entering_book)

    if not books:
        cap_note = "\n⚠️ Сайт показал капчу — лучше отправь прямую ссылку на учебник или параграф." if summary_captcha else ""
        hint = "Мединский" if subject_slug == "istoriya" else ("Spotlight" if subject_slug == "english" else "Макарычев")
        await call.message.edit_text(
            f"Не удалось автоматически получить список учебников с {site_label}.{cap_note}\n\n"
            f"Напиши автора (например: <code>{hint}</code>) или отправь прямую ссылку."
        )
        return

    if mode == "maps":
        header = f"Контурные карты для <b>{grade} класса</b> (приоритет 2024+):"
    elif mode == "summary":
        header = f"Выбери учебник для <b>краткого пересказа</b> ({grade} класс):"
    elif subject_slug == "algebra":
        header = f"Учебники для <b>{grade} класса</b> (сначала Макарычев и Миндюк):"
    elif subject_slug == "english":
        header = f"Учебники для <b>{grade} класса</b> (сначала Spotlight):"
    else:
        header = f"Учебники для <b>{grade} класса</b> ({site_label}):"

    await call.message.edit_text(
        f"{header}\nВыбери кнопкой, напиши автора или пришли ссылку:",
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

    if subject_slug in SUMMARY_SUBJECT_SLUGS:
        await state.set_state(GDZState.choosing_mode)
        await call.message.edit_text(
            f"Класс: <b>{grade}</b>\nЧто тебе нужно по этому предмету?",
            reply_markup=mode_kb(subject_slug),
        )
        await call.answer()
        return

    await _load_books_for_subject(call, state, http_session, str(grade), subject_slug, mode="gdz")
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

    await _load_books_for_subject(call, state, http_session, grade, subject_slug, mode=mode)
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
    mode = str(data.get("mode", "gdz"))
    if idx < 0 or idx >= len(books):
        await call.answer("Учебник не найден", show_alert=True)
        return

    title, book_url = books[idx]
    await state.update_data(book_url=book_url, book_title=title, english_page=None)

    if mode == "summary":
        await state.update_data(lookup_type="paragraph")
        await state.set_state(GDZState.entering_task)
        await call.message.edit_text(
            f"Выбран учебник (пересказ): <b>{title}</b>\n\n"
            "Напиши номер параграфа (например: <code>5</code> или <code>15</code>):"
        )
    elif subject_slug == "english":
        await state.update_data(lookup_type="page")
        await state.set_state(GDZState.entering_page)
        await call.message.edit_text(
            f"Выбран учебник: <b>{title}</b>\n\n"
            "В Spotlight нумерация сбрасывается на каждой странице (1–10).\n"
            "Напиши <b>страницу и номер</b> (например: <code>42 3</code>) или просто <b>страницу</b>:"
        )
    elif mode == "maps":
        await state.update_data(lookup_type="page")
        await state.set_state(GDZState.entering_task)
        await call.message.edit_text(
            f"Выбраны контурные карты: <b>{title}</b>\n\n"
            "Напиши номер <b>страницы</b> (например: <code>5</code> или <code>12</code>):"
        )
    elif subject_slug in SUMMARY_SUBJECT_SLUGS:
        await state.set_state(GDZState.choosing_lookup_type)
        await call.message.edit_text(
            f"Выбран учебник: <b>{title}</b>\n\nЧто именно ищем?",
            reply_markup=lookup_type_kb(),
        )
    else:
        await state.update_data(lookup_type="task")
        await state.set_state(GDZState.entering_task)
        await call.message.edit_text(
            f"Выбран учебник: <b>{title}</b>\n\n"
            "Теперь напиши номер задания (например: <code>42</code> или <code>15</code>):"
        )
    await call.answer()


@router.callback_query(F.data.startswith("lookup:"))
async def select_lookup_type(call: CallbackQuery, state: FSMContext) -> None:
    lookup_type = call.data.split(":", 1)[1]
    await state.update_data(lookup_type=lookup_type)
    await state.set_state(GDZState.entering_task)

    prompts = {
        "paragraph": "Напиши номер <b>параграфа</b> (например: <code>15</code>):",
        "page": "Напиши номер <b>страницы</b> (например: <code>15</code>):",
        "task": "Напиши номер <b>задания</b> (например: <code>15</code>):",
    }
    await call.message.edit_text(prompts.get(lookup_type, prompts["task"]))
    await call.answer()


@router.message(GDZState.entering_book)
async def select_book_url_or_author(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    text = (message.text or "").strip()
    data = await state.get_data()
    subject_slug = str(data.get("subject", ""))
    mode = str(data.get("mode", "gdz"))

    if text.startswith(("http://", "https://")):
        await state.update_data(book_url=text, book_title=text, english_page=None)
        if mode == "summary":
            await state.update_data(lookup_type="paragraph")
            await state.set_state(GDZState.entering_task)
            await message.answer("Ссылка принята. Напиши номер параграфа:")
        elif subject_slug == "english":
            await state.update_data(lookup_type="page")
            await state.set_state(GDZState.entering_page)
            await message.answer("Ссылка принята. Напиши <b>страницу и номер</b> (например: <code>42 3</code>):")
        elif subject_slug in SUMMARY_SUBJECT_SLUGS:
            await state.set_state(GDZState.choosing_lookup_type)
            await message.answer("Ссылка принята. Что именно ищем?", reply_markup=lookup_type_kb())
        else:
            await state.update_data(lookup_type="task")
            await state.set_state(GDZState.entering_task)
            await message.answer("Ссылка принята. Теперь напиши номер задания:")
        return

    grade = str(data.get("grade", ""))
    if not grade or not subject_slug:
        await message.answer("Сессия устарела. Нажми /start")
        return

    if mode == "summary":
        if subject_slug in ("geografiya", "fizika"):
            books = await search_gdzking_books(http_session, grade, subject_slug, author_query=text)
        else:
            books, _ = await search_kratkoed_books(http_session, grade, subject_slug, author_query=text)
            if not books:
                books, _ = await search_gdztube_books(http_session, grade, subject_slug, author_query=text)
    else:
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
    book_url = str(data.get("book_url", ""))

    status_msg = await message.answer("Ищу краткий пересказ...")

    par_digits = re.findall(r"\d+", paragraph)
    par_key = par_digits[0] if par_digits else paragraph.strip()
    summary_images: list[str] = []
    is_captcha = False

    is_gdzking = (subject in ("geografiya", "fizika")) or (bool(book_url) and "gdzking" in book_url.lower())
    is_kratkoed = bool(book_url) and (KRATKOED_URL in book_url or "kratkoed" in book_url.lower())
    is_bakulin = bool(book_url) and (BAKULIN_URL in book_url or "gdzbakulin" in book_url.lower())
    use_gdztube = (not book_url) or (GDZTUBE_URL in book_url) or ("gdztube" in book_url.lower())

    if is_gdzking:
        cache_key = f"gdzking:{par_key}"
    elif is_kratkoed:
        cache_key = f"kratkoed:{par_key}"
    elif use_gdztube:
        cache_key = f"gdztube:{par_key}"
    else:
        cache_key = par_key

    cached = await get_cached_summary(grade, subject, book_url, cache_key)
    if cached and cached[0] and cached[1]:
        result_url, summary_text = cached
        source_label = "из кэша"
    elif is_gdzking:
        result_url, summary_text = await parse_gdzking_summary_from_book(
            http_session, book_url, par_key
        )
        if result_url and summary_text:
            await save_cached_summary(grade, subject, book_url, cache_key, result_url, summary_text)
        source_label = "gdzking"
    elif is_kratkoed:
        result_url, summary_text, is_captcha = await parse_kratkoed_summary_from_book(
            http_session, book_url, grade, subject, par_key
        )
        if result_url and summary_text:
            await save_cached_summary(grade, subject, book_url, cache_key, result_url, summary_text)
        source_label = "kratkoed"
    elif use_gdztube and not is_bakulin:
        result_url, summary_text, is_captcha = await parse_gdztube_summary_from_book(
            http_session, book_url, grade, subject, par_key
        )
        if result_url and summary_text:
            await save_cached_summary(grade, subject, book_url, cache_key, result_url, summary_text)
        source_label = "gdztube"
    else:
        result_url, summary_text, summary_images = await parse_bakulin_summary_from_book(
            http_session, book_url, grade, subject, par_key
        )
        if result_url and (summary_text or summary_images):
            await save_cached_summary(grade, subject, book_url, cache_key, result_url, summary_text)
        source_label = "gdzbakulin"

    header = f"<b>§{paragraph} — краткий пересказ</b>"

    # На gdzbakulin пересказ часто отдаётся картинками — отправляем их в первую очередь
    sent_any = False
    seen_hashes = set()
    for img_url in summary_images[: max(1, MAX_IMAGES)]:
        raw_photo = await download_image_raw(http_session, img_url, referer=result_url or BAKULIN_URL)
        if not raw_photo:
            continue
        file_hash = hashlib.md5(raw_photo.data).hexdigest()
        if file_hash in seen_hashes:
            continue
        seen_hashes.add(file_hash)
        try:
            if not sent_any:
                await status_msg.delete()
            safe_caption = header[:950] if not sent_any else None
            await message.answer_photo(
                photo=raw_photo,
                caption=safe_caption,
            )
            sent_any = True
        except Exception as exc:
            logger.warning("Не удалось отправить картинку пересказа %s: %s", img_url, exc)

    if sent_any:
        await message.answer("Можешь написать следующий номер параграфа или /start для смены учебника.")
        return

    if result_url and result_url.startswith("http"):
        shot = await capture_solution_playwright(result_url)
        if shot:
            await status_msg.delete()
            await message.answer_photo(photo=shot, caption=header)
            await message.answer("Можешь написать следующий номер параграфа или /start для смены учебника.")
            return

    if not summary_text:
        if is_captcha:
            await status_msg.edit_text(
                f"{header}\n\n⚠️ На gdztube.com сработала капча — автоматический доступ заблокирован. "
                "Открой ссылку выше в браузере."
            )
        else:
            await status_msg.edit_text(
                f"{header}\n\nТекст не найден — открой ссылку выше."
            )
        await message.answer("Можешь написать другой номер параграфа или /start для смены учебника.")
        return

    card_title = f"§{paragraph} — краткий пересказ"
    card_img = await render_summary_card_playwright(card_title, summary_text)
    if card_img:
        await status_msg.delete()
        await message.answer_photo(photo=card_img, caption=header)
        await message.answer("Можешь написать следующий номер параграфа или /start для смены учебника.")
        return

    await status_msg.delete()
    full_text = f"{header}\n\n{summary_text}"
    for chunk in _split_telegram_text(full_text):
        await message.answer(chunk, disable_web_page_preview=True)

    await message.answer("Можешь написать следующий номер параграфа или /start для смены учебника.")


async def _send_solution(
    message: Message,
    state: FSMContext,
    http_session: aiohttp.ClientSession,
    task_number: str,
    page_number: Optional[str] = None,
    lookup_type: str = "task",
) -> None:
    data = await state.get_data()
    grade = str(data.get("grade", ""))
    subject = str(data.get("subject", ""))
    book_url = str(data.get("book_url", ""))

    cache_key = f"{lookup_type}:p{page_number}:t{task_number}" if page_number else f"{lookup_type}:{task_number}"
    status_msg = await message.answer("Ищу решение...")

    cached = await get_cached_task(grade, subject, book_url, cache_key)
    if cached:
        result_url, images = cached
        source_label = "из кэша"
    else:
        result_url, images = await parse_task_solution(
            http_session,
            book_url,
            task_number,
            page_number=page_number,
            lookup_type=lookup_type,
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

    if page_number and task_number:
        title_part = f"Стр. {page_number}, упр. №{task_number}"
    elif lookup_type == "page":
        title_part = f"Страница {page_number or task_number}"
    elif lookup_type == "paragraph":
        title_part = f"Параграф §{task_number}"
    else:
        title_part = f"Задание №{task_number}"

    caption = f"<b>{title_part}</b> ({source_label})"
    photo_notice = (
        "ℹ️ <b>Подсказка по фото:</b>\n"
        "• <b>1-е фото</b> — главное ГДЗ\n"
        "• <b>2-е фото</b> — продолжение 1-го ГДЗ или другой год издания\n"
        "• <b>3-е и 4-е фото</b> — другие годы/варианты"
    )

    photo_file = await capture_solution_playwright(result_url)
    if photo_file:
        await status_msg.delete()
        await message.answer(photo_notice)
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
                await message.answer(photo_notice)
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
    await _send_solution(
        message, state, http_session, task_number=task_number, page_number=page_number, lookup_type="page"
    )


@router.message(GDZState.entering_task)
async def process_task_number(
    message: Message, state: FSMContext, http_session: aiohttp.ClientSession
) -> None:
    raw = (message.text or "").strip()
    if not raw or len(raw) > 40:
        await message.answer("Введи корректный номер задания, страницы или параграфа.")
        return

    data = await state.get_data()
    if data.get("mode") == "summary":
        await _send_summary(message, state, http_session, paragraph=raw)
        return

    # Определяем тип поиска: сначала из выбранной кнопки, но явный текст ("параграф"/"стр") может переопределить
    lookup_type = str(data.get("lookup_type", "task"))
    low = raw.lower()
    if any(k in low for k in ("параграф", "пар.", "§")):
        lookup_type = "paragraph"
    elif any(k in low for k in ("стр", "страница", "page")):
        lookup_type = "page"
    elif any(k in low for k in ("номер", "зад", "упр", "№")):
        lookup_type = "task"

    nums = re.findall(r"\d+", raw)
    num_val = nums[0] if nums else raw
    page_val = num_val if lookup_type == "page" else None

    await _send_solution(
        message, state, http_session, task_number=num_val, page_number=page_val, lookup_type=lookup_type
    )



@router.message(Command("translate", "tr"))
async def cmd_translate(message: Message, state: FSMContext, http_session: aiohttp.ClientSession) -> None:
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) > 1 and parts[1].strip():
        q = parts[1].strip()
        translated, src_l, dst_l = await translate_text_auto(http_session, q)
        if not translated:
            await message.answer("Не удалось перевести текст. Попробуй ещё раз.")
            return
        await message.answer(
            f"<b>Перевод ({src_l.upper()} → {dst_l.upper()}):</b>\n{translated}",
            reply_markup=translator_kb(),
        )
        return

    await state.set_state(GDZState.translating)
    await message.answer(
        "🌐 <b>Встроенный переводчик (RU ↔ EN)</b>\n"
        "Отправь текст <b>или фото с текстом</b> — распознаю и переведу автоматически (RU ↔ EN).\n"
        "Для выхода нажми кнопку ниже или /cancel.",
        reply_markup=translator_kb(),
    )


@router.callback_query(F.data == "open:translator")
async def open_translator_btn(call: CallbackQuery, state: FSMContext) -> None:
    await state.set_state(GDZState.translating)
    await call.message.edit_text(
        "🌐 <b>Встроенный переводчик (RU ↔ EN)</b>\n"
        "Отправь текст <b>или фото с текстом</b> — распознаю и переведу автоматически (RU ↔ EN).\n"
        "Для выхода нажми кнопку ниже или /cancel.",
        reply_markup=translator_kb(),
    )
    await call.answer()



async def ocr_image_bytes(session: aiohttp.ClientSession, image_bytes: bytes) -> str:
    """Извлекает текст с изображения через бесплатный публичный OCR.space API (helloworld)."""
    try:
        form = aiohttp.FormData()
        form.add_field("apikey", os.getenv("OCR_API_KEY", "helloworld"))
        form.add_field("language", "eng")
        form.add_field("isOverlayRequired", "false")
        form.add_field("file", image_bytes, filename="photo.jpg", content_type="image/jpeg")
        async with session.post("https://api.ocr.space/parse/image", data=form, timeout=REQUEST_TIMEOUT) as resp:
            if resp.status != 200:
                return ""
            data = await resp.json(content_type=None)
        parsed = data.get("ParsedResults") or []
        if not parsed:
            return ""
        return (parsed[0].get("ParsedText") or "").strip()
    except Exception as exc:
        logger.warning("Ошибка OCR: %s", exc)
        return ""


@router.message(GDZState.translating, F.photo)
async def process_translation_photo(
    message: Message, bot: Bot, http_session: aiohttp.ClientSession
) -> None:
    status = await message.answer("🔍 Распознаю текст с фото и перевожу...")
    try:
        photo = message.photo[-1]
        file_info = await bot.get_file(photo.file_id)
        buf = await bot.download_file(file_info.file_path)
        image_bytes = buf.read()
    except Exception as exc:
        logger.warning("Не удалось скачать фото для перевода: %s", exc)
        await status.edit_text("Не удалось загрузить фото. Попробуй отправить ещё раз.")
        return

    extracted = await ocr_image_bytes(http_session, image_bytes)
    if not extracted:
        await status.edit_text("Не удалось распознать текст на фото. Попробуй сделать снимок чётче или ближе.")
        return

    translated, src_l, dst_l = await translate_text_auto(http_session, extracted)
    if not translated:
        await status.edit_text(f"<b>Распознанный текст:</b>\n{extracted}\n\nНе удалось перевести.")
        return

    await status.delete()
    await message.answer(
        f"<b>Распознанный текст:</b>\n{extracted[:1200]}\n\n"
        f"<b>Перевод ({src_l.upper()} → {dst_l.upper()}):</b>\n{translated[:2200]}",
        reply_markup=translator_kb(),
    )

@router.message(GDZState.translating)
async def process_translation_text(message: Message, http_session: aiohttp.ClientSession) -> None:
    text = (message.text or "").strip()
    if not text:
        await message.answer("Отправь текст для перевода.")
        return
    translated, src_l, dst_l = await translate_text_auto(http_session, text)
    if not translated:
        await message.answer("Не удалось перевести. Попробуй позже или перефразируй.")
        return
    await message.answer(
        f"<b>Перевод ({src_l.upper()} → {dst_l.upper()}):</b>\n{translated}",
        reply_markup=translator_kb(),
    )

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
