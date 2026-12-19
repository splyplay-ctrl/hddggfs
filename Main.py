import asyncio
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("gdz_bot")

# Базовый источник (можно заменить на любой другой сайт ГДЗ)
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


async def search_books(
    session: aiohttp.ClientSession, grade: str, subject_slug: str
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
        if len(title) < 4:
            continue
        full_url = urljoin(BASE_URL, href)
        if full_url in seen:
            continue
        seen.add(full_url)
        books.append((title[:60], full_url))
        if len(books) >= 12:
            break

    return books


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
    images: list[str] = []
    seen_imgs = set()

    for img in task_soup.select("img"):
        src = img.get("src") or img.get("data-src") or ""
        if not src:
            continue
        full_src = urljoin(BASE_URL, src)
        lower_src = full_src.lower()
        if any(
            bad in lower_src
            for bad in ("logo", "icon", "avatar", "banner", "counter", "favicon", ".svg")
        ):
            continue
        if any(ext in lower_src for ext in (".png", ".jpg", ".jpeg", ".webp")):
            if full_src not in seen_imgs:
                seen_imgs.add(full_src)
                images.append(full_src)

    return task_url, images[:5]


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


def books_kb(books: list[tuple[str, str]]) -> InlineKeyboardMarkup:
    buttons = [
        [InlineKeyboardButton(text=title, callback_data=f"book:{idx}")]
        for idx, (title, _) in enumerate(books)
    ]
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
    await state.update_data(subject=subject_slug, books=books)

    if not books:
        await state.set_state(GDZState.entering_book)
        await call.message.edit_text(
            "Не удалось автоматически получить список учебников (возможно, сайт изменил разметку или включил защиту).\n\n"
            f"Отправь прямую ссылку на учебник с <b>{BASE_URL}</b> или нажми /start для другого предмета."
        )
        await call.answer()
        return

    await state.set_state(GDZState.entering_book)
    await call.message.edit_text(
        f"Найдено учебников для <b>{grade} класса</b>.\nВыбери нужный (или просто пришли ссылку на учебник):",
        reply_markup=books_kb(books),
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
async def select_book_url(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    if not text.startswith(("http://", "https://")):
        await message.answer(
            "Пожалуйста, выбери учебник кнопкой выше или отправь корректную ссылку (http/https)."
        )
        return
    await state.update_data(book_url=text, book_title=text)
    await state.set_state(GDZState.entering_task)
    await message.answer("Ссылка принята. Теперь напиши номер задания:")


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

    if images:
        await status_msg.delete()
        for i, img_url in enumerate(images):
            try:
                await message.answer_photo(
                    photo=img_url,
                    caption=caption if i == 0 else None,
                )
            except Exception as exc:
                logger.warning("Не удалось отправить фото %s: %s", img_url, exc)
                if i == 0:
                    await message.answer(f"{caption}\nКартинка: {img_url}")
    else:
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
