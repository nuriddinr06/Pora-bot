import asyncio
import logging
import os
import re
import sqlite3
import tempfile
from collections import defaultdict, deque
from pathlib import Path
from typing import Optional

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

from config import load_settings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("pora-bot-v2-ai")

# =====================================================================
# KONFIGURATSIYA
# =====================================================================
settings = load_settings(fallback_channel_id=-1005926489403)

BOT_TOKEN = settings.bot_token
TARGET_CHANNEL_ID = settings.target_channel_id
ADMIN_IDS = {
    int(x.strip())
    for x in os.environ.get("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
}

GEMINI_API_KEY = settings.gemini_api_key
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash").strip()

DB_PATH = Path(os.environ.get("DB_PATH", "/tmp/pora_bot.db"))
WORK_DIR = Path(os.environ.get("WORK_DIR", "/tmp/pora_work"))
READY_DIR = WORK_DIR / "ready_juz"
PARTS_DIR = WORK_DIR / "parts"
RESET_ON_START = os.environ.get("RESET_ON_START", "0") == "1"
START_NEXT_JUZ = int(os.environ.get("START_NEXT_JUZ", "16"))

AUDIO_BITRATE = os.environ.get("AUDIO_BITRATE", "64k")
DOWNLOAD_CONCURRENCY = int(os.environ.get("DOWNLOAD_CONCURRENCY", "4"))

WORK_DIR.mkdir(parents=True, exist_ok=True)
READY_DIR.mkdir(parents=True, exist_ok=True)
PARTS_DIR.mkdir(parents=True, exist_ok=True)

# =====================================================================
# SQLITE (WAL + SERIALIZED LOCK)
# =====================================================================
db_lock = asyncio.Lock()
publish_lock = asyncio.Lock()
merge_queue: asyncio.Queue[int] = asyncio.Queue()

# Har bir admin uchun qisqa suhbat tarixi (oxirgi 10 ta xabar)
chat_history: dict[int, deque[dict[str, str]]] = defaultdict(lambda: deque(maxlen=10))


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=30000;")
    return conn


def init_db() -> None:
    conn = get_db()
    try:
        if RESET_ON_START:
            conn.execute("DROP TABLE IF EXISTS segments;")
            conn.execute("DROP TABLE IF EXISTS merged_juz;")
            conn.execute("DROP TABLE IF EXISTS publish_state;")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS segments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                juz INTEGER NOT NULL,
                part_index INTEGER NOT NULL,
                file_id TEXT NOT NULL,
                file_unique_id TEXT UNIQUE,
                title TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS merged_juz (
                juz INTEGER PRIMARY KEY,
                file_path TEXT NOT NULL,
                caption TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'ready', -- 'ready' | 'sent' | 'error'
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS publish_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_juz INTEGER NOT NULL
            );
            """
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO publish_state (id, next_juz) VALUES (1, ?);
            """,
            (START_NEXT_JUZ,),
        )
        conn.commit()
    finally:
        conn.close()


def get_next_juz() -> int:
    conn = get_db()
    try:
        row = conn.execute("SELECT next_juz FROM publish_state WHERE id = 1").fetchone()
        return int(row[0]) if row else START_NEXT_JUZ
    finally:
        conn.close()


def set_next_juz(juz: int) -> None:
    conn = get_db()
    try:
        conn.execute("UPDATE publish_state SET next_juz = ? WHERE id = 1", (juz,))
        conn.commit()
    finally:
        conn.close()


def build_bot_context_snapshot() -> str:
    """AI javob berishi uchun bazadagi real jarayon holatini yig'adi."""
    conn = get_db()
    try:
        next_juz = get_next_juz()
        ready_rows = [
            r[0] for r in conn.execute(
                "SELECT juz FROM merged_juz WHERE status = 'ready' ORDER BY juz ASC"
            ).fetchall()
        ]
        sent_rows = [
            r[0] for r in conn.execute(
                "SELECT juz FROM merged_juz WHERE status = 'sent' ORDER BY juz ASC"
            ).fetchall()
        ]
        error_rows = [
            (r[0], r[1]) for r in conn.execute(
                "SELECT juz, caption FROM merged_juz WHERE status = 'error' ORDER BY juz ASC"
            ).fetchall()
        ]
        seg_summary = conn.execute(
            "SELECT juz, COUNT(*) FROM segments GROUP BY juz ORDER BY juz ASC"
        ).fetchall()
    finally:
        conn.close()

    seg_text = ", ".join(f"{j}-pora:{c}" for j, c in seg_summary) or "yo'q"
    err_text = "; ".join(f"{j}-pora ({err})" for j, err in error_rows) or "yo'q"

    return (
        f"next_juz={next_juz}, "
        f"merge_queue_size={merge_queue.qsize()}, "
        f"ready_juz={ready_rows or []}, "
        f"sent_juz_recorded={sent_rows or []}, "
        f"error_juz={err_text}, "
        f"segments_by_juz={seg_text}, "
        f"reset_on_start={int(RESET_ON_START)}, "
        f"audio_bitrate={AUDIO_BITRATE}"
    )


# =====================================================================
# SUN'IY INTELLEKT (GEMINI API)
# =====================================================================
async def ask_ai_assistant(user_id: int, question: str) -> str:
    if not GEMINI_API_KEY:
        return (
            "AI savol-javob moduli yoqilmagan: Render Environment bo‘limiga "
            "<code>GEMINI_API_KEY</code> qo‘shing."
        )

    snapshot = build_bot_context_snapshot()
    history = chat_history[user_id]

    system_instruction = (
        "Siz Pora-bot (Madina Mushaf audio birlashtiruvchi Telegram bot) ichidagi "
        "texnik yordamchi AI siz. Javoblarni qisqa, aniq va o‘zbek tilida bering. "
        "Qat'iy tartib qoidasi: merged_juz jadvalida 'ready' poralar faqat next_juz "
        "tartibida kanalga chiqadi. Foydalanuvchi savollariga quyidagi real holatga "
        f"tayangan holda javob bering:\nREAL_STATE: {snapshot}"
    )

    contents = []
    for item in history:
        contents.append({"role": item["role"], "parts": [{"text": item["text"]}]})
    contents.append({"role": "user", "parts": [{"text": question}]})

    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    payload = {
        "system_instruction": {"parts": [{"text": system_instruction}]},
        "contents": contents,
        "generationConfig": {
            "temperature": 0.3,
            "maxOutputTokens": 900,
        },
    }

    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        async with http.post(url, json=payload) as resp:
            data = await resp.json()
            if resp.status != 200:
                err_msg = data.get("error", {}).get("message", str(data))
                logger.error("Gemini API error (%s): %s", resp.status, err_msg)
                return f"AI xatosi ({resp.status}): {err_msg[:300]}"

    candidates = data.get("candidates") or []
    parts = (candidates[0].get("content") or {}).get("parts") if candidates else None
    answer = "\n".join(p.get("text", "") for p in (parts or []) if p.get("text")).strip()
    if not answer:
        return "AI javob qaytarmadi, savolni biroz boshqacha yozib ko‘ring."

    history.append({"role": "user", "text": question})
    history.append({"role": "model", "text": answer})
    return answer


async def send_long_text(message: Message, text: str) -> None:
    chunk_size = 3800
    for i in range(0, len(text), chunk_size):
        await message.answer(text[i : i + chunk_size])


# =====================================================================
# FFMPEG YORDAMCHI FUNKSIYALAR
# =====================================================================
async def run_cmd(*args: str) -> None:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({' '.join(args)}): {stderr.decode(errors='ignore')[-500:]}"
        )


async def normalize_and_concat(input_paths: list[Path], output_path: Path) -> None:
    normalized_files: list[Path] = []
    with tempfile.TemporaryDirectory(dir=WORK_DIR) as tmp_str:
        tmp_dir = Path(tmp_str)
        for idx, src in enumerate(input_paths):
            dst = tmp_dir / f"norm_{idx:04d}.mp3"
            await run_cmd(
                "ffmpeg",
                "-y",
                "-i",
                str(src),
                "-ac",
                "1",
                "-ar",
                "44100",
                "-b:a",
                AUDIO_BITRATE,
                "-f",
                "mp3",
                str(dst),
            )
            normalized_files.append(dst)

        concat_list = tmp_dir / "concat.txt"
        concat_list.write_text(
            "\n".join(f"file '{p.as_posix()}'" for p in normalized_files),
            encoding="utf-8",
        )

        await run_cmd(
            "ffmpeg",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(concat_list),
            "-c",
            "copy",
            str(output_path),
        )


# =====================================================================
# TELEGRAM YUBORISH (RETRY + FLOODWAIT)
# =====================================================================
async def send_audio_with_retry(
    bot: Bot,
    chat_id: int,
    file_path: Path,
    caption: str,
    title: str,
    max_attempts: int = 5,
) -> None:
    for attempt in range(1, max_attempts + 1):
        try:
            audio = FSInputFile(file_path, filename=file_path.name)
            await bot.send_audio(
                chat_id=chat_id,
                audio=audio,
                caption=caption,
                title=title,
                request_timeout=300,
            )
            return
        except TelegramRetryAfter as e:
            wait_s = int(e.retry_after) + 2
            logger.warning("FloodWait %ss on juz=%s, retrying...", wait_s, title)
            await asyncio.sleep(wait_s)
        except Exception as e:
            if attempt == max_attempts:
                raise
            wait_s = min(30, 2**attempt)
            logger.warning("Send failed (attempt %s/%s): %s", attempt, max_attempts, e)
            await asyncio.sleep(wait_s)


# =====================================================================
# TARTIBLI CHIQARISH (STRICT ORDERED RELEASE)
# =====================================================================
async def flush_ready_juz_in_order(bot: Bot) -> None:
    async with publish_lock:
        while True:
            async with db_lock:
                conn = get_db()
                try:
                    next_juz = get_next_juz()
                    row = conn.execute(
                        "SELECT file_path, caption, status FROM merged_juz WHERE juz = ?",
                        (next_juz,),
                    ).fetchone()
                finally:
                    conn.close()

            if not row:
                break

            file_path_str, caption, status = row
            if status == "sent":
                set_next_juz(next_juz + 1)
                continue

            if status != "ready":
                break

            file_path = Path(file_path_str)
            if not file_path.exists():
                logger.error("Ready file missing for juz=%s: %s", next_juz, file_path)
                break

            await send_audio_with_retry(
                bot=bot,
                chat_id=TARGET_CHANNEL_ID,
                file_path=file_path,
                caption=caption,
                title=f"{next_juz}-pora",
            )

            async with db_lock:
                conn = get_db()
                try:
                    conn.execute(
                        "UPDATE merged_juz SET status = 'sent', updated_at = CURRENT_TIMESTAMP WHERE juz = ?",
                        (next_juz,),
                    )
                    conn.execute(
                        "UPDATE publish_state SET next_juz = ? WHERE id = 1",
                        (next_juz + 1,),
                    )
                    conn.commit()
                finally:
                    conn.close()

            file_path.unlink(missing_ok=True)
            logger.info("PUBLISHED IN ORDER: juz=%s", next_juz)


# =====================================================================
# MERGE WORKER
# =====================================================================
async def download_segment(
    bot: Bot,
    sem: asyncio.Semaphore,
    file_id: str,
    dest: Path,
    max_attempts: int = 4,
) -> None:
    async with sem:
        for attempt in range(1, max_attempts + 1):
            try:
                tg_file = await bot.get_file(file_id)
                await bot.download_file(tg_file.file_path, destination=dest)
                return
            except Exception:
                if attempt == max_attempts:
                    raise
                await asyncio.sleep(2**attempt)


async def process_juz_merge(bot: Bot, juz: int) -> None:
    async with db_lock:
        conn = get_db()
        try:
            rows = conn.execute(
                """
                SELECT id, part_index, file_id, title
                FROM segments
                WHERE juz = ?
                ORDER BY part_index ASC, id ASC
                """,
                (juz,),
            ).fetchall()
        finally:
            conn.close()

    if not rows:
        return

    sem = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
    juz_parts_dir = PARTS_DIR / f"juz_{juz:02d}"
    juz_parts_dir.mkdir(parents=True, exist_ok=True)

    downloaded: list[Path] = []
    for idx, (_, _, file_id, _) in enumerate(rows):
        part_path = juz_parts_dir / f"part_{idx:03d}.mp3"
        await download_segment(bot, sem, file_id, part_path)
        downloaded.append(part_path)

    output_path = READY_DIR / f"juz_{juz:02d}.mp3"
    caption = f"{juz}-pora (Madina Mushaf, {len(downloaded)} ta qism birlashtirildi)"

    await normalize_and_concat(downloaded, output_path)

    async with db_lock:
        conn = get_db()
        try:
            conn.execute(
                """
                INSERT INTO merged_juz (juz, file_path, caption, status, updated_at)
                VALUES (?, ?, ?, 'ready', CURRENT_TIMESTAMP)
                ON CONFLICT(juz) DO UPDATE SET
                    file_path = excluded.file_path,
                    caption = excluded.caption,
                    status = CASE WHEN merged_juz.status = 'sent' THEN 'sent' ELSE 'ready' END,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (juz, str(output_path), caption),
            )
            conn.commit()
        finally:
            conn.close()

    for p in downloaded:
        p.unlink(missing_ok=True)

    logger.info("MERGED & READY: juz=%s (waiting for strict order)", juz)
    await flush_ready_juz_in_order(bot)


async def merge_worker(bot: Bot) -> None:
    logger.info("merge_worker started")
    while True:
        juz = await merge_queue.get()
        try:
            logger.info("MERGE START juz=%s queue_left=%s", juz, merge_queue.qsize())
            await process_juz_merge(bot, juz)
        except Exception as e:
            logger.exception("MERGE FAILED juz=%s: %s", juz, e)
            async with db_lock:
                conn = get_db()
                try:
                    conn.execute(
                        """
                        INSERT INTO merged_juz (juz, file_path, caption, status, updated_at)
                        VALUES (?, '', ?, 'error', CURRENT_TIMESTAMP)
                        ON CONFLICT(juz) DO UPDATE SET
                            status = CASE WHEN merged_juz.status = 'sent' THEN 'sent' ELSE 'error' END,
                            updated_at = CURRENT_TIMESTAMP
                        """,
                        (juz, str(e)[:300]),
                    )
                    conn.commit()
                finally:
                    conn.close()
        finally:
            merge_queue.task_done()


# =====================================================================
# HANDLERS
# =====================================================================
router = Router()


def is_admin(user_id: Optional[int]) -> bool:
    return bool(user_id and (not ADMIN_IDS or user_id in ADMIN_IDS))


def parse_juz_from_text(text: str) -> Optional[int]:
    m = re.search(r"\b([1-9]|[12][0-9]|30)\s*[-–]?\s*(?:pora|juz)", text, re.IGNORECASE)
    return int(m.group(1)) if m else None


@router.message(Command("status"))
async def cmd_status(message: Message) -> None:
    if not is_admin(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    next_juz = get_next_juz()

    conn = get_db()
    try:
        if len(parts) >= 2 and parts[1].isdigit():
            juz = int(parts[1])
            seg_count = conn.execute(
                "SELECT COUNT(*) FROM segments WHERE juz = ?", (juz,)
            ).fetchone()[0]
            merged = conn.execute(
                "SELECT status, updated_at FROM merged_juz WHERE juz = ?", (juz,)
            ).fetchone()
            status_str = merged[0] if merged else "none"
            await message.answer(
                f"<b>{juz}-pora holati:</b>\n"
                f"• Segmentlar: <code>{seg_count}</code>\n"
                f"• Merge holati: <code>{status_str}</code>\n"
                f"• Hozirgi navbat (next_juz): <code>{next_juz}</code>"
            )
        else:
            ready_rows = [
                str(r[0])
                for r in conn.execute(
                    "SELECT juz FROM merged_juz WHERE status = 'ready' ORDER BY juz ASC"
                ).fetchall()
            ] or ["yo'q"]
            await message.answer(
                f"<b>Umumiy tartib:</b>\n"
                f"• Keyingi pora: <code>{next_juz}</code>\n"
                f"• Tayyor kutayotganlar: <code>{', '.join(ready_rows)}</code>\n"
                f"• Merge queue: <code>{merge_queue.qsize()}</code>"
            )
    finally:
        conn.close()


@router.message(Command("set_next"))
async def cmd_set_next(message: Message) -> None:
    if not is_admin(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Foydalanish: <code>/set_next 16</code>")
        return
    juz = int(parts[1])
    set_next_juz(juz)
    await message.answer(f"Keyingi pora <code>{juz}</code> qilib o‘rnatildi.")
    await flush_ready_juz_in_order(message.bot)


@router.message(Command("merge"))
async def cmd_merge(message: Message) -> None:
    if not is_admin(message.from_user.id if message.from_user else None):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Foydalanish: <code>/merge 16</code>")
        return
    juz = int(parts[1])
    await merge_queue.put(juz)
    await message.answer(f"<code>{juz}</code>-pora merge navbatiga qo‘shildi.")


@router.message(Command("ask"))
async def cmd_ask(message: Message) -> None:
    user_id = message.from_user.id if message.from_user else 0
    if not is_admin(user_id):
        return
    question = (message.text or "").partition(" ")[2].strip()
    if not question:
        await message.answer("Savol yozing: <code>/ask 16-pora nima uchun kutyapti?</code>")
        return
    await message.bot.send_chat_action(message.chat.id, "typing")
    answer = await ask_ai_assistant(user_id, question)
    await send_long_text(message, answer)


@router.message(F.audio | F.document)
async def handle_audio(message: Message) -> None:
    if not is_admin(message.from_user.id if message.from_user else None):
        return

    audio = message.audio or message.document
    if not audio:
        return

    caption_or_name = f"{message.caption or ''} {getattr(audio, 'file_name', '') or ''}"
    juz = parse_juz_from_text(caption_or_name)
    if juz is None:
        return

    file_unique_id = getattr(audio, "file_unique_id", None)
    file_id = audio.file_id

    async with db_lock:
        conn = get_db()
        try:
            current_max = conn.execute(
                "SELECT COALESCE(MAX(part_index), 0) FROM segments WHERE juz = ?",
                (juz,),
            ).fetchone()[0]
            conn.execute(
                """
                INSERT OR IGNORE INTO segments (juz, part_index, file_id, file_unique_id, title)
                VALUES (?, ?, ?, ?, ?)
                """,
                (juz, current_max + 1, file_id, file_unique_id, caption_or_name[:200]),
            )
            conn.commit()
        finally:
            conn.close()


@router.message(F.text & ~F.command)
async def handle_ai_chat(message: Message) -> None:
    """Buyruq bo'lmagan matnli savollarga bevosita AI javob beradi."""
    user_id = message.from_user.id if message.from_user else 0
    if not is_admin(user_id):
        return
    text = (message.text or "").strip()
    if not text:
        return
    await message.bot.send_chat_action(message.chat.id, "typing")
    answer = await ask_ai_assistant(user_id, text)
    await send_long_text(message, answer)


# =====================================================================
# MAIN
# =====================================================================
async def main() -> None:
    init_db()
    session = AiohttpSession(timeout=300)
    bot = Bot(token=BOT_TOKEN, session=session, parse_mode=ParseMode.HTML)
    dp = Dispatcher()
    dp.include_router(router)

    worker_task = asyncio.create_task(merge_worker(bot))
    await flush_ready_juz_in_order(bot)

    try:
        logger.info("Polling started (next_juz=%s, ai_model=%s)", get_next_juz(), GEMINI_MODEL)
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        worker_task.cancel()
        await session.close()


if __name__ == "__main__":
    asyncio.run(main())
