import asyncio
import logging
import os
import re
import sqlite3
import tempfile
from collections import defaultdict, deque
from pathlib import Path

import aiohttp
from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramConflictError, TelegramRetryAfter, TelegramUnauthorizedError
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("pora-bot")


def env_str(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def env_int(name: str, default: int) -> int:
    raw = env_str(name, "")
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


BOT_TOKEN = env_str("BOT_TOKEN", "")
TARGET_CHANNEL_ID = env_int("TARGET_CHANNEL_ID", -1005926489403)
ADMIN_IDS = {
    int(x.strip())
    for x in env_str("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
}
GEMINI_API_KEY = env_str("GEMINI_API_KEY", "")
GEMINI_MODEL = env_str("GEMINI_MODEL", "gemini-2.5-flash")

DB_PATH = Path(env_str("DB_PATH", "/tmp/pora_bot.db"))
WORK_DIR = Path(env_str("WORK_DIR", "/tmp/pora_work"))
READY_DIR = WORK_DIR / "ready_juz"
PARTS_DIR = WORK_DIR / "parts"

RESET_ON_START = env_str("RESET_ON_START", "0") == "1"
START_NEXT_JUZ = env_int("START_NEXT_JUZ", 16)
AUDIO_BITRATE = env_str("AUDIO_BITRATE", "64k")
DOWNLOAD_CONCURRENCY = max(1, env_int("DOWNLOAD_CONCURRENCY", 4))
PORT = env_int("PORT", 10000)

for directory in (WORK_DIR, READY_DIR, PARTS_DIR):
    directory.mkdir(parents=True, exist_ok=True)

db_lock = asyncio.Lock()
publish_lock = asyncio.Lock()
merge_queue: asyncio.Queue[int] = asyncio.Queue()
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
            conn.executescript(
                """
                DROP TABLE IF EXISTS segments;
                DROP TABLE IF EXISTS merged_juz;
                DROP TABLE IF EXISTS publish_state;
                """
            )
        conn.executescript(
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
            CREATE TABLE IF NOT EXISTS merged_juz (
                juz INTEGER PRIMARY KEY,
                file_path TEXT NOT NULL,
                caption TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'ready',
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS publish_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_juz INTEGER NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO publish_state (id, next_juz) VALUES (1, ?);",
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


def build_state_snapshot() -> str:
    conn = get_db()
    try:
        next_juz = get_next_juz()
        ready = [r[0] for r in conn.execute("SELECT juz FROM merged_juz WHERE status='ready' ORDER BY juz")]
        sent = [r[0] for r in conn.execute("SELECT juz FROM merged_juz WHERE status='sent' ORDER BY juz")]
        errs = [
            f"{j}({e})"
            for j, e in conn.execute("SELECT juz, caption FROM merged_juz WHERE status='error' ORDER BY juz")
        ]
        segs = [f"{j}:{c}" for j, c in conn.execute("SELECT juz, COUNT(*) FROM segments GROUP BY juz ORDER BY juz")]
    finally:
        conn.close()
    return (
        f"next_juz={next_juz}, queue={merge_queue.qsize()}, "
        f"ready={ready}, sent={sent}, errors={errs or 'none'}, segs={segs or 'none'}"
    )


async def ask_ai(user_id: int, question: str) -> str:
    if not GEMINI_API_KEY:
        return "GEMINI_API_KEY kiritilmagan."
    hist = chat_history[user_id]
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    payload = {
        "system_instruction": {
            "parts": [{"text": f"Qisqa va aniq o'zbekcha javob bering. REAL_STATE: {build_state_snapshot()}"}]
        },
        "contents": [
            {"role": item["role"], "parts": [{"text": item["text"]}]} for item in hist
        ]
        + [{"role": "user", "parts": [{"text": question}]}],
        "generationConfig": {"temperature": 0.3, "maxOutputTokens": 900},
    }
    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        async with http.post(url, json=payload) as resp:
            data = await resp.json()
            if resp.status != 200:
                return f"AI xatosi ({resp.status}): {str(data.get('error', data))[:250]}"
    parts = ((data.get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
    answer = "\n".join(p.get("text", "") for p in parts if p.get("text")).strip() or "Javob qaytmadi."
    hist.append({"role": "user", "text": question})
    hist.append({"role": "model", "text": answer})
    return answer


async def send_long(message: Message, text: str) -> None:
    for i in range(0, len(text), 3800):
        await message.answer(text[i : i + 3800])


async def run_cmd(*args: str) -> None:
    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(stderr.decode(errors="ignore")[-400:])


async def normalize_and_concat(inputs: list[Path], output_path: Path) -> None:
    with tempfile.TemporaryDirectory(dir=WORK_DIR) as tmp:
        tmp_dir = Path(tmp)
        norm_files: list[Path] = []
        for i, src in enumerate(inputs):
            dst = tmp_dir / f"n_{i:04d}.mp3"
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
            norm_files.append(dst)
        concat_list = tmp_dir / "concat.txt"
        concat_list.write_text(
            "\n".join(f"file '{p.as_posix()}'" for p in norm_files),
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


async def send_audio_retry(bot: Bot, file_path: Path, caption: str, title: str) -> None:
    for attempt in range(1, 6):
        try:
            await bot.send_audio(
                chat_id=TARGET_CHANNEL_ID,
                audio=FSInputFile(file_path, filename=file_path.name),
                caption=caption,
                title=title,
                request_timeout=300,
            )
            return
        except TelegramRetryAfter as exc:
            await asyncio.sleep(int(exc.retry_after) + 2)
        except Exception:
            if attempt == 5:
                raise
            await asyncio.sleep(min(30, 2**attempt))


async def flush_ready(bot: Bot) -> None:
    async with publish_lock:
        while True:
            async with db_lock:
                conn = get_db()
                try:
                    next_juz = get_next_juz()
                    row = conn.execute(
                        "SELECT file_path, caption, status FROM merged_juz WHERE juz=?",
                        (next_juz,),
                    ).fetchone()
                finally:
                    conn.close()
            if not row:
                break
            path_str, caption, status = row
            if status == "sent":
                set_next_juz(next_juz + 1)
                continue
            if status != "ready":
                break
            path = Path(path_str)
            if not path.exists():
                break
            await send_audio_retry(bot, path, caption, f"{next_juz}-pora")
            async with db_lock:
                conn = get_db()
                try:
                    conn.execute(
                        "UPDATE merged_juz SET status='sent', updated_at=CURRENT_TIMESTAMP WHERE juz=?",
                        (next_juz,),
                    )
                    conn.execute(
                        "UPDATE publish_state SET next_juz=? WHERE id=1",
                        (next_juz + 1,),
                    )
                    conn.commit()
                finally:
                    conn.close()
            path.unlink(missing_ok=True)


async def process_merge(bot: Bot, juz: int) -> None:
    async with db_lock:
        conn = get_db()
        try:
            rows = conn.execute(
                "SELECT file_id FROM segments WHERE juz=? ORDER BY part_index, id",
                (juz,),
            ).fetchall()
        finally:
            conn.close()
    if not rows:
        return

    sem = asyncio.Semaphore(DOWNLOAD_CONCURRENCY)
    parts_dir = PARTS_DIR / f"juz_{juz:02d}"
    parts_dir.mkdir(parents=True, exist_ok=True)

    async def download_part(idx: int, file_id: str) -> Path:
        dest = parts_dir / f"part_{idx:03d}.mp3"
        async with sem:
            for attempt in range(1, 5):
                try:
                    tg_file = await bot.get_file(file_id)
                    await bot.download_file(tg_file.file_path, destination=dest)
                    return dest
                except Exception:
                    if attempt == 4:
                        raise
                    await asyncio.sleep(2**attempt)
        return dest

    files = await asyncio.gather(*(download_part(i, fid) for i, (fid,) in enumerate(rows)))
    out = READY_DIR / f"juz_{juz:02d}.mp3"
    await normalize_and_concat(list(files), out)
    caption = f"{juz}-pora (Madina Mushaf, {len(files)} ta qism)"

    async with db_lock:
        conn = get_db()
        try:
            conn.execute(
                """
                INSERT INTO merged_juz (juz, file_path, caption, status, updated_at)
                VALUES (?, ?, ?, 'ready', CURRENT_TIMESTAMP)
                ON CONFLICT(juz) DO UPDATE SET
                    file_path=excluded.file_path,
                    caption=excluded.caption,
                    status=CASE WHEN merged_juz.status='sent' THEN 'sent' ELSE 'ready' END,
                    updated_at=CURRENT_TIMESTAMP
                """,
                (juz, str(out), caption),
            )
            conn.commit()
        finally:
            conn.close()

    for p in files:
        p.unlink(missing_ok=True)
    await flush_ready(bot)


async def merge_worker(bot: Bot) -> None:
    while True:
        juz = await merge_queue.get()
        try:
            await process_merge(bot, juz)
        except Exception as exc:
            logger.exception("MERGE FAILED juz=%s: %s", juz, exc)
            async with db_lock:
                conn = get_db()
                try:
                    conn.execute(
                        """
                        INSERT INTO merged_juz (juz, file_path, caption, status, updated_at)
                        VALUES (?, '', ?, 'error', CURRENT_TIMESTAMP)
                        ON CONFLICT(juz) DO UPDATE SET
                            caption=excluded.caption,
                            status=CASE WHEN merged_juz.status='sent' THEN 'sent' ELSE 'error' END,
                            updated_at=CURRENT_TIMESTAMP
                        """,
                        (juz, str(exc)[:300]),
                    )
                    conn.commit()
                finally:
                    conn.close()
        finally:
            merge_queue.task_done()


router = Router()


def is_admin(message: Message) -> bool:
    uid = message.from_user.id if message.from_user else None
    return bool(uid and (not ADMIN_IDS or uid in ADMIN_IDS))


def extract_juz_number(text: str) -> int | None:
    match = re.search(r"\b([1-9]|[12][0-9]|30)\s*[-–]?\s*(?:pora|juz)\b", text, re.I)
    if match:
        return int(match.group(1))
    match_rev = re.search(r"\b(?:pora|juz)\s*[-–]?\s*([1-9]|[12][0-9]|30)\b", text, re.I)
    if match_rev:
        return int(match_rev.group(1))
    return None


@router.message(Command("status"))
async def cmd_status(message: Message) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    next_juz = get_next_juz()
    conn = get_db()
    try:
        if len(parts) >= 2 and parts[1].isdigit():
            juz = int(parts[1])
            seg_c = conn.execute("SELECT COUNT(*) FROM segments WHERE juz=?", (juz,)).fetchone()[0]
            row = conn.execute("SELECT status FROM merged_juz WHERE juz=?", (juz,)).fetchone()
            await message.answer(
                f"<b>{juz}-pora:</b> seg={seg_c}, status=<code>{row[0] if row else 'none'}</code>, "
                f"next=<code>{next_juz}</code>"
            )
        else:
            ready = [
                str(r[0])
                for r in conn.execute("SELECT juz FROM merged_juz WHERE status='ready' ORDER BY juz")
            ] or ["yo'q"]
            await message.answer(
                f"next=<code>{next_juz}</code>, ready=<code>{', '.join(ready)}</code>, "
                f"queue=<code>{merge_queue.qsize()}</code>"
            )
    finally:
        conn.close()


@router.message(Command("queue"))
async def cmd_queue(message: Message) -> None:
    if not is_admin(message):
        return
    conn = get_db()
    try:
        segs = [f"{j}:{c}" for j, c in conn.execute("SELECT juz, COUNT(*) FROM segments GROUP BY juz ORDER BY juz")]
        merged = [
            f"{j}:{s}"
            for j, s in conn.execute("SELECT juz, status FROM merged_juz ORDER BY juz")
        ]
    finally:
        conn.close()
    await message.answer(
        f"queue=<code>{merge_queue.qsize()}</code>\n"
        f"segs: <code>{', '.join(segs) if segs else 'none'}</code>\n"
        f"merged: <code>{', '.join(merged) if merged else 'none'}</code>"
    )


@router.message(Command("set_next"))
async def cmd_set_next(message: Message) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("<code>/set_next 16</code>")
        return
    set_next_juz(int(parts[1]))
    await message.answer(f"next_juz = <code>{parts[1]}</code>")
    if message.bot:
        await flush_ready(message.bot)


@router.message(Command("merge"))
async def cmd_merge(message: Message) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("<code>/merge 16</code>")
        return
    await merge_queue.put(int(parts[1]))
    await message.answer(f"<code>{parts[1]}</code>-pora navbatga qo'shildi.")


@router.message(Command("ask"))
async def cmd_ask(message: Message) -> None:
    if not is_admin(message) or not message.from_user:
        return
    question = (message.text or "").partition(" ")[2].strip()
    if question:
        await send_long(message, await ask_ai(message.from_user.id, question))


@router.message(F.audio | F.document)
async def handle_audio(message: Message) -> None:
    if not is_admin(message):
        return
    audio = message.audio or message.document
    if not audio:
        return
    title = getattr(audio, "title", "") or ""
    performer = getattr(audio, "performer", "") or ""
    file_name = getattr(audio, "file_name", "") or ""
    text = f"{message.caption or ''} {title} {performer} {file_name}".strip()

    juz = extract_juz_number(text)
    if not juz:
        return

    async with db_lock:
        conn = get_db()
        try:
            idx = (
                conn.execute("SELECT COALESCE(MAX(part_index), 0) FROM segments WHERE juz=?", (juz,)).fetchone()[0]
                + 1
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO segments (juz, part_index, file_id, file_unique_id, title)
                VALUES (?, ?, ?, ?, ?)
                """,
                (juz, idx, audio.file_id, getattr(audio, "file_unique_id", None), text[:200]),
            )
            conn.commit()
            seg_count = conn.execute("SELECT COUNT(*) FROM segments WHERE juz=?", (juz,)).fetchone()[0]
        finally:
            conn.close()
    logger.info("Saved segment juz=%s total_segs=%s meta=%s", juz, seg_count, text[:80])


async def start_health_server() -> web.AppRunner:
    app = web.Application()

    async def health(_: web.Request) -> web.Response:
        return web.Response(text="ok")

    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info("Health server listening on 0.0.0.0:%s", PORT)
    return runner


async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN muhit o'zgaruvchisi topilmadi.")
    init_db()

    runner = await start_health_server()
    session = AiohttpSession(timeout=300)
    bot = Bot(
        token=BOT_TOKEN,
        session=session,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    dp.include_router(router)
    worker_task = asyncio.create_task(merge_worker(bot))

    try:
        try:
            await bot.delete_webhook(drop_pending_updates=True)
        except TelegramUnauthorizedError:
            logger.error("BOT_TOKEN noto'g'ri yoki bekor qilingan (@BotFather'dan yangilang).")
            raise

        await flush_ready(bot)

        for attempt in range(1, 31):
            try:
                await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
                break
            except TelegramConflictError:
                wait_s = min(30, 3 * attempt)
                logger.warning("Conflict (attempt %s/30), %ss kutilmoqda...", attempt, wait_s)
                await asyncio.sleep(wait_s)
    finally:
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)
        await session.close()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
