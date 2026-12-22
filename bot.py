import asyncio
import logging
import os
import re
import sqlite3
import subprocess
import tempfile
from collections import defaultdict
from pathlib import Path

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("pora-bot")

BOT_TOKEN = os.getenv("BOT_TOKEN", "9033702894:AAEDBgSXyfJTUY3lLF1PRMujy7qtzqpwjX8")
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "-1005926489403"))
ADMIN_ID = int(os.getenv("ADMIN_ID", "6529215322"))
DB_PATH = os.getenv("DB_PATH", "pora_bot.db")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

seen_unique_ids: set[str] = set()
juz_locks: defaultdict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
db_lock = asyncio.Lock()


def get_juz_start_page(juz: int) -> int:
    return 1 if juz <= 1 else 2 + (juz - 1) * 20


def parse_mushaf_page(text: str) -> dict | None:
    if not text:
        return None

    # 1) Madina mushafi: "1 - Page (1 - Juz)" / "Page 2, Juz 1"
    m = re.search(
        r"(?:(?<!\d)(\d{1,3})\s*-\s*Page|Page\s*[-_:]?\s*(\d{1,3}))",
        text,
        re.IGNORECASE,
    )
    if m:
        page = int(m.group(1) or m.group(2))
        juz_match = re.search(
            r"(?:\(\s*(\d{1,2})\s*-\s*Juz\s*\)|Juz\s*[-_:]?\s*(\d{1,2}))",
            text,
            re.IGNORECASE,
        )
        if juz_match:
            juz = int(juz_match.group(1) or juz_match.group(2))
        else:
            juz = 1 if page <= 21 else ((page - 2) // 20) + 1

        if not (1 <= juz <= 30):
            return None

        start_page = get_juz_start_page(juz)
        part_in_juz = page - start_page + 1
        return {
            "page": page,
            "juz": juz,
            "part_in_juz": part_in_juz,
            "is_first_4_pages": 1 <= part_in_juz <= 4,
        }

    # 2) Zaxira format: "1-pora 1-qism"
    juz_match = re.search(r"(?:pora|juz|p)\s*[-_:]?\s*(\d{1,2})", text, re.IGNORECASE)
    if not juz_match:
        return None
    juz = int(juz_match.group(1))
    if not (1 <= juz <= 30):
        return None

    part_match = re.search(r"(?:qism|part|bet|page|ch)\s*[-_:]?\s*(\d+)", text, re.IGNORECASE)
    part_num = int(part_match.group(1)) if part_match else 999
    start_page = get_juz_start_page(juz)
    page = start_page + part_num - 1 if part_num != 999 else start_page
    return {
        "page": page,
        "juz": juz,
        "part_in_juz": part_num,
        "is_first_4_pages": 1 <= part_num <= 4,
    }


def extract_audio_meta(message: Message) -> tuple[str | None, str | None, str]:
    if message.audio:
        audio = message.audio
        parts = [
            audio.file_name or "",
            audio.title or "",
            audio.performer or "",
            message.caption or "",
        ]
        return audio.file_id, audio.file_unique_id, " ".join(p for p in parts if p).strip()

    if message.document:
        doc = message.document
        mime = (doc.mime_type or "").lower()
        name = (doc.file_name or "").lower()
        if mime.startswith("audio/") or name.endswith((".mp3", ".m4a", ".ogg", ".wav", ".opus")):
            parts = [doc.file_name or "", message.caption or ""]
            return doc.file_id, doc.file_unique_id, " ".join(p for p in parts if p).strip()

    return None, None, ""


async def notify_admin(text: str) -> None:
    logger.info("NOTIFY ADMIN: %s", text)
    if ADMIN_ID:
        try:
            await bot.send_message(ADMIN_ID, text)
        except Exception as exc:
            logger.error("Admin xabar yuborishda xato: %s", exc)


def init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS audios (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            juz INTEGER NOT NULL,
            part_num INTEGER NOT NULL,
            file_id TEXT NOT NULL,
            file_unique_id TEXT UNIQUE NOT NULL,
            title TEXT DEFAULT ''
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS published_juz (
            juz INTEGER PRIMARY KEY,
            merged_count INTEGER DEFAULT 0
        )
        """
    )
    cur.execute("SELECT file_unique_id FROM audios")
    for (uid,) in cur.fetchall():
        seen_unique_ids.add(uid)
    conn.commit()
    conn.close()


def is_admin(message: Message) -> bool:
    if ADMIN_ID == 0:
        return True
    return message.from_user is not None and message.from_user.id == ADMIN_ID


@dp.message(Command("start"))
async def cmd_start(message: Message) -> None:
    if not is_admin(message):
        return
    await message.answer(
        "Tayyor! Kanalga (yoki shu yerga) Madina mushafi audiolarni tashlang.\n"
        "Har bir Juz'ning 1–4-sahifalari tartiblanib, takrorsiz birlashtiriladi va kanalga yuboriladi.\n"
        "Buyruqlar: /status <pora>, /clear <pora>"
    )


@dp.message(Command("status"))
async def cmd_status(message: Message) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Misol: /status 1")
        return
    juz = int(parts[1])
    async with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT part_num, title FROM audios WHERE juz=? ORDER BY part_num, id", (juz,))
        rows = cur.fetchall()
        conn.close()

    if not rows:
        await message.answer(f"{juz}-pora uchun buferda audio yo'q.")
        return
    text = "\n".join(f"{i + 1}. bet={r[0]} — {r[1]}" for i, r in enumerate(rows))
    await message.answer(f"{juz}-pora ({len(rows)}/4):\n{text}")


@dp.message(Command("clear"))
async def cmd_clear(message: Message) -> None:
    if not is_admin(message):
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Misol: /clear 1")
        return
    juz = int(parts[1])
    async with juz_locks[juz]:
        async with db_lock:
            conn = sqlite3.connect(DB_PATH)
            cur = conn.cursor()
            cur.execute("SELECT file_unique_id FROM audios WHERE juz=?", (juz,))
            uids = [r[0] for r in cur.fetchall()]
            cur.execute("DELETE FROM audios WHERE juz=?", (juz,))
            conn.commit()
            conn.close()
            for uid in uids:
                seen_unique_ids.discard(uid)
    await message.answer(f"{juz}-pora navbati tozalandi.")


async def process_audio(message: Message, from_channel: bool) -> None:
    file_id, file_unique_id, combined_text = extract_audio_meta(message)
    if not file_id or not file_unique_id:
        return

    lower_text = combined_text.lower()
    if "birlashtirildi" in lower_text or "(1-4 bet)" in lower_text:
        return

    parsed = parse_mushaf_page(combined_text)
    if not parsed:
        if not from_channel:
            await message.answer(
                "Sahifa/Pora aniqlanmadi. Masalan `2 - Page (1 - Juz)` ko'rinishida yuboring."
            )
        return

    if not parsed["is_first_4_pages"]:
        return

    juz = parsed["juz"]
    part_num = parsed["part_in_juz"]

    async with juz_locks[juz]:
        if file_unique_id in seen_unique_ids:
            return

        async with db_lock:
            conn = sqlite3.connect(DB_PATH)
            cur = conn.cursor()
            cur.execute(
                """
                INSERT OR IGNORE INTO audios (juz, part_num, file_id, file_unique_id, title)
                VALUES (?, ?, ?, ?, ?)
                """,
                (juz, part_num, file_id, file_unique_id, combined_text[:200]),
            )
            inserted = cur.rowcount > 0
            conn.commit()
            if not inserted:
                seen_unique_ids.add(file_unique_id)
                conn.close()
                return

            seen_unique_ids.add(file_unique_id)
            cur.execute(
                "SELECT id, part_num, file_id, title FROM audios WHERE juz=? ORDER BY part_num ASC, id ASC",
                (juz,),
            )
            all_rows = cur.fetchall()
            conn.close()

        unique_by_part: dict[int, tuple[int, int, str, str]] = {}
        for row in all_rows:
            if row[1] not in unique_by_part:
                unique_by_part[row[1]] = row

        ordered_rows = [unique_by_part[k] for k in sorted(unique_by_part.keys())]
        if not from_channel:
            await message.answer(f"{juz}-pora: {len(ordered_rows)}/4 qabul qilindi.")

        if len(ordered_rows) >= 4:
            await merge_and_post(juz, ordered_rows[:4])


@dp.message(F.audio | F.document)
async def handle_private_audio(message: Message) -> None:
    if not is_admin(message):
        return
    await process_audio(message, from_channel=False)


@dp.channel_post(F.audio | F.document)
async def handle_channel_audio(message: Message) -> None:
    if message.chat.id != CHANNEL_ID:
        return
    await process_audio(message, from_channel=True)


async def merge_and_post(juz: int, rows: list[tuple[int, int, str, str]]) -> None:
    logger.info("MERGE START juz=%s count=%s", juz, len(rows))
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            normalized_paths: list[Path] = []

            for idx, (_, part_num, file_id, _) in enumerate(rows, start=1):
                raw_src = tmp / f"raw_{idx}_{part_num}.bin"
                norm_src = tmp / f"norm_{idx}_{part_num}.mp3"

                logger.info("Downloading juz=%s part=%s", juz, part_num)
                tg_file = await bot.get_file(file_id)
                await bot.download_file(tg_file.file_path, destination=raw_src)

                norm_cmd = [
                    "ffmpeg",
                    "-y",
                    "-i",
                    str(raw_src),
                    "-vn",
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    "-c:a",
                    "libmp3lame",
                    "-q:a",
                    "2",
                    str(norm_src),
                ]
                norm_proc = subprocess.run(norm_cmd, capture_output=True, text=True)
                if norm_proc.returncode != 0 or not norm_src.exists():
                    msg = f"{juz}-pora normalizatsiya xatosi:\n{norm_proc.stderr[-500:]}"
                    logger.error(msg)
                    await notify_admin(msg)
                    return
                normalized_paths.append(norm_src)

            list_file = tmp / "inputs.txt"
            list_file.write_text(
                "\n".join(f"file '{p.as_posix()}'" for p in normalized_paths),
                encoding="utf-8",
            )

            out_path = tmp / f"{juz}-pora_1-4_bet.mp3"
            merge_cmd = [
                "ffmpeg",
                "-y",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(list_file),
                "-c:a",
                "copy",
                str(out_path),
            ]
            proc = subprocess.run(merge_cmd, capture_output=True, text=True)
            if proc.returncode != 0 or not out_path.exists():
                msg = f"{juz}-pora birlashtirish xatosi:\n{proc.stderr[-500:]}"
                logger.error(msg)
                await notify_admin(msg)
                return

            pages_str = ", ".join(str(r[1]) for r in rows)
            logger.info("Sending merged audio juz=%s to channel=%s", juz, CHANNEL_ID)
            await bot.send_audio(
                chat_id=CHANNEL_ID,
                audio=FSInputFile(out_path),
                title=f"{juz}-pora (1-4 bet)",
                caption=f"{juz}-pora — dastlabki 4 sahifa birlashtirildi ({pages_str})",
            )

            selected_ids = [r[0] for r in rows]
            async with db_lock:
                conn = sqlite3.connect(DB_PATH)
                cur = conn.cursor()
                placeholders = ",".join("?" for _ in selected_ids)
                cur.execute(f"SELECT file_unique_id FROM audios WHERE id IN ({placeholders})", selected_ids)
                uids = [r[0] for r in cur.fetchall()]
                cur.execute(f"DELETE FROM audios WHERE id IN ({placeholders})", selected_ids)
                cur.execute(
                    """
                    INSERT INTO published_juz (juz, merged_count) VALUES (?, 1)
                    ON CONFLICT(juz) DO UPDATE SET merged_count = merged_count + 1
                    """,
                    (juz,),
                )
                conn.commit()
                conn.close()
                for uid in uids:
                    seen_unique_ids.discard(uid)

            await notify_admin(f"{juz}-pora (1-4 bet) kanalga yuborildi.")
    except Exception as exc:
        msg = f"{juz}-pora merge_and_post kutilmagan xato: {exc}"
        logger.exception(msg)
        await notify_admin(msg)


async def _health_check(request: web.Request) -> web.Response:
    return web.Response(text="OK", status=200)


async def start_web_server() -> web.AppRunner:
    port = int(os.getenv("PORT", "10000"))
    app = web.Application()
    app.router.add_get("/", _health_check)
    app.router.add_get("/health", _health_check)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=port)
    await site.start()
    return runner


async def main() -> None:
    init_db()
    runner = await start_web_server()
    try:
        logger.info("Polling started...")
        await dp.start_polling(bot)
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
