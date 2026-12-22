import asyncio
import os
import re
import sqlite3
import subprocess
import tempfile
from pathlib import Path

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

BOT_TOKEN = os.getenv("BOT_TOKEN", "9033702894:AAEDBgSXyfJTUY3lLF1PRMujy7qtzqpwjX8")
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "-1005926489403"))
ADMIN_ID = int(os.getenv("ADMIN_ID", "6529215322"))
DB_PATH = os.getenv("DB_PATH", "pora_bot.db")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()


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
    conn.commit()
    conn.close()


def parse_juz_and_part(text: str) -> tuple[int, int] | None:
    # Masalan: "1-pora 2-qism", "pora 1_3", "juz 12 part 4"
    juz_match = re.search(r"(?:pora|juz|p)\s*[-_:]?\s*(\d{1,2})", text, re.I)
    part_match = re.search(r"(?:qism|part|bet|page|ch)\s*[-_:]?\s*(\d+)", text, re.I)
    if not juz_match:
        return None
    juz = int(juz_match.group(1))
    if not (1 <= juz <= 30):
        return None
    part_num = int(part_match.group(1)) if part_match else 999
    return juz, part_num


def is_admin(message: Message) -> bool:
    if ADMIN_ID == 0:
        return True
    return message.from_user is not None and message.from_user.id == ADMIN_ID


@dp.message(Command("start"))
async def cmd_start(message: Message) -> None:
    if not is_admin(message):
        return
    await message.answer(
        "Tayyor! Har bir pora (1–30) uchun 4 ta audio tashlang.\n"
        "Fayl nomida masalan `1-pora 1-qism` bo'lsa, tartib bilan ulanadi.\n"
        "Buyruqlar: /status <pora>, /clear <pora>"
    )


@dp.message(Command("status"))
async def cmd_status(message: Message) -> None:
    if not is_admin(message):
        return
    parts = message.text.split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Misol: /status 1")
        return
    juz = int(parts[1])
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("SELECT part_num, title FROM audios WHERE juz=? ORDER BY part_num, id", (juz,))
    rows = cur.fetchall()
    conn.close()
    if not rows:
        await message.answer(f"{juz}-pora uchun audio yo'q.")
        return
    text = "\n".join(f"{i+1}. part={r[0]} — {r[1]}" for i, r in enumerate(rows))
    await message.answer(f"{juz}-pora ({len(rows)}/4):\n{text}")


@dp.message(Command("clear"))
async def cmd_clear(message: Message) -> None:
    if not is_admin(message):
        return
    parts = message.text.split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Misol: /clear 1")
        return
    juz = int(parts[1])
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("DELETE FROM audios WHERE juz=?", (juz,))
    conn.commit()
    conn.close()
    await message.answer(f"{juz}-pora navbati tozalandi.")


@dp.message(F.audio | F.document)
async def handle_audio(message: Message) -> None:
    if not is_admin(message):
        return

    file_id = None
    file_unique_id = None
    title = ""

    if message.audio:
        file_id = message.audio.file_id
        file_unique_id = message.audio.file_unique_id
        title = message.audio.file_name or message.audio.title or ""
    elif message.document and (message.document.mime_type or "").startswith("audio/"):
        file_id = message.document.file_id
        file_unique_id = message.document.file_unique_id
        title = message.document.file_name or ""

    if not file_id:
        return

    combined_text = f"{title} {message.caption or ''}".strip()
    parsed = parse_juz_and_part(combined_text)
    if not parsed:
        await message.answer(
            "Pora raqamini aniqlab bo'lmadi. Fayl nomi yoki caption'da masalan `1-pora 1-qism` yozing."
        )
        return

    juz, part_num = parsed
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(
        """
        INSERT OR IGNORE INTO audios (juz, part_num, file_id, file_unique_id, title)
        VALUES (?, ?, ?, ?, ?)
        """,
        (juz, part_num, file_id, file_unique_id, title),
    )
    conn.commit()
    cur.execute(
        "SELECT file_id, title FROM audios WHERE juz=? ORDER BY part_num, id",
        (juz,),
    )
    rows = cur.fetchall()
    conn.close()

    await message.answer(f"{juz}-pora: {len(rows)}/4 qabul qilindi.")

    if len(rows) >= 4:
        selected = rows[:4]
        await merge_and_post(message, juz, selected)


async def merge_and_post(message: Message, juz: int, rows: list[tuple[str, str]]) -> None:
    await message.answer(f"{juz}-pora birlashtirilmoqda...")
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        input_paths: list[Path] = []

        for idx, (file_id, _) in enumerate(rows, start=1):
            src = tmp / f"in_{idx}.mp3"
            await bot.download(file_id, destination=src)
            input_paths.append(src)

        list_file = tmp / "inputs.txt"
        list_file.write_text(
            "\n".join(f"file '{p.as_posix()}'" for p in input_paths),
            encoding="utf-8",
        )

        out_path = tmp / f"{juz}-pora.mp3"
        cmd = [
            "ffmpeg",
            "-y",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(list_file),
            "-c:a",
            "libmp3lame",
            "-q:a",
            "2",
            str(out_path),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode != 0 or not out_path.exists():
            await message.answer(f"FFmpeg xatosi:\n{proc.stderr[-500:]}")
            return

        await bot.send_audio(
            chat_id=CHANNEL_ID,
            audio=FSInputFile(out_path),
            title=f"{juz}-pora",
            caption=f"{juz}-pora (4 qism birlashtirildi)",
        )

        # Birlashtirilgan 4 ta audioni bazadan o'chiramiz
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            "DELETE FROM audios WHERE id IN (SELECT id FROM audios WHERE juz=? ORDER BY part_num, id LIMIT 4)",
            (juz,),
        )
        conn.commit()
        conn.close()

        await message.answer(f"{juz}-pora kanalga yuborildi!")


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
        await dp.start_polling(bot)
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
