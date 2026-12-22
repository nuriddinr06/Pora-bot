import asyncio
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

BOT_TOKEN = os.getenv("BOT_TOKEN", "9033702894:AAEDBgSXyfJTUY3lLF1PRMujy7qtzqpwjX8")
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "-1005926489403"))
ADMIN_ID = int(os.getenv("ADMIN_ID", "6529215322"))
DB_PATH = os.getenv("DB_PATH", "pora_bot.db")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

# Xotiradagi tezkor deduplikatsiya set'i va Juz bo'yicha locklar
seen_unique_ids: set[str] = set()
juz_locks: defaultdict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
db_lock = asyncio.Lock()


def get_juz_start_page(juz: int) -> int:
    return 1 if juz <= 1 else 2 + (juz - 1) * 20


def parse_mushaf_page(text: str) -> dict | None:
    if not text:
        return None

    # 1) Madina mushafi formati: "2 - Page (1 - Juz)"
    m = re.search(r"(?<!\d)(\d{1,3})\s*-\s*Page", text, re.IGNORECASE)
    if m:
        page = int(m.group(1))
        juz_match = re.search(r"\(\s*(\d{1,2})\s*-\s*Juz\s*\)", text, re.IGNORECASE)
        if juz_match:
            juz = int(juz_match.group(1))
        else:
            juz = 1 if page <= 21 else ((page - 2) // 20) + 1

        if not (1 <= juz <= 30):
            return None

        start_page = get_juz_start_page(juz)
        part_in_juz = page - start_page + 1
        is_first_4_pages = 1 <= part_in_juz <= 4
        return {
            "page": page,
            "juz": juz,
            "part_in_juz": part_in_juz,
            "is_first_4_pages": is_first_4_pages,
            "label": f"{page}-bet ({juz}-pora)",
        }

    # 2) Zaxira format: "1-pora 1-qism" / "juz 2 part 3"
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
    is_first_4_pages = 1 <= part_num <= 4
    return {
        "page": page,
        "juz": juz,
        "part_in_juz": part_num,
        "is_first_4_pages": is_first_4_pages,
        "label": f"{juz}-pora {part_num}-qism",
    }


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
        "Tayyor! Madina mushafi fayllarini (masalan `2 - Page (1 - Juz)`) yuboring.\n"
        "Har bir poraning dastlabki 4 sahifasi tartiblanib, takrorsiz birlashtiriladi.\n"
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
    elif message.document and (
        (message.document.mime_type or "").startswith("audio/")
        or (message.document.file_name or "").lower().endswith((".mp3", ".m4a", ".ogg", ".wav", ".opus"))
    ):
        file_id = message.document.file_id
        file_unique_id = message.document.file_unique_id
        title = message.document.file_name or ""

    if not file_id or not file_unique_id:
        return

    combined_text = f"{title} {message.caption or ''}".strip()
    parsed = parse_mushaf_page(combined_text)
    if not parsed:
        await message.answer(
            "Sahifa/Pora aniqlanmadi. Masalan `2 - Page (1 - Juz)` yoki `1-pora 1-qism` ko'rinishida yuboring."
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
                (juz, part_num, file_id, file_unique_id, title),
            )
            inserted = cur.rowcount > 0
            conn.commit()

            if not inserted:
                seen_unique_ids.add(file_unique_id)
                conn.close()
                return

            seen_unique_ids.add(file_unique_id)

            # Bir xil juz + part_num dublikat bo'lsa, eng birinchisini qoldiramiz
            cur.execute(
                """
                SELECT id, part_num, file_id, title
                FROM audios
                WHERE juz=?
                ORDER BY part_num ASC, id ASC
                """,
                (juz,),
            )
            all_rows = cur.fetchall()
            conn.close()

        # Unikal part_num bo'yicha tartiblangan ro'yxat
        unique_by_part: dict[int, tuple[int, int, str, str]] = {}
        for row in all_rows:
            p_num = row[1]
            if p_num not in unique_by_part:
                unique_by_part[p_num] = row

        ordered_rows = [unique_by_part[k] for k in sorted(unique_by_part.keys())]
        if len(ordered_rows) >= 4:
            selected = ordered_rows[:4]
            await merge_and_post(message, juz, selected)


async def merge_and_post(
    message: Message,
    juz: int,
    rows: list[tuple[int, int, str, str]],
) -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        normalized_paths: list[Path] = []

        for idx, (_, part_num, file_id, _) in enumerate(rows, start=1):
            raw_src = tmp / f"raw_{idx}_{part_num}.bin"
            norm_src = tmp / f"norm_{idx}_{part_num}.mp3"
            await bot.download(file_id, destination=raw_src)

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
                await message.answer(f"{juz}-pora normalizatsiya xatosi:\n{norm_proc.stderr[-400:]}")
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
            await message.answer(f"FFmpeg birlashtirish xatosi:\n{proc.stderr[-400:]}")
            return

        pages_str = ", ".join(str(r[1]) for r in rows)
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

        await message.answer(f"{juz}-pora (1-4 bet) kanalga yuborildi.")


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
