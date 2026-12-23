import asyncio, logging, os, re, sqlite3, tempfile
from pathlib import Path
from typing import Optional
import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import FSInputFile, Message

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("pora-bot")

def env_int(k: str, d: int) -> int:
    v = os.environ.get(k, "").strip()
    return int(v) if v.lstrip("-").isdigit() else d

BOT_TOKEN = os.environ.get("BOT_TOKEN", "9033702894:AAF8-U0G2I_nqtx7UQa1LUduE4xV9eHqrRg").strip()
CHANNEL_ID = env_int("TARGET_CHANNEL_ID", -1005926489403)
ADMIN_IDS = {int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip().isdigit()}
GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash").strip()
START_NEXT_JUZ = env_int("START_NEXT_JUZ", 16)
BITRATE = os.environ.get("AUDIO_BITRATE", "64k")

WORK = Path(os.environ.get("WORK_DIR", "/tmp/pora_work"))
READY, PARTS = WORK / "ready", WORK / "parts"
DB_PATH = Path(os.environ.get("DB_PATH", "/tmp/pora_bot.db"))
for d in (WORK, READY, PARTS):
    d.mkdir(parents=True, exist_ok=True)

db_lock, pub_lock = asyncio.Lock(), asyncio.Lock()
queue: asyncio.Queue[int] = asyncio.Queue()

def db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL;")
    c.execute("PRAGMA busy_timeout=30000;")
    return c

def init_db() -> None:
    c = db()
    try:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS segments (
                id INTEGER PRIMARY KEY AUTOINCREMENT, juz INT, part_index INT,
                file_id TEXT, file_unique_id TEXT UNIQUE, title TEXT DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS merged_juz (
                juz INT PRIMARY KEY, file_path TEXT, caption TEXT, status TEXT DEFAULT 'ready'
            );
            CREATE TABLE IF NOT EXISTS publish_state (id INT PRIMARY KEY CHECK (id=1), next_juz INT);
        """)
        c.execute("INSERT OR IGNORE INTO publish_state VALUES (1, ?)", (START_NEXT_JUZ,))
        c.commit()
    finally:
        c.close()

def get_next() -> int:
    c = db()
    try:
        r = c.execute("SELECT next_juz FROM publish_state WHERE id=1").fetchone()
        return int(r[0]) if r else START_NEXT_JUZ
    finally:
        c.close()

def set_next(juz: int) -> None:
    c = db()
    try:
        c.execute("UPDATE publish_state SET next_juz=? WHERE id=1", (juz,))
        c.commit()
    finally:
        c.close()

async def sh(*args: str) -> None:
    p = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    _, err = await p.communicate()
    if p.returncode:
        raise RuntimeError(err.decode(errors="ignore")[-300:])

async def merge_files(inputs: list[Path], out: Path) -> None:
    with tempfile.TemporaryDirectory(dir=WORK) as td:
        t = Path(td)
        norms = []
        for i, src in enumerate(inputs):
            dst = t / f"n_{i:03d}.mp3"
            await sh("ffmpeg", "-y", "-i", str(src), "-ac", "1", "-ar", "44100", "-b:a", BITRATE, "-f", "mp3", str(dst))
            norms.append(dst)
        lst = t / "list.txt"
        lst.write_text("\n".join(f"file '{p.as_posix()}'" for p in norms), encoding="utf-8")
        await sh("ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", str(out))

async def send_retry(bot: Bot, path: Path, caption: str, title: str) -> None:
    for a in range(1, 6):
        try:
            await bot.send_audio(CHANNEL_ID, FSInputFile(path, filename=path.name), caption=caption, title=title, request_timeout=300)
            return
        except TelegramRetryAfter as e:
            await asyncio.sleep(int(e.retry_after) + 2)
        except Exception:
            if a == 5:
                raise
            await asyncio.sleep(min(30, 2**a))

async def flush(bot: Bot) -> None:
    async with pub_lock:
        while True:
            async with db_lock:
                c = db()
                try:
                    nj = get_next()
                    row = c.execute("SELECT file_path, caption, status FROM merged_juz WHERE juz=?", (nj,)).fetchone()
                finally:
                    c.close()
            if not row:
                break
            fp, cap, st = row
            if st == "sent":
                set_next(nj + 1)
                continue
            if st != "ready":
                break
            p = Path(fp)
            if not p.exists():
                break
            await send_retry(bot, p, cap, f"{nj}-pora")
            async with db_lock:
                c = db()
                try:
                    c.execute("UPDATE merged_juz SET status='sent' WHERE juz=?", (nj,))
                    c.execute("UPDATE publish_state SET next_juz=? WHERE id=1", (nj + 1,))
                    c.commit()
                finally:
                    c.close()
            p.unlink(missing_ok=True)

async def worker(bot: Bot) -> None:
    while True:
        juz = await queue.get()
        try:
            async with db_lock:
                c = db()
                try:
                    rows = c.execute("SELECT file_id FROM segments WHERE juz=? ORDER BY part_index, id", (juz,)).fetchall()
                finally:
                    c.close()
            if not rows:
                continue
            pdir = PARTS / f"juz_{juz:02d}"
            pdir.mkdir(parents=True, exist_ok=True)
            files = []
            for i, (fid,) in enumerate(rows):
                dst = pdir / f"p_{i:03d}.mp3"
                tg = await bot.get_file(fid)
                await bot.download_file(tg.file_path, destination=dst)
                files.append(dst)
            out = READY / f"juz_{juz:02d}.mp3"
            await merge_files(files, out)
            cap = f"{juz}-pora ({len(files)} qism)"
            async with db_lock:
                c = db()
                try:
                    c.execute("""
                        INSERT INTO merged_juz VALUES (?, ?, ?, 'ready')
                        ON CONFLICT(juz) DO UPDATE SET file_path=excluded.file_path, caption=excluded.caption,
                        status=CASE WHEN merged_juz.status='sent' THEN 'sent' ELSE 'ready' END
                    """, (juz, str(out), cap))
                    c.commit()
                finally:
                    c.close()
            for f in files:
                f.unlink(missing_ok=True)
            await flush(bot)
        except Exception as e:
            log.exception("merge %s failed: %s", juz, e)
            async with db_lock:
                c = db()
                try:
                    c.execute("""
                        INSERT INTO merged_juz VALUES (?, '', ?, 'error')
                        ON CONFLICT(juz) DO UPDATE SET caption=excluded.caption,
                        status=CASE WHEN merged_juz.status='sent' THEN 'sent' ELSE 'error' END
                    """, (juz, str(e)[:250]))
                    c.commit()
                finally:
                    c.close()
        finally:
            queue.task_done()

async def ask_gemini(q: str) -> str:
    if not GEMINI_KEY:
        return "GEMINI_API_KEY yo'q."
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent?key={GEMINI_KEY}"
    payload = {"contents": [{"parts": [{"text": q}]}], "generationConfig": {"maxOutputTokens": 600}}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40)) as s:
        async with s.post(url, json=payload) as r:
            d = await r.json()
            if r.status != 200:
                return f"AI xato: {r.status}"
    parts = ((d.get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
    return "\n".join(p.get("text", "") for p in parts if p.get("text")).strip() or "Bo'sh javob."

router = Router()
def is_admin(uid: Optional[int]) -> bool:
    return bool(uid and (not ADMIN_IDS or uid in ADMIN_IDS))

@router.message(Command("status"))
async def cmd_status(m: Message) -> None:
    if not is_admin(m.from_user.id if m.from_user else None):
        return
    c = db()
    try:
        nj = get_next()
        ready = [str(r[0]) for r in c.execute("SELECT juz FROM merged_juz WHERE status='ready' ORDER BY juz")]
        await m.answer(f"next=<code>{nj}</code> ready=<code>{','.join(ready) or '-'}</code> q=<code>{queue.qsize()}</code>")
    finally:
        c.close()

@router.message(Command("set_next"))
async def cmd_set_next(m: Message) -> None:
    if not is_admin(m.from_user.id if m.from_user else None):
        return
    p = (m.text or "").split()
    if len(p) == 2 and p[1].isdigit():
        set_next(int(p[1]))
        await m.answer(f"next=<code>{p[1]}</code>")
        await flush(m.bot)

@router.message(Command("merge"))
async def cmd_merge(m: Message) -> None:
    if not is_admin(m.from_user.id if m.from_user else None):
        return
    p = (m.text or "").split()
    if len(p) == 2 and p[1].isdigit():
        await queue.put(int(p[1]))
        await m.answer(f"{p[1]}-pora navbatda.")

@router.message(Command("ask"))
async def cmd_ask(m: Message) -> None:
    if not is_admin(m.from_user.id if m.from_user else None):
        return
    q = (m.text or "").partition(" ")[2].strip()
    if q:
        await m.answer((await ask_gemini(q))[:3800])

@router.message(F.audio | F.document)
async def on_audio(m: Message) -> None:
    if not is_admin(m.from_user.id if m.from_user else None):
        return
    a = m.audio or m.document
    if not a:
        return
    txt = f"{m.caption or ''} {getattr(a, 'file_name', '') or ''}"
    mt = re.search(r"\b([1-9]|[12][0-9]|30)\s*[-–]?\s*(?:pora|juz)", txt, re.I)
    if not mt:
        return
    juz = int(mt.group(1))
    async with db_lock:
        c = db()
        try:
            idx = c.execute("SELECT COALESCE(MAX(part_index),0) FROM segments WHERE juz=?", (juz,)).fetchone()[0] + 1
            c.execute("INSERT OR IGNORE INTO segments(juz,part_index,file_id,file_unique_id,title) VALUES(?,?,?,?,?)",
                      (juz, idx, a.file_id, getattr(a, "file_unique_id", None), txt[:200]))
            c.commit()
        finally:
            c.close()

async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN yo'q")
    init_db()
    session = AiohttpSession(timeout=300)
    bot = Bot(token=BOT_TOKEN, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.include_router(router)
    t = asyncio.create_task(worker(bot))
    await bot.delete_webhook(drop_pending_updates=True)
    await flush(bot)
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        t.cancel()
        await session.close()

if __name__ == "__main__":
    asyncio.run(main())
