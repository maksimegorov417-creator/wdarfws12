import asyncio
import json
import os
import random
import re
import time
from contextlib import asynccontextmanager

import aiosqlite
import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from google import genai
from google.genai import types
from pydantic import BaseModel
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.functions.account import CheckUsernameRequest

API_ID = int(os.environ.get("API_ID", "2040"))
API_HASH = os.environ.get("API_HASH", "b18441a1ff607e10a989891a5462e627")
SESSION_STRING = os.environ.get("SESSION_STRING", "").strip()

# Можно указать 1 ключ или несколько через запятую: key1,key2,key3
RAW_GEMINI_KEYS = os.environ.get("GEMINI_API_KEY", "")
GEMINI_KEYS = [k.strip() for k in RAW_GEMINI_KEYS.split(",") if k.strip()]
GEMINI_CLIENTS = [genai.Client(api_key=k) for k in GEMINI_KEYS]
current_key_idx = 0

DB_PATH = "usernames_pool.db"
POOL_LIMIT = 3000
GEMINI_MODEL = "gemini-3.5-flash-lite"

THEMES = [
    "Rare pronounceable 5-7 letter brandable neologisms (invented smooth words like Figma, Vercel, Monzo, Solis, Vexel, Kinet)",
    "Fresh Web3, TON, DeFi, crypto startup brand names (clean two-syllable invented words, NO generic 'tonpay')",
    "Minimalist aesthetic pseudonyms, Japanese/Latin phonetic style words, sleek studio names",
    "Esports tags, cyber aesthetic, clean short gaming nicknames, futuristic invented words",
    "Modern SaaS, AI tools, cloud apps, sharp memorable tech names",
    "Alpha communities, insider media, digital labs, creative agency brand names",
]

tg_client: TelegramClient | None = None
bg_task: asyncio.Task | None = None
collector_status: str = "Инициализация..."
mtproto_cooldown_until: float = 0.0

class SearchParams(BaseModel):
    keyword: str = ""
    length: int = 6
    mode: str = "letters"
    count: int = 8

def get_active_gemini() -> genai.Client | None:
    if not GEMINI_CLIENTS:
        return None
    return GEMINI_CLIENTS[current_key_idx % len(GEMINI_CLIENTS)]

def rotate_gemini_key() -> str:
    global current_key_idx
    if len(GEMINI_CLIENTS) > 1:
        current_key_idx = (current_key_idx + 1) % len(GEMINI_CLIENTS)
        return f"Переключили на ключ {current_key_idx + 1}/{len(GEMINI_CLIENTS)}"
    return "Лимит единственного ключа (резервный режим)"

def fallback_smart_generator(keyword: str, target_len: int) -> list[str]:
    """Резервный генератор на чистом Python, если все ключи Gemini временно в лимите."""
    syllables = ["ve", "ra", "zo", "ka", "li", "no", "xa", "mi", "tu", "ke", "sy", "lo", "da", "qi", "re", "vo", "ny", "fa"]
    affixes = ["ton", "dex", "hub", "lab", "pro", "pay", "dao", "vox", "zen", "neo", "lux", "bit", "fox", "sky"]
    out = set()
    for _ in range(150):
        if keyword:
            rem = target_len - len(keyword)
            if rem <= 0:
                out.add(keyword[:target_len])
                break
            pad = "".join(random.choices(syllables, k=(rem // 2) + 2))[:rem]
            cand = (keyword + pad) if random.choice([True, False]) else (pad + keyword)
        else:
            base = random.choice(affixes) if target_len >= 6 and random.random() < 0.5 else ""
            rem = target_len - len(base)
            pad = "".join(random.choices(syllables, k=(rem // 2) + 2))[:rem]
            cand = (base + pad) if random.choice([True, False]) else (pad + base)
        if len(cand) == target_len and cand.isalpha():
            out.add(cand.lower())
        if len(out) >= 40:
            break
    return list(out)

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS available_pool (
                username TEXT PRIMARY KEY,
                length INTEGER,
                has_digits INTEGER,
                theme TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await db.execute(
            "CREATE TABLE IF NOT EXISTS checked_history (username TEXT PRIMARY KEY, is_free INTEGER, checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
        )
        await db.commit()

async def get_pool_size() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM available_pool") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

async def get_checked_count() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM checked_history") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

async def is_already_checked(username: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM checked_history WHERE username = ?", (username,)) as cursor:
            return (await cursor.fetchone()) is not None

async def save_checked_result(username: str, is_free: bool, theme: str = ""):
    has_digits = 1 if any(c.isdigit() for c in username) else 0
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO checked_history (username, is_free) VALUES (?, ?)",
            (username, 1 if is_free else 0),
        )
        if is_free:
            await db.execute(
                "INSERT OR IGNORE INTO available_pool (username, length, has_digits, theme) VALUES (?, ?, ?, ?)",
                (username, len(username), has_digits, theme),
            )
        await db.commit()

def is_valid_tg_format(username: str) -> bool:
    return bool(re.match(r"^[a-z][a-z0-9]{4,31}$", username))

async def generate_batch_with_gemini(
    theme: str, keyword: str = "", length: int = 6, mode: str = "letters"
) -> list[str]:
    global collector_status
    target_len = length if 5 <= length <= 12 else 6

    if not GEMINI_CLIENTS:
        return fallback_smart_generator(keyword, target_len)

    if keyword:
        kw_part = f"Every username MUST contain the exact substring '{keyword}' (at the start, middle, or end) blended smoothly with other letters."
    else:
        kw_part = "Invent fresh, original, pronounceable brand neologisms using uncommon consonant-vowel combinations (like 'zyphra', 'vexora', 'klypto', 'quorix', 'velqor', 'myracle'). Avoid common taken dictionary words."

    len_part = f"STRICTLY {target_len} characters long (exact letter count = {target_len})."
    mode_part = (
        "Include 1 single digit (0-9) cleanly integrated, starting with a letter."
        if mode == "numbers"
        else "STRICTLY lowercase English letters ONLY (a-z). ZERO digits (0-9) and ZERO underscores."
    )

    prompt = f"""Generate 50 unique, sleek, memorable Telegram usernames.
Theme: {theme}.
Length: {len_part}
Style: {mode_part}
Requirement: {kw_part}
Rules: Must start with a letter a-z. Smooth pronunciation, high aesthetic value. Return ONLY a valid JSON array of strings."""

    # Пробуем по очереди доступные ключи Gemini при лимите 429
    for _ in range(len(GEMINI_CLIENTS)):
        client = get_active_gemini()
        try:
            response = await client.aio.models.generate_content(
                model=GEMINI_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(response_mime_type="application/json", temperature=1.08),
            )
            raw_list = json.loads(response.text)
            cleaned = []
            for item in raw_list:
                if not isinstance(item, str):
                    continue
                u = item.lower().strip().lstrip("@")
                if not is_valid_tg_format(u):
                    continue
                if keyword and keyword not in u:
                    continue
                if len(u) != target_len:
                    continue
                if mode == "letters" and any(c.isdigit() for c in u):
                    continue
                if mode == "numbers" and not any(c.isdigit() for c in u):
                    continue
                cleaned.append(u)
            return list(dict.fromkeys(cleaned))
        except Exception as e:
            err_str = str(e)
            if "429" in err_str or "RESOURCE_EXHAUSTED" in err_str or "Quota" in err_str:
                collector_status = rotate_gemini_key()
                continue
            collector_status = f"Ошибка Gemini: {e}"
            break

    return fallback_smart_generator(keyword, target_len)

    if not gemini_client or not usernames:
        return [{"username": u, "score": 8} for u in usernames]
    prompt = f"""Rate these available Telegram usernames from 1 to 10 by brandability and clean look: {json.dumps(usernames)}. Return ONLY a JSON array of objects {{"username": str, "score": int}} sorted descending."""
    try:
        response = await gemini_client.aio.models.generate_content(
            model=GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(response_mime_type="application/json", temperature=0.3),
        )
        rated = json.loads(response.text)
        if isinstance(rated, list) and rated:
            return rated
    except Exception:
        pass
    return [{"username": u, "score": 8} for u in usernames]

async def check_web_fast(http_client: httpx.AsyncClient, username: str) -> bool:
    """Этап 1: Бесплатная безлимитная отсечка через t.me и Fragment."""
    try:
        s = chr(47)
        tg_url = "https:" + s + s + "t.me" + s + username
        tg_resp = await http_client.get(tg_url, timeout=4.0)
        if 'class="tgme_page_extra"' in tg_resp.text:
            return False

        frag_url = "https:" + s + s + "fragment.com" + s + "username" + s + username
        frag_resp = await http_client.get(frag_url, timeout=4.0)
        if frag_resp.status_code != 200 or "Address unavailable" not in frag_resp.text:
            return False

        return True
    except Exception:
        return False

async def check_hybrid(http_client: httpx.AsyncClient, username: str, use_slow_delay: bool = True) -> bool:
    """Этап 2: Финальное подтверждение через MTProto (если аккаунт не в FloodWait)."""
    global tg_client, mtproto_cooldown_until

    if not await check_web_fast(http_client, username):
        return False

    now = time.time()
    if tg_client and tg_client.is_connected() and now >= mtproto_cooldown_until:
        try:
            if use_slow_delay:
                await asyncio.sleep(random.uniform(8.0, 12.0))
            return bool(await tg_client(CheckUsernameRequest(username=username)))
        except FloodWaitError as e:
            mtproto_cooldown_until = time.time() + e.seconds + 10
            return True
        except Exception:
            return False

    # Если MTProto на суточном FloodWait — возвращаем результат двойной веб-проверки (t.me + Fragment)
    return True

async def background_collector():
    global tg_client, collector_status
    await asyncio.sleep(2)
    if not gemini_client:
        collector_status = "Ошибка: не задан GEMINI_API_KEY"
        return

    if SESSION_STRING:
        try:
            tg_client = TelegramClient(
                StringSession(SESSION_STRING),
                API_ID,
                API_HASH,
                device_model="PC 64bit",
                system_version="Windows 10",
                app_version="4.16.8",
            )
            await tg_client.connect()
        except Exception:
            tg_client = None

    bg_lengths = [6, 6, 7, 7, 8, 5, 6, 8, 9]
    cycle = 0
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
        while True:
            try:
                if await get_pool_size() >= POOL_LIMIT:
                    collector_status = f"Копилка полна ({POOL_LIMIT}/{POOL_LIMIT})"
                    await asyncio.sleep(15)
                    continue

                theme_idx = (await get_checked_count() // 100) % len(THEMES)
                current_theme = THEMES[theme_idx]
                target_len = bg_lengths[cycle % len(bg_lengths)]
                cycle += 1

                candidates = await generate_batch_with_gemini(
                    theme=current_theme, length=target_len, mode="letters"
                )
                if not candidates:
                    await asyncio.sleep(3)
                    continue

                rem_wait = int(mtproto_cooldown_until - time.time())
                mode_label = f"Web+MTProto пауза {rem_wait}с" if rem_wait > 0 else "Гибрид Web+MTProto"
                collector_status = f"Работает ({mode_label}) | {target_len} букв..."

                for username in candidates:
                    if await get_pool_size() >= POOL_LIMIT:
                        break
                    if await is_already_checked(username):
                        continue

                    is_free = await check_hybrid(http_client, username, use_slow_delay=True)
                    await save_checked_result(username, is_free, current_theme)
                    await asyncio.sleep(random.uniform(0.4, 0.8))
            except asyncio.CancelledError:
                break
            except Exception as e:
                collector_status = f"Ошибка цикла: {e}"
                await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global bg_task, tg_client
    await init_db()
    bg_task = asyncio.create_task(background_collector())
    yield
    if bg_task:
        bg_task.cancel()
    if tg_client:
        await tg_client.disconnect()

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def index():
    if os.path.exists("index.html"):
        return FileResponse("index.html")
    return {"status": "ok", "pool_size": await get_pool_size()}

@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {
        "status": "ok",
        "collector": collector_status,
        "pool_size": await get_pool_size(),
        "total_checked": await get_checked_count(),
    }

@app.post("/api/search")
async def search_usernames(params: SearchParams):
    clean_kw = params.keyword.lower().strip().lstrip("@")
    limit = max(1, min(params.count, 20))
    want_digits = 1 if params.mode == "numbers" else 0
    picked: list[str] = []

    if len(clean_kw) > params.length:
        return {"error": "Ключевое слово длиннее выбранной длины!", "usernames": []}

    async with aiosqlite.connect(DB_PATH) as db:
        if clean_kw:
            query = "SELECT username FROM available_pool WHERE username LIKE ? AND length = ? AND has_digits = ? LIMIT ?"
            q_params = (f"%{clean_kw}%", params.length, want_digits, limit)
        else:
            query = "SELECT username FROM available_pool WHERE length = ? AND has_digits = ? LIMIT ?"
            q_params = (params.length, want_digits, limit)

        async with db.execute(query, q_params) as cursor:
            picked.extend([r[0] for r in await cursor.fetchall()])

        if picked:
            placeholders = ",".join("?" for _ in picked)
            await db.execute(f"DELETE FROM available_pool WHERE username IN ({placeholders})", tuple(picked))
            await db.commit()

    if len(picked) < limit:
        live_batch = await generate_batch_with_gemini(
            theme=random.choice(THEMES),
            keyword=clean_kw,
            length=params.length,
            mode=params.mode,
        )
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
            for u in live_batch[:35]:
                if u in picked or await is_already_checked(u):
                    continue
                free = await check_hybrid(http_client, u, use_slow_delay=False)
                await save_checked_result(u, free, "live_search")
                if free:
                    picked.append(u)
                    async with aiosqlite.connect(DB_PATH) as db:
                        await db.execute("DELETE FROM available_pool WHERE username = ?", (u,))
                        await db.commit()
                if len(picked) >= limit:
                    break
                await asyncio.sleep(0.25)

    rated_list = await rate_usernames_with_gemini(picked)
    return {
        "usernames": [item["username"] for item in rated_list],
        "rated": rated_list,
        "pool_remaining": await get_pool_size(),
    }
