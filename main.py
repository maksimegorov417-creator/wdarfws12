import asyncio
import json
import os
import random
import re
from contextlib import asynccontextmanager

import aiosqlite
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
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()

DB_PATH = "usernames_pool.db"
POOL_LIMIT = 50
GEMINI_MODEL = "gemini-3.5-flash-lite"

THEMES = [
    "Web3, TON blockchain, DeFi, crypto trading, wallets, NFT, DAO",
    "Modern IT startups, SaaS, AI agents, cloud tools, dev utilities",
    "Gaming clans, esports tags, cyberpunk, sci-fi, futuristic brands",
    "Fintech, fast payments, digital banking, investment apps, exchanges",
    "Short catchy Latin/Japanese aesthetic pseudonyms, minimalist lifestyle brands",
    "Tech media, insider channels, analytics, news hubs, alpha communities",
]

gemini_client = genai.Client(api_key=GEMINI_API_KEY) if GEMINI_API_KEY else None
tg_client: TelegramClient | None = None
bg_task: asyncio.Task | None = None
collector_status: str = "Инициализация..."

class SearchParams(BaseModel):
    keyword: str = ""
    length: int = 6
    mode: str = "letters"
    count: int = 8

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "CREATE TABLE IF NOT EXISTS available_pool (username TEXT PRIMARY KEY, theme TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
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
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO checked_history (username, is_free) VALUES (?, ?)",
            (username, 1 if is_free else 0),
        )
        if is_free:
            await db.execute(
                "INSERT OR IGNORE INTO available_pool (username, theme) VALUES (?, ?)",
                (username, theme),
            )
        await db.commit()

def is_valid_tg_format(username: str) -> bool:
    return bool(re.match(r"^[a-z][a-z0-9_]{4,30}[a-z0-9]$", username))

async def generate_batch_with_gemini(theme: str, keyword: str = "", length: int = 0) -> list[str]:
    global collector_status
    if not gemini_client:
        collector_status = "Ошибка: не задан GEMINI_API_KEY"
        return []
    kw_part = (
        f"Include or blend the root '{keyword}' in half of the usernames."
        if keyword
        else "Use popular brand roots and affixes like ton, dex, ai, pay, hub, lab, pro, get, try, box, dao, zen, bit, neo, vox."
    )
    len_part = f"Strictly {length} characters long." if 5 <= length <= 12 else "Between 6 and 8 characters long."
    prompt = f"""Generate 45 unique, highly brandable, readable Telegram usernames.
Theme: {theme}. Length: {len_part} {kw_part}
Rules: Only lowercase letters (a-z) and optional digits (0-9). Must start with a letter. Create clever neologisms and pronounceable brand names (no random keyboard mash). Return ONLY a JSON array of strings."""
    try:
        response = await gemini_client.aio.models.generate_content(
            model=GEMINI_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(response_mime_type="application/json", temperature=1.0),
        )
        raw_list = json.loads(response.text)
        cleaned = [
            item.lower().strip().lstrip("@")
            for item in raw_list
            if isinstance(item, str) and is_valid_tg_format(item.lower().strip().lstrip("@"))
        ]
        return list(dict.fromkeys(cleaned))
    except Exception as e:
        collector_status = f"Ошибка Gemini: {e}"
        return []
async def rate_usernames_with_gemini(usernames: list[str]) -> list[dict]:
    if not gemini_client or not usernames:
        return [{"username": u, "score": 8} for u in usernames]
    prompt = f"""Rate these available Telegram usernames from 1 to 10 by brandability and resale value: {json.dumps(usernames)}. Return ONLY a JSON array of objects {{"username": str, "score": int}} sorted descending."""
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

async def check_username_mtproto(username: str) -> bool:
    global tg_client, collector_status
    if not tg_client or not tg_client.is_connected():
        return False
    try:
        return bool(await tg_client(CheckUsernameRequest(username=username)))
    except FloodWaitError as e:
        wait_time = e.seconds + 5
        collector_status = f"FloodWait: пауза {wait_time} сек..."
        await asyncio.sleep(wait_time)
        return False
    except Exception:
        return False

async def background_collector():
    global tg_client, collector_status
    await asyncio.sleep(3)
    if not SESSION_STRING:
        collector_status = "Ошибка: не задан SESSION_STRING"
        return
    if not gemini_client:
        collector_status = "Ошибка: не задан GEMINI_API_KEY"
        return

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
        if not await tg_client.is_user_authorized():
            collector_status = "Ошибка: SESSION_STRING не авторизован (сброшен Telegram)"
            return
    except Exception as e:
        collector_status = f"Ошибка подключения Telethon: {e}"
        return

    collector_status = "Работает! Идёт сбор ников..."
    while True:
        try:
            if await get_pool_size() >= POOL_LIMIT:
                collector_status = "Пауза: копилка полна (50/50)"
                await asyncio.sleep(10)
                continue

            theme_idx = (await get_checked_count() // 100) % len(THEMES)
            current_theme = THEMES[theme_idx]
            candidates = await generate_batch_with_gemini(theme=current_theme)
            if not candidates:
                await asyncio.sleep(5)
                continue

            collector_status = f"Работает! Тема: {current_theme[:25]}..."
            for username in candidates:
                if await get_pool_size() >= POOL_LIMIT:
                    break
                if await is_already_checked(username):
                    continue

                is_free = await check_username_mtproto(username)
                await save_checked_result(username, is_free, current_theme)
                await asyncio.sleep(random.uniform(1.5, 3.0))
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

@app.get("/health")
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
    picked: list[str] = []

    async with aiosqlite.connect(DB_PATH) as db:
        if clean_kw:
            async with db.execute(
                "SELECT username FROM available_pool WHERE username LIKE ? LIMIT ?",
                (f"%{clean_kw}%", limit),
            ) as cursor:
                picked.extend([r[0] for r in await cursor.fetchall()])

        if len(picked) < limit:
            needed = limit - len(picked)
            placeholders = ",".join("?" for _ in picked)
            query = (
                f"SELECT username FROM available_pool WHERE username NOT IN ({placeholders}) LIMIT ?"
                if picked
                else "SELECT username FROM available_pool LIMIT ?"
            )
            query_params = (*picked, needed) if picked else (needed,)
            async with db.execute(query, query_params) as cursor:
                picked.extend([r[0] for r in await cursor.fetchall()])

        if picked:
            placeholders = ",".join("?" for _ in picked)
            await db.execute(f"DELETE FROM available_pool WHERE username IN ({placeholders})", tuple(picked))
            await db.commit()

    if not picked and tg_client and tg_client.is_connected():
        emergency = await generate_batch_with_gemini(random.choice(THEMES), clean_kw, params.length)
        for u in emergency[:12]:
            if await is_already_checked(u):
                continue
            free = await check_username_mtproto(u)
            await save_checked_result(u, free, "emergency")
            if free:
                picked.append(u)
                async with aiosqlite.connect(DB_PATH) as db:
                    await db.execute("DELETE FROM available_pool WHERE username = ?", (u,))
                    await db.commit()
            if len(picked) >= limit:
                break
            await asyncio.sleep(1.5)

    rated_list = await rate_usernames_with_gemini(picked)
    return {
        "usernames": [item["username"] for item in rated_list],
        "rated": rated_list,
        "pool_remaining": await get_pool_size(),
    }
