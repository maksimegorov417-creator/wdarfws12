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

RAW_GEMINI_KEYS = os.environ.get("GEMINI_API_KEY", "")
GEMINI_KEYS = [k.strip() for k in RAW_GEMINI_KEYS.split(",") if k.strip()]
GEMINI_CLIENTS = [genai.Client(api_key=k) for k in GEMINI_KEYS]
current_key_idx = 0

DB_PATH = "usernames_pool.db"
POOL_LIMIT = 15000
GEMINI_MODEL = "gemini-3.5-flash-lite"

tg_client: TelegramClient | None = None
bg_task: asyncio.Task | None = None
collector_status: str = "Инициализация..."
mtproto_cooldown_until: float = 0.0
mtproto_checks_batch: int = 0
web_passed_count: int = 0
last_tg_res: str = "ожидание"
last_http_debug: str = "нет запросов"
last_gemini_sample: list[str] = []
EMPTY_TG_DESC_TEXT: str | None = None

class SearchParams(BaseModel):
    keyword: str = ""
    length: int = 6
    mode: str = "letters"
    count: int = 8

class FavoriteItem(BaseModel):
    username: str

def get_active_gemini() -> genai.Client | None:
    if not GEMINI_CLIENTS:
        return None
    return GEMINI_CLIENTS[current_key_idx % len(GEMINI_CLIENTS)]

def rotate_gemini_key() -> str:
    global current_key_idx
    if len(GEMINI_CLIENTS) > 1:
        current_key_idx = (current_key_idx + 1) % len(GEMINI_CLIENTS)
        return f"Переключили на ключ {current_key_idx + 1}/{len(GEMINI_CLIENTS)}"
    return "Лимит ключа Gemini (пауза генерации)"
def passes_local_quality_filter(username: str, keyword: str = "", target_len: int = 0) -> bool:
    if not re.match(r"^[a-z][a-z0-9]{4,7}$", username):
        return False
    if len(username) > 8:
        return False
    if target_len and 5 <= target_len <= 8 and len(username) != target_len:
        return False
    if keyword and keyword not in username:
        return False

    for bad_prefix in ("vip", "pro", "top"):
        if username.startswith(bad_prefix) and keyword != bad_prefix:
            return False

    rare_count = sum(1 for ch in username if ch in ("x", "y", "z", "q", "w"))
    if rare_count > 1:
        return False

    vowels = set("aeiou")
    consonant_run = ""
    for ch in username:
        if ch.isalpha() and ch not in vowels:
            consonant_run += ch
            if len(consonant_run) >= 3:
                tri = consonant_run[-3:]
                if tri not in ("str", "thr", "sch"):
                    return False
        else:
            consonant_run = ""

    if re.search(r"(aa|ee|ii|oo|uu)", username):
        return False

    return True

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS available_pool (
                username TEXT PRIMARY KEY,
                length INTEGER,
                category TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS checked_usernames (
                username TEXT PRIMARY KEY,
                status TEXT,
                checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS favorites (
                username TEXT PRIMARY KEY,
                saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await db.commit()

async def get_pool_size() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM available_pool") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

async def get_checked_count() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM checked_usernames") as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0

async def get_recent_checked(limit: int = 120) -> list[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT username FROM checked_usernames ORDER BY checked_at DESC LIMIT ?", (limit,)
        ) as cursor:
            return [r[0] for r in await cursor.fetchall()]

async def is_known_username(username: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM checked_usernames WHERE username = ?", (username,)) as c1:
            if await c1.fetchone():
                return True
        async with db.execute("SELECT 1 FROM favorites WHERE username = ?", (username,)) as c2:
            if await c2.fetchone():
                return True
    return False

async def save_checked_result(username: str, is_free: bool, status_label: str, category: str = ""):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, ?)",
            (username, status_label),
        )
        if is_free:
            await db.execute(
                "INSERT OR IGNORE INTO available_pool (username, length, category) VALUES (?, ?, ?)",
                (username, len(username), category),
            )
        await db.commit()
async def generate_batch_with_gemini(keyword: str = "", target_len: int = 6) -> list[str]:
    global collector_status, last_gemini_sample
    if not GEMINI_CLIENTS:
        collector_status = "Ошибка: не задан GEMINI_API_KEY"
        return []

    recent_words = await get_recent_checked(120)
    avoid_block = (
        f"STRICTLY FORBIDDEN to repeat or make slight variations of these already checked words: {', '.join(recent_words)}."
        if recent_words
        else ""
    )

    letters_pool = list("abcdefghiklmnoprstuvz")
    seed_letters = ", ".join(random.sample(letters_pool, 6))

    commercial_roots = [
        "ton", "pay", "dex", "sol", "bit", "dao", "vox", "lux", "zen", "neo",
        "lab", "hub", "box", "net", "app", "bot", "gem", "jet", "sky", "key",
        "cash", "coin", "swap", "mint", "node", "safe", "vault", "grid", "flow",
        "core", "link", "sync", "base", "drop", "pool", "fund", "bank", "gate",
        "lomi", "dox", "fin", "cap", "hold", "earn", "send", "fast", "pure", "meta"
    ]
    seed_roots = ", ".join(random.sample(commercial_roots, 8))

    if keyword:
        task_instruction = f"""Generate 50 fresh, unregistered Telegram usernames containing '{keyword}' (STRICTLY {target_len if 5 <= target_len <= 8 else 6} characters long).
Combine '{keyword}' with diverse commercial roots (like {seed_roots}) or smooth realistic endings so they are NOT already taken."""
    elif target_len == 5:
        task_instruction = f"""Generate 50 unique, pronounceable 5-letter Telegram usernames (STRICTLY 5 letters long) starting mostly with [{seed_letters}]:
- Create diverse, smooth Latin/European/fantasy phonetic 5-letter personal names or crisp brand tags (CVCVC / VCVCV) that are not yet registered (style: zevor, kalin, riven, vykor, mezon, talix, loren, daron)."""
    elif target_len == 6:
        task_instruction = f"""Generate 50 unique, high-liquidity 6-letter Telegram usernames (STRICTLY 6 letters long) starting mostly with [{seed_letters}]:
- Split 50/50 between:
  1. Diverse 6-letter personal aliases/surnames (style: relvia, veltor, mirano, kaelor, veyron, zoltan, darven).
  2. Fresh 3+3 commercial/crypto root pairs using varied roots like [{seed_roots}] (style: tonlovo, payzen, dexora, solnex, bitlum)."""
    else:
        task_instruction = f"""Generate 50 unique, high-liquidity {target_len}-letter commercial/crypto Telegram usernames (STRICTLY {target_len} letters long) starting mostly with [{seed_letters}]:
- Combine varied meaningful roots like [{seed_roots}] into logical, brandable 2-root compounds (references: lomipay, tonlovo, btcaas, doxess, fincore, paygrid).
- Strictly FORBIDDEN: meaningless random pairings like cashfog or vipbeam."""

    prompt = f"""You are a professional domain and Telegram username broker (Fragment / TON market). Generate brand-new, unregistered usernames that real buyers will pay for.

{task_instruction}

Strict Rules:
- Maximum 8 characters long. Only lowercase English letters (a-z).
- Strictly NO prefixes: vip, pro, top.
- Maximum ONE rare letter (x, y, z, q, w) per word.
- No ugly typos. Must be smooth, readable, and easy to pronounce.
- {avoid_block}
- Return ONLY a valid JSON array of strings."""

    for _ in range(len(GEMINI_CLIENTS)):
        client = get_active_gemini()
        try:
            response = await client.aio.models.generate_content(
                model=GEMINI_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    temperature=0.95,
                ),
            )
            raw_list = json.loads(response.text)
            cleaned = []
            for item in raw_list:
                if not isinstance(item, str):
                    continue
                u = item.lower().strip().lstrip("@")
                if passes_local_quality_filter(u, keyword=keyword, target_len=target_len):
                    cleaned.append(u)
            unique_cleaned = list(dict.fromkeys(cleaned))
            if unique_cleaned:
                last_gemini_sample = unique_cleaned[:6]
            return unique_cleaned
        except Exception as e:
            err_str = str(e)
            if "429" in err_str or "RESOURCE_EXHAUSTED" in err_str or "Quota" in err_str:
                collector_status = rotate_gemini_key()
                continue
            collector_status = f"Ошибка Gemini: {e}"
            break

    return []
async def check_stage1_http(http_client: httpx.AsyncClient, username: str) -> bool:
    global last_http_debug, EMPTY_TG_DESC_TEXT
    try:
        s = chr(47)
        if EMPTY_TG_DESC_TEXT is None:
            dummy_url = "https:" + s + s + "t.me" + s + "zzz_empty_probe_9918273"
            dummy_resp = await http_client.get(dummy_url, timeout=4.5)
            d_match = re.search(r'class="tgme_page_description"[^>]*>(.*?)</div>', dummy_resp.text, re.DOTALL)
            d_raw = re.sub(r"<[^>]+>", "", d_match.group(1)).strip() if d_match else ""
            EMPTY_TG_DESC_TEXT = d_raw.replace("zzz_empty_probe_9918273", "{user}")

        tg_url = "https:" + s + s + "t.me" + s + username
        tg_resp = await http_client.get(tg_url, timeout=4.5)
        html_tg = tg_resp.text

        has_photo = 'class="tgme_page_photo_image"' in html_tg
        desc_match = re.search(r'class="tgme_page_description"[^>]*>(.*?)</div>', html_tg, re.DOTALL)
        desc_text = re.sub(r"<[^>]+>", "", desc_match.group(1)).strip() if desc_match else ""
        normalized_desc = desc_text.replace(username, "{user}")
        has_real_desc = bool(desc_text) and normalized_desc != EMPTY_TG_DESC_TEXT

        extra_match = re.search(r'class="tgme_page_extra"[^>]*>(.*?)</div>', html_tg, re.DOTALL)
        extra_text = extra_match.group(1).strip().lower() if extra_match else ""

        last_http_debug = f"@{username}|ph:{has_photo}|ds:{has_real_desc}|ex:{extra_text[:25]}"

        if has_photo or has_real_desc:
            return False

        if extra_text and any(w in extra_text for w in ("subscriber", "member", "online", "recently", "bot", "month", "week", "seen")):
            return False

        try:
            frag_url = "https:" + s + s + "fragment.com" + s + "username" + s + username
            frag_resp = await http_client.get(frag_url, timeout=4.0)
            if frag_resp.status_code == 200:
                if any(marker in frag_resp.text for marker in ("On auction", "Place a bid", "For sale", "Sold")):
                    last_http_debug += "|frag:taken"
                    return False
        except Exception:
            pass

        return True
    except Exception as e:
        last_http_debug = f"@{username}|err:{type(e).__name__}"
        return False

async def check_stage2_mtproto(username: str) -> tuple[bool, str]:
    global tg_client, mtproto_cooldown_until, mtproto_checks_batch, collector_status, last_tg_res

    if not tg_client or not tg_client.is_connected():
        last_tg_res = "no_client"
        return False, "no_client"

    now = time.time()
    if now < mtproto_cooldown_until:
        last_tg_res = "cooldown"
        return False, "cooldown"

    try:
        await asyncio.sleep(random.uniform(10.0, 15.0))
        res = await tg_client(CheckUsernameRequest(username=username))
        mtproto_checks_batch += 1
        last_tg_res = f"{username}:{'free' if res else 'reserved'}"

        if mtproto_checks_batch >= 18:
            mtproto_checks_batch = 0
            mtproto_cooldown_until = time.time() + 270
            collector_status = "Защита аккаунта: плановый отдых 4.5 мин..."

        return bool(res), "free" if res else "reserved_tg"
    except FloodWaitError as e:
        wait_sec = e.seconds + 30
        mtproto_cooldown_until = time.time() + wait_sec
        collector_status = f"FloodWait: пауза {wait_sec} сек..."
        last_tg_res = f"flood_wait:{e.seconds}s"
        return False, "flood_wait"
    except Exception as e:
        last_tg_res = f"err:{type(e).__name__}"
        return False, "mtproto_err"

async def background_collector():
    global tg_client, collector_status, web_passed_count
    await asyncio.sleep(2)

    if not SESSION_STRING:
        collector_status = "Ошибка: не задан SESSION_STRING"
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
            collector_status = "Ошибка: SESSION_STRING не авторизован"
            return
    except Exception as e:
        collector_status = f"Ошибка Telethon: {e}"
        return

    priority_lengths = [6, 7, 6, 8, 5, 6, 7, 6, 8, 7]
    cycle = 0
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
        while True:
            try:
                if await get_pool_size() >= POOL_LIMIT:
                    collector_status = f"Копилка полна ({POOL_LIMIT}/{POOL_LIMIT})"
                    await asyncio.sleep(20)
                    continue

                rem_cd = int(mtproto_cooldown_until - time.time())
                if rem_cd > 0:
                    collector_status = f"Ожидание паузы MTProto: {rem_cd} сек..."
                    await asyncio.sleep(min(rem_cd, 15))
                    continue

                target_len = priority_lengths[cycle % len(priority_lengths)]
                cycle += 1

                candidates = await generate_batch_with_gemini(target_len=target_len)
                if not candidates:
                    await asyncio.sleep(5)
                    continue

                key_info = f"Ключ {current_key_idx + 1}/{len(GEMINI_CLIENTS)}" if GEMINI_CLIENTS else "Нет ключа"
                collector_status = f"Работает ({key_info}) | Ищем ликвид {target_len} знаков..."

                fresh_cands = [u for u in candidates if not await is_known_username(u)]
                if not fresh_cands:
                    await asyncio.sleep(2)
                    continue

                web_flags = await asyncio.gather(*(check_stage1_http(http_client, u) for u in fresh_cands))
                for username, passed_web in zip(fresh_cands, web_flags):
                    if await get_pool_size() >= POOL_LIMIT or time.time() < mtproto_cooldown_until:
                        break
                    if not passed_web:
                        await save_checked_result(username, False, "taken_web")
                        continue

                    web_passed_count += 1
                    is_free, status_label = await check_stage2_mtproto(username)
                    if status_label in ("cooldown", "flood_wait", "no_client"):
                        break

                    await save_checked_result(username, is_free, status_label, f"{target_len}_char")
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
    rem_cd = max(0, int(mtproto_cooldown_until - time.time()))
    return {
        "status": "ok",
        "collector": collector_status,
        "gemini_keys_loaded": len(GEMINI_CLIENTS),
        "pool_size": await get_pool_size(),
        "total_checked": await get_checked_count(),
        "web_passed": web_passed_count,
        "mtproto_wait_sec": rem_cd,
        "last_tg_res": last_tg_res,
        "last_http_debug": last_http_debug,
        "last_gemini_sample": last_gemini_sample,
    }

@app.post("/api/search")
async def search_usernames(params: SearchParams):
    clean_kw = params.keyword.lower().strip().lstrip("@")
    limit = max(1, min(params.count, 20))
    target_len = min(max(params.length, 5), 8)
    picked: list[str] = []

    if len(clean_kw) > 8:
        return {"error": "Максимальная длина ника — 8 символов!", "usernames": []}
    if clean_kw and len(clean_kw) > target_len:
        return {"error": "Ключевое слово длиннее выбранной длины!", "usernames": []}

    async with aiosqlite.connect(DB_PATH) as db:
        if clean_kw:
            query = "SELECT username FROM available_pool WHERE username LIKE ? AND length = ? LIMIT ?"
            q_params = (f"%{clean_kw}%", target_len, limit)
        else:
            query = "SELECT username FROM available_pool WHERE length = ? LIMIT ?"
            q_params = (target_len, limit)

        async with db.execute(query, q_params) as cursor:
            picked.extend([r[0] for r in await cursor.fetchall()])

        if picked:
            placeholders = ",".join("?" for _ in picked)
            await db.execute(f"DELETE FROM available_pool WHERE username IN ({placeholders})", tuple(picked))
            await db.commit()

    if len(picked) < limit:
        live_batch = await generate_batch_with_gemini(keyword=clean_kw, target_len=target_len)
        fresh_candidates = [u for u in live_batch[:35] if u not in picked and not await is_known_username(u)]

        if fresh_candidates:
            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
            async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
                web_results = await asyncio.gather(*(check_stage1_http(http_client, u) for u in fresh_candidates))

                web_free_list = []
                for u, is_web_free in zip(fresh_candidates, web_results):
                    if not is_web_free:
                        await save_checked_result(u, False, "taken_web")
                    else:
                        web_free_list.append(u)

                mtproto_checked = 0
                for u in web_free_list:
                    if len(picked) >= limit:
                        break
                    if (
                        tg_client
                        and tg_client.is_connected()
                        and time.time() >= mtproto_cooldown_until
                        and mtproto_checked < 6
                    ):
                        try:
                            await asyncio.sleep(random.uniform(2.5, 3.5))
                            mtproto_checked += 1
                            free = bool(await tg_client(CheckUsernameRequest(username=u)))
                            await save_checked_result(u, False, "live_picked" if free else "reserved_tg")
                            if free:
                                picked.append(u)
                        except FloodWaitError as e:
                            mtproto_cooldown_until = time.time() + e.seconds + 30
                            await save_checked_result(u, False, "live_web_only")
                            picked.append(u)
                        except Exception:
                            continue
                    else:
                        await save_checked_result(u, False, "live_web_only")
                        picked.append(u)

    return {
        "usernames": picked,
        "pool_remaining": await get_pool_size(),
    }

@app.get("/api/favorites")
async def get_favorites():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT username FROM favorites ORDER BY saved_at DESC") as cursor:
            rows = await cursor.fetchall()
            return {"favorites": [r[0] for r in rows]}

@app.post("/api/favorites")
async def add_favorite(item: FavoriteItem):
    u = item.username.lower().strip().lstrip("@")
    if not u:
        return {"ok": False}
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR IGNORE INTO favorites (username) VALUES (?)", (u,))
        await db.execute("INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, 'favorite')", (u,))
        await db.commit()
    return {"ok": True}

@app.delete("/api/favorites/{username}")
async def delete_favorite(username: str):
    u = username.lower().strip().lstrip("@")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM favorites WHERE username = ?", (u,))
        await db.commit()
    return {"ok": True}
