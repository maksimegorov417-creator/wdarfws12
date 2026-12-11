import asyncio
import dataclasses
import io
import json
import os
import random
import re
import time
from contextlib import asynccontextmanager

import aiosqlite
import asyncpg
import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from google import genai
from google.genai import types
from pydantic import BaseModel
from telethon import TelegramClient
from telethon.errors import FloodWaitError, UsernameInvalidError, UsernameNotOccupiedError
from telethon.sessions import StringSession
from telethon.tl.functions.account import CheckUsernameRequest
from telethon.tl.functions.contacts import ResolveUsernameRequest

API_ID = int(os.environ.get("API_ID", "2040"))
API_HASH = os.environ.get("API_HASH", "b18441a1ff607e10a989891a5462e627")

RAW_SESSION_STRINGS = os.environ.get("SESSION_STRINGS") or os.environ.get("SESSION_STRING", "")
SESSION_LIST = [s.strip() for s in RAW_SESSION_STRINGS.split(",") if s.strip()]

RAW_GEMINI_KEYS = os.environ.get("GEMINI_API_KEY", "")
GEMINI_KEYS = [k.strip() for k in RAW_GEMINI_KEYS.split(",") if k.strip()]
GEMINI_CLIENTS = [genai.Client(api_key=k) for k in GEMINI_KEYS]
current_key_idx = 0

DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
ADMIN_CHAT_ID = os.environ.get("ADMIN_CHAT_ID", "").strip()

DB_PATH = "usernames_pool.db"
FAV_BACKUP_PATH = "favorites_backup.json"
POOL_TARGET = 2000
POOL_MAX_LIMIT = 2000
BG_DAILY_LIMIT_PER_SESSION = 140
GEMINI_MODELS = ["gemini-2.5-flash-lite", "gemini-3.5-flash-lite"]

# База слов по категориям (атмосфера/эстетика/дерзость + IT/крипта/финансы + имена/короткие слова)
AESTHETIC_WORDS = [
    "love", "god", "soul", "mind", "sky", "moon", "star", "dark", "void", "zero",
    "king", "wild", "true", "gold", "fire", "ice", "wave", "vibe", "pure", "dream",
    "ghost", "saint", "royal", "neo", "apex", "lux", "zen", "sin", "toxic", "chaos",
    "cult", "aura", "noir", "grim", "doom", "rage", "haze", "mist", "ash", "fang",
    "wolf", "crow", "hawk", "fox", "lion", "bear", "lynx", "viper", "beast", " demon",
    "angel", "halo", "hex", "rift", "nova", "sol", "luna", "frost", "blaze", "spark",
]

TECH_FINANCE_WORDS = [
    "swap", "mint", "vault", "dex", "stake", "pool", "bridge", "grid", "node", "gate",
    "core", "cloud", "host", "proxy", "mesh", "link", "flux", "byte", "sync", "cash",
    "pay", "fin", "fund", "flow", "desk", "bank", "bit", "ton", "coin", "lock",
    "key", "safe", "drop", "hub", "lab", "net", "bot", "gem", "jet", "base",
    "peer", "zero", "hash", "block", "chain", "trade", "yield", "alpha", "beta", "omni",
]

EXTRA_SHORT_WORDS = [
    "mad", "raw", "cold", "hot", "fast", "slow", "high", "low", "deep", "lost",
    "free", "rare", "bold", "grim", "wick", "perk", "jinx", "vamp", " punk", "emo",
    "goth", "rave", "club", "zone", "mode", "shift", "drift", "pulse", "echo", "shade",
    "spark", "ember", "thorn", "blade", "crown", "throne", "realm", "order", "pact", "vow",
]

ALL_SEED_WORDS = [
    w.strip() for w in (AESTHETIC_WORDS + TECH_FINANCE_WORDS + EXTRA_SHORT_WORDS) if w.strip()
]

# Типичные обрезанные формы, которые хотим отсекать как кривые опечатки
TRUNCATED_BAD_FORMS = {
    "nod", "saf", "swp", "mnt", "vlt", "stk", "pln", "brdg", "grd", "gt", "cor",
    "cld", "hst", "prx", "msh", "lnk", "flx", "byt", "snc", "csh", "py", "fnd",
    "flw", "dsk", "bnk", "bt", "lck", "drp", "hb", "lb", "nt", "btz", "trd",
    "yld", "fr", "rr", "bld", "wck", "prk", "jnk", "vmp", "pnk", "gth", "rv",
    "clb", "zn", "md", "shft", "drft", "pls", "ch", "shd", "sprk", "mbr",
    "thrn", "bld", "crwn", "thrn", "rlm", "ordr", "pct", "vw",
}


@dataclasses.dataclass
class SessionWorker:
    index: int
    session_string: str
    client: TelegramClient | None = None
    cooldown_until: float = 0.0
    batch_checks: int = 0
    daily_bg_checks: int = 0
    day_bucket: int = 0

    def sync_day(self) -> None:
        today = int(time.time() // 86400)
        if self.day_bucket != today:
            self.day_bucket = today
            self.daily_bg_checks = 0


workers: list[SessionWorker] = [
    SessionWorker(index=i, session_string=s) for i, s in enumerate(SESSION_LIST)
]

pg_pool: asyncpg.Pool | None = None
bg_task: asyncio.Task | None = None
bot_poll_task: asyncio.Task | None = None
collector_status: str = "Init..."
web_passed_count: int = 0
last_tg_res: str = "idle"
last_http_debug: str = "none"
last_gemini_sample: list[str] = []
EMPTY_TG_DESC_TEXT: str | None = None
last_gemini_gen_ts: float = 0.0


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
        return f"Key rotated -> {current_key_idx + 1}/{len(GEMINI_CLIENTS)}"
    return "Gemini limit -> fallback generator active"


def get_best_worker(for_background: bool = False) -> tuple[SessionWorker | None, int, str]:
    now = time.time()
    connected = [w for w in workers if w.client and w.client.is_connected()]
    if not connected:
        return None, 0, "no_client"

    ready: list[SessionWorker] = []
    for w in connected:
        w.sync_day()
        if now < w.cooldown_until:
            continue
        if for_background and w.daily_bg_checks >= BG_DAILY_LIMIT_PER_SESSION:
            continue
        ready.append(w)

    if ready:
        ready.sort(key=lambda w: (w.batch_checks, w.daily_bg_checks, w.cooldown_until))
        return ready[0], 0, "ok"

    future_times = [w.cooldown_until for w in connected if w.cooldown_until > now]
    if future_times:
        return None, max(1, int(min(future_times) - now)), "cooldown"

    if for_background and all(w.daily_bg_checks >= BG_DAILY_LIMIT_PER_SESSION for w in connected):
        sec_to_reset = max(60, int(86400 - (now % 86400)))
        return None, sec_to_reset, "daily_budget"

    return None, 0, "no_client"


async def init_tg_workers() -> None:
    for w in workers:
        try:
            client = TelegramClient(
                StringSession(w.session_string),
                API_ID,
                API_HASH,
                device_model="PC 64bit",
                system_version="Windows 10",
                app_version="4.16.8",
            )
            await client.connect()
            if await client.is_user_authorized():
                w.client = client
            else:
                await client.disconnect()
        except Exception:
            w.client = None


async def close_tg_workers() -> None:
    for w in workers:
        if w.client:
            try:
                await w.client.disconnect()
            except Exception:
                pass


def is_typo_or_bad_shape(username: str) -> bool:
    # 1. Обрезанные формы известных слов
    if username in TRUNCATED_BAD_FORMS:
        return True
    # 2. Замена 'i' на 'y' в конце/середине коротких слов ради обхода занятости (например, vipy, prox, luvy)
    if re.search(r"[bcdfghjklmnpqrstvwxz]y$", username) and len(username) <= 6:
        return True
    # 3. Мусорные x/y/z/q в самом конце слова
    if username[-1] in ("x", "y", "z", "q"):
        return True
    # 4. Слишком много редких букв
    rare_count = sum(1 for ch in username if ch in ("x", "y", "z", "q", "w"))
    if rare_count > 1:
        return True
    # 5. Три одинаковые буквы подряд
    if re.search(r"(.)\1\1", username):
        return True
    return False


def passes_local_quality_filter(username: str, target_len: int = 0) -> bool:
    if not re.match(r"^[a-z][a-z0-9]{4,9}$", username):
        return False
    if target_len and 5 <= target_len <= 10 and len(username) != target_len:
        return False
    if is_typo_or_bad_shape(username):
        return False
    return True


def generate_fallback_candidates(target_len: int = 6, amount: int = 60) -> list[str]:
    clean_len = min(max(target_len, 5), 10)
    results: list[str] = []
    attempts = 0
    while len(results) < amount and attempts < amount * 80:
        attempts += 1
        a = random.choice(ALL_SEED_WORDS)
        b = random.choice(ALL_SEED_WORDS)
        c = random.choice(ALL_SEED_WORDS)
        cand = f"{a}{b}" if len(f"{a}{b}") <= clean_len else f"{a}{c}"
        cand = cand[:clean_len].lower()
        if passes_local_quality_filter(cand, target_len=clean_len) and cand not in results:
            results.append(cand)
    return results


def _read_local_favorites_backup() -> list[str]:
    if not os.path.exists(FAV_BACKUP_PATH):
        return []
    try:
        with open(FAV_BACKUP_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            seen: set[str] = set()
            out: list[str] = []
            for item in data:
                u = str(item or "").lower().strip().lstrip("@")
                if u and u not in seen:
                    seen.add(u)
                    out.append(u)
            return out
    except Exception:
        pass
    return []


def _write_local_favorites_backup(favs: list[str]) -> None:
    try:
        with open(FAV_BACKUP_PATH, "w", encoding="utf-8") as f:
            json.dump(favs, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


async def init_db() -> None:
    global pg_pool
    if DATABASE_URL:
        try:
            pg_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
            async with pg_pool.acquire() as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS available_pool (
                        username TEXT PRIMARY KEY,
                        length INTEGER,
                        category TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS checked_usernames (
                        username TEXT PRIMARY KEY,
                        status TEXT,
                        checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                    """
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS favorites (
                        username TEXT PRIMARY KEY,
                        saved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                    """
                )
                backup_favs = _read_local_favorites_backup()
                for u in backup_favs:
                    await conn.execute(
                        "INSERT INTO favorites (username) VALUES ($1) ON CONFLICT DO NOTHING", u
                    )
                    await conn.execute(
                        "INSERT INTO checked_usernames (username, status) VALUES ($1, 'favorite') ON CONFLICT DO NOTHING",
                        u,
                    )
            return
        except Exception as e:
            print(f"[DB] Postgres fallback to SQLite: {e}")
            pg_pool = None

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
        backup_favs = _read_local_favorites_backup()
        for u in backup_favs:
            await db.execute("INSERT OR IGNORE INTO favorites (username) VALUES (?)", (u,))
            await db.execute(
                "INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, 'favorite')", (u,)
            )
        await db.commit()


async def close_db() -> None:
    global pg_pool
    if pg_pool:
        await pg_pool.close()
        pg_pool = None


async def get_pool_size() -> int:
    if pg_pool:
        async with pg_pool.acquire() as conn:
            val = await conn.fetchval("SELECT COUNT(*) FROM available_pool")
            return int(val or 0)
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM available_pool") as cursor:
            row = await cursor.fetchone()
            return int(row[0]) if row else 0


async def get_checked_count() -> int:
    if pg_pool:
        async with pg_pool.acquire() as conn:
            val = await conn.fetchval("SELECT COUNT(*) FROM checked_usernames")
            return int(val or 0)
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM checked_usernames") as cursor:
            row = await cursor.fetchone()
            return int(row[0]) if row else 0


async def get_recent_checked(limit: int = 100) -> list[str]:
    if pg_pool:
        async with pg_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT username FROM checked_usernames ORDER BY checked_at DESC LIMIT $1", limit
            )
            return [r["username"] for r in rows]
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT username FROM checked_usernames ORDER BY checked_at DESC LIMIT ?", (limit,)
        ) as cursor:
            return [r[0] for r in await cursor.fetchall()]


async def filter_unknown_usernames(candidates: list[str]) -> list[str]:
    if not candidates:
        return []
    clean_cands = list(dict.fromkeys(u.lower().strip().lstrip("@") for u in candidates if u))
    if not clean_cands:
        return []

    known: set[str] = set()
    if pg_pool:
        async with pg_pool.acquire() as conn:
            r1 = await conn.fetch(
                "SELECT username FROM checked_usernames WHERE username = ANY($1::text[])", clean_cands
            )
            r2 = await conn.fetch(
                "SELECT username FROM favorites WHERE username = ANY($1::text[])", clean_cands
            )
            r3 = await conn.fetch(
                "SELECT username FROM available_pool WHERE username = ANY($1::text[])", clean_cands
            )
            for row in list(r1) + list(r2) + list(r3):
                known.add(row["username"])
    else:
        placeholders = ",".join("?" for _ in clean_cands)
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute(
                f"SELECT username FROM checked_usernames WHERE username IN ({placeholders})", tuple(clean_cands)
            ) as c1:
                known.update(r[0] for r in await c1.fetchall())
            async with db.execute(
                f"SELECT username FROM favorites WHERE username IN ({placeholders})", tuple(clean_cands)
            ) as c2:
                known.update(r[0] for r in await c2.fetchall())
            async with db.execute(
                f"SELECT username FROM available_pool WHERE username IN ({placeholders})", tuple(clean_cands)
            ) as c3:
                known.update(r[0] for r in await c3.fetchall())

    return [u for u in clean_cands if u not in known]


async def save_checked_result(username: str, is_free: bool, status_label: str, category: str = "") -> None:
    u = username.lower().strip().lstrip("@")
    if not u:
        return
    if pg_pool:
        async with pg_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO checked_usernames (username, status) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                u,
                status_label,
            )
            if is_free and status_label == "free":
                cur_pool = await conn.fetchval("SELECT COUNT(*) FROM available_pool")
                if int(cur_pool or 0) < POOL_MAX_LIMIT:
                    await conn.execute(
                        "INSERT INTO available_pool (username, length, category) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                        u,
                        len(u),
                        category,
                    )
        return

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, ?)",
            (u, status_label),
        )
        if is_free and status_label == "free":
            async with db.execute("SELECT COUNT(*) FROM available_pool") as cur:
                row = await cur.fetchone()
                cur_pool = int(row[0]) if row else 0
            if cur_pool < POOL_MAX_LIMIT:
                await db.execute(
                    "INSERT OR IGNORE INTO available_pool (username, length, category) VALUES (?, ?, ?)",
                    (u, len(u), category),
                )
        await db.commit()


async def get_favorites_list() -> list[str]:
    if pg_pool:
        async with pg_pool.acquire() as conn:
            rows = await conn.fetch("SELECT username FROM favorites ORDER BY saved_at DESC")
            favs = [r["username"] for r in rows]
            if favs:
                _write_local_favorites_backup(favs)
            return favs

    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT username FROM favorites ORDER BY saved_at DESC") as cursor:
            favs = [r[0] for r in await cursor.fetchall()]
            if favs:
                _write_local_favorites_backup(favs)
            return favs


async def add_favorite_db(username: str) -> list[str]:
    u = username.lower().strip().lstrip("@")
    if not u:
        return await get_favorites_list()

    if pg_pool:
        async with pg_pool.acquire() as conn:
            await conn.execute("INSERT INTO favorites (username) VALUES ($1) ON CONFLICT DO NOTHING", u)
            await conn.execute(
                "INSERT INTO checked_usernames (username, status) VALUES ($1, 'favorite') ON CONFLICT DO NOTHING", u
            )
    else:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("INSERT OR IGNORE INTO favorites (username) VALUES (?)", (u,))
            await db.execute(
                "INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, 'favorite')", (u,)
            )
            await db.commit()

    favs = await get_favorites_list()
    _write_local_favorites_backup(favs)
    return favs


async def delete_favorite_db(username: str) -> list[str]:
    u = username.lower().strip().lstrip("@")
    if not u:
        return await get_favorites_list()

    if pg_pool:
        async with pg_pool.acquire() as conn:
            await conn.execute("DELETE FROM favorites WHERE username = $1", u)
    else:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("DELETE FROM favorites WHERE username = ?", (u,))
            await db.commit()

    favs = await get_favorites_list()
    _write_local_favorites_backup(favs)
    return favs


async def generate_batch_with_gemini(target_len: int = 6) -> list[str]:
    global collector_status, last_gemini_sample, last_gemini_gen_ts
    clean_len = min(max(target_len, 5), 10)

    # Не чаще 1 раза в ~2 минуты (120 сек) для бережного расхода квот
    now = time.time()
    if last_gemini_gen_ts > 0 and (now - last_gemini_gen_ts) < 120:
        sleep_left = int(120 - (now - last_gemini_gen_ts))
        await asyncio.sleep(min(max(sleep_left, 1), 15))

    if not GEMINI_CLIENTS:
        last_gemini_gen_ts = time.time()
        fallback = generate_fallback_candidates(target_len=clean_len, amount=60)
        if fallback:
            last_gemini_sample = fallback[:6]
        return fallback

    recent_words = await get_recent_checked(100)
    avoid_block = (
        f"Do NOT repeat any of these recently generated/checked names: {', '.join(recent_words)}."
        if recent_words
        else ""
    )

    picked_seeds = random.sample(ALL_SEED_WORDS, k=min(18, len(ALL_SEED_WORDS)))
    seeds_str = ", ".join(picked_seeds)

    prompt = f"""Create 50 clean, catchy, pronounceable Telegram usernames of STRICT length {clean_len} characters (lowercase a-z only).
Combine and remix seed words from this mix (aesthetic/edgy/slang + IT/crypto/finance): [{seeds_str}] or pair them with other crisp English words/roots.
Style goal: memorable, punchy, modern usernames (like darknode, mintvibe, voidswap, zeroflux, lunapay, soulgrid, hazebox).
Rules:
- Exactly {clean_len} letters long, lowercase English letters a-z only.
- Do NOT output truncated word fragments (like nod, saf, swp, mnt) or artificial 'y' swaps for 'i' just to bypass taken names, or ugly trailing x/y/z/q typos.
- Slang, edgy, dark, or bold words are fine; keep combinations readable and smooth.
- {avoid_block}
- Return ONLY a JSON array of strings."""

    safety_settings = [
        types.SafetySetting(
            category=types.HarmCategory.HARM_CATEGORY_HARASSMENT,
            threshold=types.HarmBlockThreshold.BLOCK_NONE,
        ),
        types.SafetySetting(
            category=types.HarmCategory.HARM_CATEGORY_HATE_SPEECH,
            threshold=types.HarmBlockThreshold.BLOCK_NONE,
        ),
    ]

    for _ in range(len(GEMINI_CLIENTS)):
        client = get_active_gemini()
        for model_name in GEMINI_MODELS:
            try:
                last_gemini_gen_ts = time.time()
                response = await client.aio.models.generate_content(
                    model=model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        temperature=1.0,
                        safety_settings=safety_settings,
                    ),
                )
                raw_text = response.text or "[]"
                raw_list = json.loads(raw_text)
                cleaned: list[str] = []
                if isinstance(raw_list, list):
                    for item in raw_list:
                        if not isinstance(item, str):
                            continue
                        u = item.lower().strip().lstrip("@")
                        if passes_local_quality_filter(u, target_len=clean_len):
                            cleaned.append(u)
                unique_cleaned = list(dict.fromkeys(cleaned))
                if unique_cleaned:
                    last_gemini_sample = unique_cleaned[:6]
                    return unique_cleaned
            except Exception as e:
                err_str = str(e)
                if "429" in err_str or "RESOURCE_EXHAUSTED" in err_str or "Quota" in err_str:
                    continue
                if "404" in err_str or "NOT_FOUND" in err_str:
                    continue
                collector_status = f"Gemini err: {type(e).__name__}"
                break
        collector_status = rotate_gemini_key()

    fallback = generate_fallback_candidates(target_len=clean_len, amount=60)
    if fallback:
        last_gemini_sample = fallback[:6]
        collector_status = "Fallback generator active"
    return fallback


async def check_stage1_http(http_client: httpx.AsyncClient, username: str) -> tuple[bool, str]:
    global last_http_debug, EMPTY_TG_DESC_TEXT
    try:
        s = chr(47)
        if EMPTY_TG_DESC_TEXT is None:
            dummy_url = "https:" + s + s + "t.me" + s + "zzz_empty_probe_9918273"
            dummy_resp = await http_client.get(dummy_url, timeout=5.0)
            d_match = re.search(r'class="tgme_page_description"[^>]*>(.*?)</div>', dummy_resp.text, re.DOTALL)
            d_raw = re.sub(r"<[^>]+>", "", d_match.group(1)).strip() if d_match else ""
            EMPTY_TG_DESC_TEXT = d_raw.replace("zzz_empty_probe_9918273", "{user}")

        await asyncio.sleep(random.uniform(2.0, 4.0))
        tg_url = "https:" + s + s + "t.me" + s + username
        tg_resp = await http_client.get(tg_url, timeout=5.0)
        html_tg = tg_resp.text

        if "fragment.com" in html_tg.lower():
            last_http_debug = f"@{username}|fragment_in_tg"
            return False, "fragment_tg"

        has_photo = 'class="tgme_page_photo_image"' in html_tg
        desc_match = re.search(r'class="tgme_page_description"[^>]*>(.*?)</div>', html_tg, re.DOTALL)
        desc_text = re.sub(r"<[^>]+>", "", desc_match.group(1)).strip() if desc_match else ""
        normalized_desc = desc_text.replace(username, "{user}")
        has_real_desc = bool(desc_text) and normalized_desc != EMPTY_TG_DESC_TEXT

        extra_match = re.search(r'class="tgme_page_extra"[^>]*>(.*?)</div>', html_tg, re.DOTALL)
        extra_text = extra_match.group(1).strip().lower() if extra_match else ""

        last_http_debug = f"@{username}|ph:{has_photo}|ds:{has_real_desc}|ex:{extra_text[:25]}"

        if has_photo or has_real_desc:
            return False, "taken_web"

        if extra_text and any(
            w in extra_text
            for w in ("subscriber", "member", "online", "recently", "bot", "month", "week", "seen", "channel", "group")
        ):
            return False, "taken_web"

        return True, "web_ok"
    except Exception as e:
        last_http_debug = f"@{username}|err:{type(e).__name__}"
        return False, "web_err"


async def check_stage2_mtproto(username: str, for_background: bool = True) -> tuple[bool, str]:
    global collector_status, last_tg_res

    while True:
        worker, wait_sec, reason = get_best_worker(for_background=for_background)
        if not worker or not worker.client:
            last_tg_res = f"{reason}:{wait_sec}s" if wait_sec else reason
            return False, reason

        try:
            delay = random.uniform(12.0, 18.0) if for_background else random.uniform(6.0, 9.0)
            await asyncio.sleep(delay)

            # 1. Отсеиваем реальных пользователей/каналы/ботов
            try:
                resolved = await worker.client(ResolveUsernameRequest(username=username))
                if resolved and (getattr(resolved, "users", None) or getattr(resolved, "chats", None)):
                    worker.batch_checks += 1
                    if for_background:
                        worker.daily_bg_checks += 1
                    last_tg_res = f"w{worker.index}:{username}:taken_peer"
                    return False, "taken_peer"
            except UsernameNotOccupiedError:
                pass
            except UsernameInvalidError:
                return False, "invalid_tg"

            # 2. Финальная проверка через CheckUsernameRequest
            res = await worker.client(CheckUsernameRequest(username=username))
            is_free = res is True
            worker.batch_checks += 1
            if for_background:
                worker.daily_bg_checks += 1
            last_tg_res = f"w{worker.index}:{username}:{'free' if is_free else 'unavailable'}"

            if worker.batch_checks >= 15:
                worker.batch_checks = 0
                worker.cooldown_until = time.time() + 300
                collector_status = f"Session #{worker.index} rest 5m"

            return is_free, "free" if is_free else "unavailable_tg"
        except FloodWaitError as e:
            pause = int(e.seconds) + 30
            worker.cooldown_until = time.time() + pause
            worker.batch_checks = 0
            collector_status = f"Session #{worker.index} sleep {pause}s (FloodWait)"
            last_tg_res = f"w{worker.index}:flood:{e.seconds}s"
            continue
        except Exception as e:
            last_tg_res = f"w{worker.index}:err:{type(e).__name__}"
            return False, "mtproto_err"


async def background_collector() -> None:
    global collector_status, web_passed_count
    await asyncio.sleep(2)

    if not SESSION_LIST:
        collector_status = "No SESSION_STRINGS set"
        return

    await init_tg_workers()
    active_count = sum(1 for w in workers if w.client is not None)
    if active_count == 0:
        collector_status = "No authorized Telethon session"
        return

    priority_lengths = [6, 7, 8, 6, 7, 9, 6, 8, 10]
    cycle = 0
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )
    }

    async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
        while True:
            try:
                current_pool = await get_pool_size()
                if current_pool >= POOL_TARGET:
                    collector_status = f"Pool full ({current_pool}/{POOL_TARGET}) — sleeping"
                    await asyncio.sleep(30)
                    continue

                worker, wait_sec, reason = get_best_worker(for_background=True)
                if worker is None:
                    if reason == "daily_budget":
                        collector_status = "Daily session budget reached — waiting next day"
                    elif wait_sec > 0:
                        mins = max(1, wait_sec // 60)
                        collector_status = f"Sessions resting (~{mins}m left) — pool serves ready items"
                    else:
                        collector_status = "No active MTProto session"
                    await asyncio.sleep(min(max(wait_sec, 15), 60))
                    continue

                target_len = priority_lengths[cycle % len(priority_lengths)]
                cycle += 1

                candidates = await generate_batch_with_gemini(target_len=target_len)
                if not candidates:
                    await asyncio.sleep(5)
                    continue

                fresh_cands = await filter_unknown_usernames(candidates)
                if not fresh_cands:
                    await asyncio.sleep(3)
                    continue

                collector_status = (
                    f"Active (s#{worker.index}, len {target_len}) | Pool {current_pool}/{POOL_TARGET}"
                )

                for username in fresh_cands:
                    if await get_pool_size() >= POOL_TARGET:
                        break
                    cur_w, _, cur_reason = get_best_worker(for_background=True)
                    if cur_w is None or cur_reason in ("cooldown", "daily_budget", "no_client"):
                        break

                    passed_web, web_reason = await check_stage1_http(http_client, username)
                    if not passed_web:
                        await save_checked_result(username, False, web_reason)
                        continue

                    web_passed_count += 1
                    is_free, status_label = await check_stage2_mtproto(username, for_background=True)
                    if status_label in ("cooldown", "no_client", "daily_budget"):
                        break

                    await save_checked_result(username, is_free, status_label, f"{target_len}_char")
            except asyncio.CancelledError:
                break
            except Exception as e:
                collector_status = f"Loop err: {type(e).__name__}"
                await asyncio.sleep(10)


async def _send_bot_document(chat_id: int | str, filename: str, content_bytes: bytes, caption: str) -> None:
    if not BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument"
    files = {"document": (filename, io.BytesIO(content_bytes), "application/json")}
    data = {"chat_id": str(chat_id), "caption": caption}
    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(url, data=data, files=files)


async def _send_bot_message(chat_id: int | str, text: str) -> None:
    if not BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient(timeout=10.0) as client:
        await client.post(url, json={"chat_id": str(chat_id), "text": text})


async def bot_export_polling() -> None:
    if not BOT_TOKEN:
        return
    offset: int | None = None
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates"
    async with httpx.AsyncClient(timeout=35.0) as client:
        while True:
            try:
                params: dict[str, int | str] = {"timeout": 25}
                if offset is not None:
                    params["offset"] = offset
                resp = await client.get(url, params=params)
                payload = resp.json()
                if payload.get("ok") and isinstance(payload.get("result"), list):
                    for upd in payload["result"]:
                        offset = int(upd["update_id"]) + 1
                        msg = upd.get("message") or {}
                        text = (msg.get("text") or "").strip()
                        chat = msg.get("chat") or {}
                        chat_id = chat.get("id")
                        if not chat_id:
                            continue
                        if ADMIN_CHAT_ID and str(chat_id) != ADMIN_CHAT_ID:
                            continue
                        if text.startswith("/export"):
                            favs = await get_favorites_list()
                            raw_json = json.dumps(favs, ensure_ascii=False, indent=2).encode("utf-8")
                            await _send_bot_document(
                                chat_id=chat_id,
                                filename="favorites_backup.json",
                                content_bytes=raw_json,
                                caption=f"Бэкап избранного: {len(favs)} шт.",
                            )
                        elif text.startswith("/start"):
                            await _send_bot_message(
                                chat_id=chat_id,
                                text="Команды:\n/export — скачать файл со списком избранных ников.",
                            )
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bg_task, bot_poll_task
    await init_db()
    bg_task = asyncio.create_task(background_collector())
    if BOT_TOKEN:
        bot_poll_task = asyncio.create_task(bot_export_polling())
    yield
    if bg_task:
        bg_task.cancel()
    if bot_poll_task:
        bot_poll_task.cancel()
    await close_tg_workers()
    await close_db()


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def index():
    if os.path.exists("index.html"):
        return FileResponse("index.html")
    return {"status": "ok", "pool_size": await get_pool_size()}


@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    _, wait_sec, _ = get_best_worker(for_background=False)
    return {
        "status": "ok",
        "storage": "postgres" if pg_pool else "sqlite+backup",
        "collector": collector_status,
        "gemini_keys_loaded": len(GEMINI_CLIENTS),
        "sessions_total": len(workers),
        "sessions_ready_now": sum(
            1 for w in workers if w.client and w.client.is_connected() and time.time() >= w.cooldown_until
        ),
        "pool_size": await get_pool_size(),
        "pool_target": POOL_TARGET,
        "total_checked": await get_checked_count(),
        "web_passed": web_passed_count,
        "mtproto_wait_sec": wait_sec,
        "last_tg_res": last_tg_res,
        "last_http_debug": last_http_debug,
        "last_gemini_sample": last_gemini_sample,
    }


@app.post("/api/search")
async def search_usernames(params: SearchParams):
    limit = max(1, min(params.count, 8))
    target_len = min(max(params.length, 5), 10)
    picked: list[str] = []

    try:
        if pg_pool:
            async with pg_pool.acquire() as conn:
                rows = await conn.fetch(
                    """
                    WITH chosen AS (
                        SELECT username
                        FROM available_pool
                        WHERE length = $1
                        ORDER BY RANDOM()
                        LIMIT $2
                    )
                    DELETE FROM available_pool
                    WHERE username IN (SELECT username FROM chosen)
                    RETURNING username
                    """,
                    target_len,
                    limit,
                )
                picked = [r["username"] for r in rows]
        else:
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute(
                    "SELECT username FROM available_pool WHERE length = ? ORDER BY RANDOM() LIMIT ?",
                    (target_len, limit),
                ) as cursor:
                    picked = [r[0] for r in await cursor.fetchall()]

                if picked:
                    placeholders = ",".join("?" for _ in picked)
                    await db.execute(
                        f"DELETE FROM available_pool WHERE username IN ({placeholders})", tuple(picked)
                    )
                    await db.commit()
    except Exception as e:
        return {
            "usernames": [],
            "pool_remaining": 0,
            "error": f"Ошибка базы данных: {type(e).__name__}: {e}",
        }

    pool_left = await get_pool_size()
    if not picked:
        _, wait_sec, reason = get_best_worker(for_background=False)
        if wait_sec > 0 or reason == "cooldown":
            mins = max(1, wait_sec // 60)
            msg = (
                f"Готовых ников длины {target_len} в пуле сейчас нет, а сессии отдыхают "
                f"(~{mins} мин). Попробуйте другую длину или зайдите чуть позже."
            )
        else:
            msg = (
                f"Готовых ников длины {target_len} в пуле пока нет — фоновый сборщик добирает их "
                f"в безопасном режиме. Попробуйте другую длину или повторите через пару минут."
            )
        return {
            "usernames": [],
            "pool_remaining": pool_left,
            "error": msg,
        }

    return {
        "usernames": picked,
        "pool_remaining": pool_left,
    }


@app.get("/api/favorites")
async def get_favorites():
    favs = await get_favorites_list()
    return {"favorites": favs}


@app.post("/api/favorites")
async def add_favorite(item: FavoriteItem):
    u = item.username.lower().strip().lstrip("@")
    if not u:
        return {"ok": False, "favorites": await get_favorites_list()}
    favs = await add_favorite_db(u)
    return {"ok": True, "favorites": favs}


@app.delete("/api/favorites/{username}")
async def delete_favorite(username: str):
    u = username.lower().strip().lstrip("@")
    favs = await delete_favorite_db(u)
    return {"ok": True, "favorites": favs}
