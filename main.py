import asyncio
import dataclasses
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

DB_PATH = "usernames_pool.db"
POOL_TARGET = 80
POOL_MAX_LIMIT = 15000
BG_DAILY_LIMIT_PER_SESSION = 120
GEMINI_MODELS = ["gemini-2.5-flash-lite", "gemini-3.5-flash-lite"]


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

bg_task: asyncio.Task | None = None
collector_status: str = "Инициализация..."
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
    return "Лимит ключа Gemini (резервный генератор активен)"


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


def generate_fallback_candidates(keyword: str = "", target_len: int = 6, amount: int = 60) -> list[str]:
    roots3 = [
        "ton", "pay", "dex", "sol", "bit", "dao", "vox", "lux", "zen", "neo",
        "lab", "hub", "box", "net", "app", "bot", "gem", "jet", "sky", "key",
        "fin", "cap", "nod", "saf", "grd", "flw", "cor", "lnk", "syn", "bas",
        "drp", "fnd", "bnk", "gat", "lom", "dox", "vel", "mir", "kae", "zol",
        "dar", "riv", "kal", "tal", "lor", "mez", "nor", "val", "rel",
    ]
    roots4 = [
        "cash", "coin", "swap", "mint", "node", "safe", "grid", "flow", "core",
        "link", "sync", "base", "drop", "pool", "fund", "bank", "gate", "lomi",
        "fast", "pure", "meta", "lovo", "nexa", "vora", "trix", "kora", "zera",
    ]
    syllables = [
        "ba", "be", "bi", "bo", "ca", "ce", "ci", "co", "da", "de", "di", "do",
        "fa", "fe", "fi", "fo", "ga", "ge", "gi", "go", "ka", "ke", "ki", "ko",
        "la", "le", "li", "lo", "lu", "ma", "me", "mi", "mo", "mu", "na", "ne",
        "ni", "no", "nu", "pa", "pe", "pi", "po", "ra", "re", "ri", "ro", "ru",
        "sa", "se", "si", "so", "su", "ta", "te", "ti", "to", "tu", "va", "ve",
        "vi", "vo", "za", "ze", "zi", "zo",
    ]
    endings = ["n", "r", "s", "l", "m", "x", "v", "k", "t", "o", "a", "i"]

    results: list[str] = []
    attempts = 0
    while len(results) < amount and attempts < amount * 40:
        attempts += 1
        if keyword:
            rem = target_len - len(keyword)
            if rem <= 0:
                cand = keyword[:target_len]
            elif rem == 1:
                cand = (keyword + random.choice(endings)) if random.random() < 0.7 else (random.choice(endings) + keyword)
            elif rem == 2:
                syl = random.choice(syllables)
                cand = (keyword + syl) if random.random() < 0.6 else (syl + keyword)
            elif rem == 3:
                r3 = random.choice(roots3)
                cand = (keyword + r3) if random.random() < 0.6 else (r3 + keyword)
            else:
                r4 = random.choice(roots4)
                cand = (keyword + r4)[:target_len]
        elif target_len == 5:
            cand = random.choice(syllables) + random.choice(syllables) + random.choice(endings)
        elif target_len == 6:
            if random.random() < 0.5:
                cand = random.choice(roots3) + random.choice(roots3)
            else:
                cand = random.choice(syllables) + random.choice(syllables) + random.choice(syllables)
        elif target_len == 7:
            if random.random() < 0.5:
                cand = random.choice(roots3) + random.choice(roots4)
            else:
                cand = random.choice(roots4) + random.choice(roots3)
        else:
            cand = random.choice(roots4) + random.choice(roots4)

        cand = cand.lower()
        if passes_local_quality_filter(cand, keyword=keyword, target_len=target_len) and cand not in results:
            results.append(cand)
    return results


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


async def filter_unknown_usernames(candidates: list[str]) -> list[str]:
    if not candidates:
        return []
    placeholders = ",".join("?" for _ in candidates)
    known: set[str] = set()
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            f"SELECT username FROM checked_usernames WHERE username IN ({placeholders})", tuple(candidates)
        ) as c1:
            known.update(r[0] for r in await c1.fetchall())
        async with db.execute(
            f"SELECT username FROM favorites WHERE username IN ({placeholders})", tuple(candidates)
        ) as c2:
            known.update(r[0] for r in await c2.fetchall())
    return [u for u in candidates if u not in known]


async def save_checked_result(username: str, is_free: bool, status_label: str, category: str = ""):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO checked_usernames (username, status) VALUES (?, ?)",
            (username, status_label),
        )
        if is_free and status_label == "free":
            await db.execute(
                "INSERT OR IGNORE INTO available_pool (username, length, category) VALUES (?, ?, ?)",
                (username, len(username), category),
            )
        await db.commit()


async def generate_batch_with_gemini(keyword: str = "", target_len: int = 6) -> list[str]:
    global collector_status, last_gemini_sample
    if not GEMINI_CLIENTS:
        fallback = generate_fallback_candidates(keyword=keyword, target_len=target_len, amount=60)
        if fallback:
            last_gemini_sample = fallback[:6]
        return fallback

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
        "lomi", "dox", "fin", "cap", "hold", "earn", "send", "fast", "pure", "meta",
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
        for model_name in GEMINI_MODELS:
            try:
                response = await client.aio.models.generate_content(
                    model=model_name,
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
                    continue
                if "404" in err_str or "NOT_FOUND" in err_str:
                    continue
                collector_status = f"Ошибка Gemini: {type(e).__name__}"
                break
        collector_status = rotate_gemini_key()

    fallback = generate_fallback_candidates(keyword=keyword, target_len=target_len, amount=60)
    if fallback:
        last_gemini_sample = fallback[:6]
        collector_status = "Резервный генератор — без лимитов"
    return fallback


async def check_stage1_http(http_client: httpx.AsyncClient, username: str) -> tuple[bool, str]:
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


async def check_stage2_mtproto(username: str, for_background: bool = False) -> tuple[bool, str]:
    global collector_status, last_tg_res

    while True:
        worker, wait_sec, reason = get_best_worker(for_background=for_background)
        if not worker or not worker.client:
            last_tg_res = f"{reason}:{wait_sec}s" if wait_sec else reason
            return False, reason

        try:
            delay = random.uniform(9.0, 14.0) if for_background else random.uniform(3.5, 5.5)
            await asyncio.sleep(delay)

            # 1. Проверяем, не занят ли юзернейм реальным человеком, каналом или ботом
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

            # 2. Проверяем через CheckUsernameRequest (отсекает Fragment и резерв Telegram)
            res = await worker.client(CheckUsernameRequest(username=username))
            is_free = res is True
            worker.batch_checks += 1
            if for_background:
                worker.daily_bg_checks += 1
            last_tg_res = f"w{worker.index}:{username}:{'free' if is_free else 'unavailable'}"

            if worker.batch_checks >= 15:
                worker.batch_checks = 0
                worker.cooldown_until = time.time() + 300
                collector_status = f"Сессия #{worker.index} на плановом отдыхе 5 мин..."

            return is_free, "free" if is_free else "unavailable_tg"
        except FloodWaitError as e:
            pause = e.seconds + 60
            worker.cooldown_until = time.time() + pause
            worker.batch_checks = 0
            collector_status = f"FloodWait на сессии #{worker.index} ({pause}с) — переключаемся..."
            last_tg_res = f"w{worker.index}:flood:{e.seconds}s"
            continue
        except Exception as e:
            last_tg_res = f"w{worker.index}:err:{type(e).__name__}"
            return False, "mtproto_err"


async def background_collector():
    global collector_status, web_passed_count
    await asyncio.sleep(2)

    if not SESSION_LIST:
        collector_status = "Ошибка: не задан SESSION_STRING / SESSION_STRINGS"
        return

    await init_tg_workers()
    active_count = sum(1 for w in workers if w.client is not None)
    if active_count == 0:
        collector_status = "Ошибка: ни одна сессия Telethon не авторизована"
        return

    priority_lengths = [6, 7, 6, 7, 8, 6, 7, 8]
    cycle = 0
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
        while True:
            try:
                current_pool = await get_pool_size()
                if current_pool >= POOL_TARGET or current_pool >= POOL_MAX_LIMIT:
                    collector_status = f"Пул готов ({current_pool}/{POOL_TARGET}) — бережём сессии, ждём расхода"
                    await asyncio.sleep(15)
                    continue

                worker, wait_sec, reason = get_best_worker(for_background=True)
                if worker is None:
                    if reason == "daily_budget":
                        collector_status = "Суточный лимит фоновых проверок исчерпан — ждём сброса суток"
                    elif wait_sec > 0:
                        collector_status = f"Ожидание паузы MTProto: {wait_sec} сек..."
                    else:
                        collector_status = "Нет активных сессий MTProto"
                    await asyncio.sleep(min(max(wait_sec, 10), 30))
                    continue

                target_len = priority_lengths[cycle % len(priority_lengths)]
                cycle += 1

                candidates = await generate_batch_with_gemini(target_len=target_len)
                if not candidates:
                    await asyncio.sleep(3)
                    continue

                key_info = f"Ключ {current_key_idx + 1}/{len(GEMINI_CLIENTS)}" if GEMINI_CLIENTS else "Локально"
                collector_status = (
                    f"Работает ({key_info}, сессия #{worker.index}) | "
                    f"Ищем {target_len} зн. | Пул {current_pool}/{POOL_TARGET}"
                )

                fresh_cands = await filter_unknown_usernames(candidates)
                if not fresh_cands:
                    await asyncio.sleep(1)
                    continue

                web_results = await asyncio.gather(*(check_stage1_http(http_client, u) for u in fresh_cands))
                for username, (passed_web, web_reason) in zip(fresh_cands, web_results):
                    if await get_pool_size() >= POOL_TARGET:
                        break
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
                collector_status = f"Ошибка цикла: {e}"
                await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bg_task
    await init_db()
    bg_task = asyncio.create_task(background_collector())
    yield
    if bg_task:
        bg_task.cancel()
    await close_tg_workers()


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
    clean_kw = params.keyword.lower().strip().lstrip("@")
    limit = max(1, min(params.count, 20))
    target_len = min(max(params.length, 5), 8)
    picked: list[str] = []

    if len(clean_kw) > 8:
        return {"error": "Максимальная длина ника — 8 символов!", "usernames": []}
    if clean_kw and len(clean_kw) > target_len:
        return {"error": "Ключевое слово длиннее выбранной длины!", "usernames": []}

    try:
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
    except Exception as e:
        return {
            "usernames": picked,
            "pool_remaining": 0,
            "error": f"Сломалась работа с базой данных: {type(e).__name__}: {e}",
        }

    if len(picked) < limit:
        worker, wait_sec, _ = get_best_worker(for_background=False)
        if worker is None:
            if wait_sec > 0:
                msg = f"Все сессии MTProto на паузе или во FloodWait — подождите {wait_sec} сек."
            elif not SESSION_LIST:
                msg = "Не заданы сессии Telegram (SESSION_STRINGS) — проверять свободные ники нечем."
            else:
                msg = "Ни одна сессия MTProto не авторизована — перевыпустите SESSION_STRINGS."
            return {
                "usernames": picked,
                "pool_remaining": await get_pool_size(),
                "error": msg if not picked else f"{msg} Выдали то, что уже было в пуле ({len(picked)} шт.).",
            }

        try:
            live_batch = await generate_batch_with_gemini(keyword=clean_kw, target_len=target_len)
        except Exception as e:
            return {
                "usernames": picked,
                "pool_remaining": await get_pool_size(),
                "error": f"Сломалась генерация вариантов: {type(e).__name__}: {e}",
            }

        raw_cands = [u for u in live_batch[:45] if u not in picked]
        fresh_candidates = await filter_unknown_usernames(raw_cands)

        if fresh_candidates:
            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
            try:
                async with httpx.AsyncClient(follow_redirects=True, headers=headers) as http_client:
                    web_results = await asyncio.gather(*(check_stage1_http(http_client, u) for u in fresh_candidates))

                    web_free_list = []
                    for u, (is_web_free, web_reason) in zip(fresh_candidates, web_results):
                        if not is_web_free:
                            await save_checked_result(u, False, web_reason)
                        else:
                            web_free_list.append(u)

                    mtproto_checked = 0
                    for u in web_free_list:
                        if len(picked) >= limit or mtproto_checked >= 8:
                            break
                        cur_worker, cur_wait, _ = get_best_worker(for_background=False)
                        if cur_worker is None:
                            if not picked:
                                wait_msg = (
                                    f"Сессия ушла в паузу/FloodWait во время проверки — подождите {cur_wait} сек."
                                    if cur_wait > 0
                                    else "Сессия MTProto недоступна во время проверки."
                                )
                                return {
                                    "usernames": picked,
                                    "pool_remaining": await get_pool_size(),
                                    "error": wait_msg,
                                }
                            break
                        mtproto_checked += 1
                        is_free, status_label = await check_stage2_mtproto(u, for_background=False)
                        if status_label not in ("cooldown", "no_client", "daily_budget"):
                            await save_checked_result(u, is_free, status_label, f"{target_len}_char")
                        if is_free:
                            picked.append(u)
            except Exception as e:
                return {
                    "usernames": picked,
                    "pool_remaining": await get_pool_size(),
                    "error": f"Сбой при проверке ников: {type(e).__name__}: {e}",
                }

    pool_left = await get_pool_size()
    if not picked:
        return {
            "usernames": [],
            "pool_remaining": pool_left,
            "error": (
                "Подходящих свободных ников сейчас не нашлось — сгенерированные варианты заняты, "
                "недоступны или на Fragment. Попробуйте другую длину, ключевое слово или повторите запрос."
            ),
        }

    return {
        "usernames": picked,
        "pool_remaining": pool_left,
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
