import asyncio
import random
import string
import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from pydantic import BaseModel

app = FastAPI()

class SearchParams(BaseModel):
    keyword: str = ""
    length: int = 6
    mode: str = "letters"
    count: int = 8

VOWELS = "aeiou"
CONSONANTS = "bcdfghjklmnprstvw"

def make_readable_chunk(chunk_len: int, start_with_vowel: bool = False) -> str:
    res = []
    use_vowel = start_with_vowel
    for _ in range(chunk_len):
        if use_vowel:
            res.append(random.choice(VOWELS))
        else:
            res.append(random.choice(CONSONANTS))
        use_vowel = not use_vowel
    return "".join(res)

def generate_candidates(keyword: str, length: int, mode: str, amount: int = 24):
    keyword = keyword.lower().strip().lstrip("@")
    candidates = set()
    
    for _ in range(amount * 8):
        if len(candidates) >= amount:
            break
            
        rem = length - len(keyword)
        if rem < 0:
            break
        if rem == 0:
            candidates.add(keyword)
            break

        if not keyword:
            if mode == "numbers":
                num_len = random.choice([1, 2]) if length > 5 else 1
                word_part = make_readable_chunk(length - num_len, random.choice([True, False]))
                num_part = "".join(random.choices(string.digits, k=num_len))
                cand = word_part + num_part
            else:
                cand = make_readable_chunk(length, random.choice([True, False]))
        else:
            if mode == "numbers":
                pad = "".join(random.choices(string.digits, k=rem))
                cand = keyword + pad
            else:
                put_after = random.choice([True, False])
                if put_after:
                    last_is_vowel = keyword[-1] in VOWELS
                    pad = make_readable_chunk(rem, start_with_vowel=not last_is_vowel)
                    cand = keyword + pad
                else:
                    first_is_vowel = keyword[0] in VOWELS
                    start_vowel = not first_is_vowel if rem % 2 == 1 else first_is_vowel
                    pad = make_readable_chunk(rem, start_with_vowel=start_vowel)
                    cand = pad + keyword

        candidates.add(cand)
        
    return list(candidates)

async def check_one(client: httpx.AsyncClient, username: str) -> str | None:
    try:
        s = chr(47)
        tg_url = "https:" + s + s + "t.me" + s + username
        tg_resp = await client.get(tg_url, timeout=3.0)
        if 'class="tgme_page_extra"' in tg_resp.text:
            return None

        try:
            frag_url = "https:" + s + s + "fragment.com" + s + "username" + s + username
            frag_resp = await client.get(frag_url, timeout=3.0)
            if "Address unavailable" not in frag_resp.text:
                return None
        except Exception:
            pass

        return username
    except Exception:
        return None




@app.get("/")
async def index():
    return FileResponse("index.html")

@app.post("/api/search")
async def search_usernames(params: SearchParams):
    clean_kw = params.keyword.strip().lstrip("@")
    if len(clean_kw) > params.length:
        return {"error": "Ключевое слово длиннее выбранной длины!"}

    candidates = generate_candidates(clean_kw, params.length, params.mode, amount=24)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    
    async with httpx.AsyncClient(follow_redirects=True, headers=headers) as client:
        tasks = [check_one(client, u) for u in candidates]
        results = await asyncio.gather(*tasks)

    free_usernames = [u for u in results if u is not None][:params.count]
    return {"usernames": free_usernames}
