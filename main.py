import os
import io
import glob
import time
import shutil
import datetime
import hashlib
import threading
import sqlite3
import re
import gc
import html
import zipfile
import urllib.parse
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup
from fastapi import FastAPI, UploadFile, File, HTTPException
import uvicorn
import psutil

try:
    from PIL import Image
    _PIL_AVAILABLE = True
except Exception:
    _PIL_AVAILABLE = False

app = FastAPI()

START_TIME = time.time()
CURRENT_PUBLIC_IP = None

# =====================================================================
# CONFIGURATION
# =====================================================================
TG_BOT_TOKEN = "8403175184:AAFLZY6yHWNb8DxvZ8ZmdZIKw6ZuTebc8aA"
TG_CHAT_ID = "6519226948"

# Dedicated Cross-Seed Bot & Chat
CROSS_SEED_BOT_TOKEN = os.environ.get(
    "CROSS_SEED_BOT_TOKEN",
    "9028920992:AAESSceWii2a8zU1bplG1u7CokzZwkNZkA4",
)
CROSS_SEED_CHAT_ID = os.environ.get("CROSS_SEED_CHAT_ID", TG_CHAT_ID)

# Supabase & Pornolab config (Render Env Vars)
CROSS_SEED_SB_URL = os.environ.get(
    "CROSS_SEED_SB_URL",
    "https://bgyuinewrpmsjfidhspi.supabase.co",
).rstrip("/")
CROSS_SEED_SB_KEY = os.environ.get("CROSS_SEED_SB_KEY", "")
PRIVATE_TRACKER_SEARCH_URL = os.environ.get(
    "PRIVATE_TRACKER_SEARCH_URL",
    "https://pornolab.net/forum/tracker.php",
)
PRIVATE_TRACKER_COOKIE = os.environ.get("PRIVATE_TRACKER_COOKIE", "")
PRIVATE_TRACKER_PARAM = os.environ.get("PRIVATE_TRACKER_PARAM", "nm")

# RSS Feed URL (Set PRIVATE_TRACKER_RSS_URL in Render Env Vars if custom feed)
PRIVATE_TRACKER_RSS_URL = os.environ.get(
    "PRIVATE_TRACKER_RSS_URL",
    "https://pornolab.net/forum/rss.php",
).strip()

CROSS_SEED_CYCLE_SECONDS = 21600      # Har 6 ghante
CROSS_SEED_GAP_SECONDS = 5.0          # Har torrent ke beech 5s gap
CROSS_SEED_SIZE_TOLERANCE_GB = 1.5
CROSS_SEED_MAX_AGE_DAYS = 30          # DB push date (date_added_on) se 30 din baad FALSE auto-skip

# Auto .torrent downloader (40/day IST 09:00 AM reset, skip last Fri & last Sat)
TORRENT_DL_POLL_SECONDS = 900         # Har 15 min mein quota/queue check (RAM-light)
TORRENT_DL_DAILY_CAP = 40             # 10 slots daily reserve/freeleech ke liye safe
TORRENT_DL_GAP_SECONDS = 2.0
IST_TZ = ZoneInfo("Asia/Kolkata")

# 15-Min RSS Feed Watcher (New items only, RAM-safe)
RSS_INTERVAL_SECONDS = 900            # Har 15 mins
RSS_SEED_EXISTING_ON_BOOT = True      # Deploy ke waqt jo pehle se feed mein hai usko silent baseline mark kare
DEPLOY_BOOT_TIME = time.time()

# 15-Min 10GB+ Direct .torrent + Cover + Size Alerter (Zero extra env vars)
BIG_TORRENT_MIN_GB = 10.0
BIG_TORRENT_INTERVAL_SECONDS = 900    # Har 15 mins
BIG_TORRENT_MAX_PER_CYCLE = 8

BLOCKED_RES_PATTERN = re.compile(
    r"(?<!\d)(?:360|480|540|560|720)\s*p(?![a-z0-9])|(?<!\d)(?:360|480|540|560|720)\s*[x×/]\s*\d+",
    re.IGNORECASE,
)

TRACKER_INTERVAL_SECONDS = 1800       # 30 mins
JOB_INTERVAL_SECONDS = 10800          # 3 Hours (10800s)
DB_FILE = "jobs_cache.db"
META_DIR = "meta_cache"

os.makedirs(META_DIR, exist_ok=True)
_DL_BATCH_LOCK = threading.Lock()
_DB_LOCK = threading.Lock()

# CPU metric baseline initialize
psutil.cpu_percent(interval=None)


def _make_isolated_session(headers: dict | None = None, pool_size: int = 10) -> requests.Session:
    """Har worker ke liye alag connection-pooled session taaki sockets mix na hon."""
    s = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST", "PATCH", "DELETE"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        pool_connections=pool_size,
        pool_maxsize=pool_size,
        max_retries=retry,
    )
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    if headers:
        s.headers.update(headers)
    return s


# =====================================================================
# DATABASE & RETENTION (SQLITE FOR JOBS & RSS DEDUPE)
# =====================================================================
def init_db():
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("""
            CREATE TABLE IF NOT EXISTS seen_jobs (
                job_id TEXT PRIMARY KEY,
                source TEXT,
                title TEXT,
                posted_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        c.execute("""
            CREATE TABLE IF NOT EXISTS seen_rss (
                item_key TEXT PRIMARY KEY,
                title TEXT,
                seen_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        conn.close()

def cleanup_old_seen_jobs():
    try:
        with _DB_LOCK:
            conn = sqlite3.connect(DB_FILE)
            c = conn.cursor()
            c.execute("DELETE FROM seen_jobs WHERE posted_at < datetime('now', '-2 days')")
            conn.commit()
            conn.close()
    except Exception as e:
        print(f"[DB-CLEAN] Error: {e}")

def cleanup_old_seen_rss():
    try:
        with _DB_LOCK:
            conn = sqlite3.connect(DB_FILE)
            c = conn.cursor()
            c.execute("DELETE FROM seen_rss WHERE seen_at < datetime('now', '-3 days')")
            conn.commit()
            conn.close()
    except Exception as e:
        print(f"[RSS-DB-CLEAN] Error: {e}")

def is_job_seen(job_id: str) -> bool:
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("SELECT 1 FROM seen_jobs WHERE job_id = ?", (job_id,))
        row = c.fetchone()
        conn.close()
        return row is not None

def mark_job_seen(job_id: str, source: str, title: str):
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("INSERT OR IGNORE INTO seen_jobs (job_id, source, title) VALUES (?, ?, ?)", (job_id, source, title))
        conn.commit()
        conn.close()

def is_rss_seen(item_key: str) -> bool:
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("SELECT 1 FROM seen_rss WHERE item_key = ?", (item_key,))
        row = c.fetchone()
        conn.close()
        return row is not None

def mark_rss_seen(item_key: str, title: str):
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("INSERT OR IGNORE INTO seen_rss (item_key, title) VALUES (?, ?)", (item_key, title))
        conn.commit()
        conn.close()

def send_telegram_msg(msg: str, bot_token: str = TG_BOT_TOKEN, chat_id: str = TG_CHAT_ID):
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": msg,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    tg_sess = _make_isolated_session(pool_size=4)
    try:
        for attempt in range(3):
            try:
                r = tg_sess.post(url, json=payload, timeout=12)
                if r.status_code == 200:
                    return True
                print(f"[TG] Error code: {r.status_code} | {r.text[:120]}")
            except Exception as e:
                print(f"[TG] Attempt {attempt+1}/3 failed: {e}")
                time.sleep(2)
        return False
    finally:
        tg_sess.close()

def send_telegram_document(file_path: str, caption: str, bot_token: str = CROSS_SEED_BOT_TOKEN, chat_id: str = CROSS_SEED_CHAT_ID) -> bool:
    url = f"https://api.telegram.org/bot{bot_token}/sendDocument"
    tg_sess = _make_isolated_session(pool_size=2)
    try:
        for attempt in range(3):
            try:
                with open(file_path, "rb") as f:
                    r = tg_sess.post(
                        url,
                        data={"chat_id": chat_id, "caption": caption[:1024]},
                        files={"document": (os.path.basename(file_path), f, "application/x-bittorrent")},
                        timeout=60,
                    )
                if r.status_code == 200:
                    return True
                print(f"[TG-DOC] Error code: {r.status_code} | {r.text[:150]}")
            except Exception as e:
                print(f"[TG-DOC] Attempt {attempt+1}/3 failed: {e}")
                time.sleep(2)
        return False
    finally:
        tg_sess.close()

# =====================================================================
# IP WATCHDOG THREAD (MULTI-SOURCE FALLBACK)
# =====================================================================
def get_outbound_ip():
    services = [
        "https://api.ipify.org",
        "https://ifconfig.me/ip",
        "https://icanhazip.com"
    ]
    ip_sess = _make_isolated_session(pool_size=4)
    try:
        for url in services:
            try:
                res = ip_sess.get(url, timeout=7)
                if res.status_code == 200:
                    ip_clean = res.text.strip()
                    if ip_clean and len(ip_clean) <= 45:
                        return ip_clean
            except Exception:
                continue
        return None
    finally:
        ip_sess.close()

def ip_watchdog_loop():
    global CURRENT_PUBLIC_IP
    time.sleep(8)
    while True:
        fresh_ip = get_outbound_ip()
        if fresh_ip:
            if CURRENT_PUBLIC_IP is None:
                CURRENT_PUBLIC_IP = fresh_ip
                print(f"[WATCHDOG] Outbound IP: {fresh_ip}")
                send_telegram_msg(f"🚀 <b>Render Container Booted!</b>\nPublic IP: <code>{fresh_ip}</code>")
            elif fresh_ip != CURRENT_PUBLIC_IP:
                old_ip = CURRENT_PUBLIC_IP
                CURRENT_PUBLIC_IP = fresh_ip
                print(f"[WATCHDOG] IP Changed: {old_ip} -> {fresh_ip}")
                send_telegram_msg(f"⚠️ <b>IP Changed!</b>\nOld: <code>{old_ip}</code>\nNew: <code>{fresh_ip}</code>\n<i>Verify tracker profile if needed.</i>")
        time.sleep(180)  # Check every 3 mins

# =====================================================================
# BENCODE PARSER
# =====================================================================
def bdecode(data):
    def decode_item(idx):
        char = data[idx:idx+1]
        if char == b'i':
            idx += 1
            end = data.index(b'e', idx)
            return int(data[idx:end]), end + 1
        elif char == b'l':
            idx += 1
            res = []
            while data[idx:idx+1] != b'e':
                item, idx = decode_item(idx)
                res.append(item)
            return res, idx + 1
        elif char == b'd':
            idx += 1
            res = {}
            while data[idx:idx+1] != b'e':
                key, idx = decode_item(idx)
                val, idx = decode_item(idx)
                res[key.decode('utf-8', errors='ignore')] = val
            return res, idx + 1
        elif char.isdigit():
            colon = data.index(b':', idx)
            length = int(data[idx:colon])
            start = colon + 1
            return data[start:start+length], start + length
        else:
            raise ValueError(f"Invalid byte at index {idx}")
    res, _ = decode_item(0)
    return res

def bencode(data):
    if isinstance(data, int):
        return f"i{data}e".encode('ascii')
    elif isinstance(data, (str, bytes)):
        if isinstance(data, str):
            data = data.encode('utf-8')
        return f"{len(data)}:".encode('ascii') + data
    elif isinstance(data, list):
        return b"l" + b"".join(bencode(i) for i in data) + b"e"
    elif isinstance(data, dict):
        items = []
        for k in sorted(data.keys()):
            key_bytes = k.encode('utf-8') if isinstance(k, str) else k
            items.append(f"{len(key_bytes)}:".encode('ascii') + key_bytes)
            items.append(bencode(data[k]))
        return b"d" + b"".join(items) + b"e"
    raise ValueError(f"Unsupported type: {type(data)}")

CLIENT_PEER_ID = "-TR3000-" + hashlib.md5(b"telemetry_stream_worker").hexdigest()[:12]
CLIENT_HEADERS = {"User-Agent": "Transmission/3.00"}

# =====================================================================
# THREAD 1: TRACKER ANNOUNCE LOOP + AUTO-EVACUATE GUARD
# =====================================================================
def sync_tracker_loop():
    time.sleep(5)
    session = _make_isolated_session(CLIENT_HEADERS, pool_size=8)

    while True:
        torrent_files = glob.glob(f"{META_DIR}/*.torrent")
        print(f"\n[TRACKER] [{time.strftime('%H:%M:%S')}] Announce batch started: {len(torrent_files)} items.")

        for t_file in torrent_files:
            try:
                with open(t_file, "rb") as f:
                    content = f.read()
                meta = bdecode(content)
                info = meta.get('info')
                if not info:
                    continue

                raw_info = bencode(info)
                info_hash = hashlib.sha1(raw_info).digest()

                announce_target = meta.get('announce')
                if isinstance(announce_target, bytes):
                    announce_target = announce_target.decode('utf-8')

                if not announce_target:
                    continue

                params = {
                    "info_hash": info_hash,
                    "peer_id": CLIENT_PEER_ID,
                    "port": "51413",
                    "uploaded": "0",
                    "downloaded": "0",
                    "left": "0",
                    "corrupt": "0",
                    "compact": "1",
                    "numwant": "0",
                    "event": "started"
                }

                resp = session.get(announce_target, params=params, timeout=15)
                file_label = info.get('name', os.path.basename(t_file))
                if isinstance(file_label, bytes):
                    file_label = file_label.decode('utf-8', errors='ignore')

                try:
                    resp_data = bdecode(resp.content)
                    seeders = resp_data.get('complete', 99)
                    leechers = resp_data.get('incomplete', 0)

                    if seeders <= 2 and leechers >= 1:
                        print(f"[SECURITY] Evacuating {file_label[:25]} (Seeders: {seeders}, Leechers: {leechers})")
                        params['event'] = 'stopped'
                        try:
                            session.get(announce_target, params=params, timeout=10)
                        except Exception:
                            pass

                        if os.path.exists(t_file):
                            os.remove(t_file)

                        send_telegram_msg(
                            f"🛡️ <b>Auto-Evacuated Torrent!</b>\n\n"
                            f"📁 <b>File:</b> <code>{file_label[:30]}</code>\n"
                            f"⚠️ <b>Seeders:</b> {seeders} | <b>Leechers:</b> {leechers}\n"
                            f"<i>Unconnectable collision risk se bachne ke liye safe exit liya gaya.</i>"
                        )
                        continue
                except Exception:
                    pass

                print(f"[TRACKER] 📡 [Synced] {file_label[:25]} | HTTP {resp.status_code}")
                time.sleep(1)

            except Exception as err:
                print(f"[TRACKER] ⚠️ Skip {os.path.basename(t_file)}: {err}")

        time.sleep(TRACKER_INTERVAL_SECONDS)

# =====================================================================
# THREAD 2: INTERNSHALA JOB HUNTER (3 HOURS CYCLE + GC)
# =====================================================================
DOMAIN_PATTERNS = [r"\b(ai|ml|genai|llm|rag|nlp|mlops)\b", r"artificial\s+intelligence", r"machine\s+learning", r"deep\s+learning", r"computer\s+vision", r"data\s+scienc(e|tist)", r"data\s+analy(st|tics)", r"data\s+engineer(ing)?", r"python\b"]
GENERIC_TECH_PATTERNS = [r"\bsde\b", r"software\s+developer", r"software\s+engineer", r"backend\s+developer"]
EXCLUDE_PATTERNS = [r"instructor", r"trainer", r"sales\b", r"\bbda\b", r"telecaller", r"content\s+writ", r"\bphp\b", r"\.net\b"]
ALLOWED_TECH_SKILLS = {"python", "machine learning", "deep learning", "artificial intelligence", "data science", "fastapi", "flask", "django", "pytorch", "tensorflow", "opencv", "sql"}

def is_fresh_listing(posted_time: str) -> bool:
    pt = posted_time.lower().strip()
    return any(sig in pt for sig in ["just now", "few hours", "hour ago", "hours ago", "today", "yesterday", "1 day ago", "2 days ago", "early applicant"])

def is_valid_match(title: str, snippet_text: str, stipend: str) -> bool:
    t_low, s_low, st_low = title.lower(), snippet_text.lower(), stipend.lower()
    if "unpaid" in st_low or "unpaid" in s_low:
        return False
    if any(re.search(exc, t_low) for exc in EXCLUDE_PATTERNS):
        return False
    if any(re.search(dom, t_low) for dom in DOMAIN_PATTERNS):
        return True
    if any(re.search(gen, t_low) for gen in GENERIC_TECH_PATTERNS):
        return any(tech in s_low for tech in ALLOWED_TECH_SKILLS)
    return False

def scrape_internshala(url, category, session, headers):
    try:
        res = session.get(url, headers=headers, timeout=20)
        if res.status_code != 200:
            return
        soup = BeautifulSoup(res.text, "html.parser")
        cards = soup.select(".individual_internship")
        for card in cards:
            link = card.get("data-href")
            if not link:
                a_tag = card.select_one("a.view_detail_button, h3 a, .job-title-href")
                if a_tag and a_tag.get("href"):
                    link = a_tag["href"]
            if not link:
                continue
            link = link if link.startswith("http") else "https://internshala.com" + link

            job_id_match = re.search(r'-(\d+)$', link)
            job_id = f"IS_{job_id_match.group(1)}" if job_id_match else f"IS_{link}"
            if is_job_seen(job_id):
                continue

            title_tag = card.select_one(".job-internship-name, .profile, h3 a")
            title = title_tag.get_text(strip=True) if title_tag else "N/A"
            comp_tag = card.select_one(".company-name, .company_name, .heading_6_company")
            company = re.sub(r'Actively hiring.*', '', comp_tag.get_text(strip=True)) if comp_tag else "N/A"
            loc_tag = card.select_one(".locations, #location_names, .location_link")
            location = loc_tag.get_text(strip=True) if loc_tag else "Remote"
            stipend_tag = card.select_one(".stipend, .salary")
            stipend = stipend_tag.get_text(strip=True) if stipend_tag else "Not specified"
            posted_time = "Recently"
            status_tag = card.select_one(".status-success, .status-inactive, .posted_by_container, .status-info")
            if status_tag:
                posted_time = status_tag.get_text(" ", strip=True)

            if is_valid_match(title, card.get_text(" ", strip=True), stipend) and is_fresh_listing(posted_time):
                msg = f"🎯 <b>New Matched Opening!</b>\n\n🏢 <b>Company:</b> {company}\n💼 <b>Role:</b> {title}\n📍 <b>Location:</b> {location}\n💰 <b>Stipend/CTC:</b> {stipend}\n⏳ <b>Posted:</b> {posted_time}\n\n🔗 <a href='{link}'><b>Apply on Internshala</b></a>"
                send_telegram_msg(msg)
                mark_job_seen(job_id, "Internshala", title)
                time.sleep(1)

        del cards
        del soup
        del res
        gc.collect()
    except Exception as e:
        print(f"[JOB-HUNTER] Error: {e}")

def job_hunter_loop():
    init_db()
    time.sleep(15)
    session = _make_isolated_session(pool_size=6)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0 Safari/537.36"}
    targets = [
        ("Internships", "https://internshala.com/internships/artificial-intelligence-ai,data-science,machine-learning,python-django-internship/"),
        ("Fresher Jobs", "https://internshala.com/jobs/artificial-intelligence-ai,data-science,machine-learning,python-django-jobs/")
    ]
    while True:
        cleanup_old_seen_jobs()
        for cat, url in targets:
            scrape_internshala(url, cat, session, headers)
        time.sleep(JOB_INTERVAL_SECONDS)

# =====================================================================
# THREAD 3: TELEGRAM POLLER (/status)
# =====================================================================
def telegram_poller():
    offset = 0
    time.sleep(5)
    poll_sess = _make_isolated_session(pool_size=4)
    while True:
        try:
            url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates?offset={offset}&timeout=20"
            r = poll_sess.get(url, timeout=25).json()
            if not r.get("ok"):
                time.sleep(5)
                continue

            for item in r.get("result", []):
                offset = item["update_id"] + 1
                msg = item.get("message", {})
                chat_id = str(msg.get("chat", {}).get("id"))
                if chat_id != str(TG_CHAT_ID):
                    continue

                text = msg.get("text", "").strip()
                if text == "/status":
                    mem = psutil.Process().memory_info().rss / (1024 * 1024)
                    cpu = psutil.cpu_percent(interval=None)
                    uptime_seconds = int(time.time() - START_TIME)
                    days = uptime_seconds // 86400
                    hours = (uptime_seconds % 86400) // 3600
                    minutes = (uptime_seconds % 3600) // 60
                    uptime_str = f"{days}d {hours}h {minutes}m"
                    active_torrents = len(glob.glob(f"{META_DIR}/*.torrent"))

                    send_telegram_msg(
                        f"📊 <b>Container Health</b>\n\n"
                        f"🧠 <b>RAM Usage:</b> {mem:.2f} MB\n"
                        f"⚡ <b>CPU Usage:</b> {cpu}%\n"
                        f"📁 <b>Active Torrents:</b> {active_torrents}\n"
                        f"🌐 <b>Public IP:</b> <code>{CURRENT_PUBLIC_IP or 'Detecting...'}</code>\n"
                        f"⏱️ <b>Uptime:</b> {uptime_str}"
                    )
        except Exception:
            time.sleep(5)

# =====================================================================
# THREAD 4: CROSS-SEED WATCHER (6h CYCLE, 5s GAP, 30-DAY WINDOW)
# =====================================================================
def _cs_sb_headers() -> dict:
    return {
        "apikey": CROSS_SEED_SB_KEY,
        "Authorization": f"Bearer {CROSS_SEED_SB_KEY}",
        "Content-Type": "application/json",
    }

def _cs_is_within_30_days(date_added_str: str | None) -> bool:
    if not date_added_str:
        return True
    try:
        added_dt = datetime.datetime.strptime(date_added_str.strip(), "%d/%m/%Y").date()
        today_utc = datetime.datetime.now(datetime.timezone.utc).date()
        return (today_utc - added_dt).days <= CROSS_SEED_MAX_AGE_DAYS
    except Exception:
        return True

def _cs_parse_gb(s):
    if not s:
        return None
    m = re.search(r"(\d+(?:\.\d+)?)\s*(GB|GiB|MB|MiB)", str(s), re.I)
    if not m:
        return None
    val = float(m.group(1))
    return val / 1024.0 if m.group(2).lower().startswith("m") else val

def _cs_code_matches(title_code: str, text: str) -> bool:
    clean_code = re.sub(r"[^A-Z0-9]", "", title_code.upper())
    compact_text = re.sub(r"[^A-Z0-9]", "", text.upper())
    pattern = r"(?<![A-Z0-9])" + re.escape(title_code.upper()).replace("-", r"[-_ ]?") + r"(?![A-Z0-9])"
    return bool(re.search(pattern, text.upper()) or (clean_code and clean_code in compact_text))

def _cs_fetch_false_items(sb_sess: requests.Session) -> list[dict]:
    items, offset = [], 0
    while True:
        url = (
            f"{CROSS_SEED_SB_URL}/rest/v1/cross_seed_items"
            f"?found_in_private=eq.false"
            f"&select=id,title,size_on_public,duration,date_added_on,info"
            f"&order=id.asc&limit=200&offset={offset}"
        )
        r = sb_sess.get(url, timeout=20)
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        items.extend(batch)
        if len(batch) < 200:
            break
        offset += 200
    return items

def _cs_patch_item(sb_sess: requests.Session, row_id: int, data: dict):
    url = f"{CROSS_SEED_SB_URL}/rest/v1/cross_seed_items?id=eq.{row_id}"
    sb_sess.patch(
        url,
        headers={**_cs_sb_headers(), "Prefer": "return=minimal"},
        json=data,
        timeout=20,
    ).raise_for_status()

def _cs_inspect_topic(tr_sess: requests.Session, topic_url: str) -> str:
    try:
        r = tr_sess.get(topic_url, timeout=25)
        if r.status_code != 200:
            return f"Topic HTTP {r.status_code}"
        soup = BeautifulSoup(r.text, "html.parser")
        body = soup.select_one("div.post_body") or soup.select_one("td.message") or soup
        lines = [ln.strip() for ln in body.get_text("\n", strip=True).splitlines() if ln.strip()]
        picked = [ln for ln in lines if re.match(r"^(Duration|Video|Audio|Codec|Resolution|Bitrate)\s*[:\-]", ln, re.I)]
        if picked:
            return "\n".join(picked[:6])
        m = re.search(r"((?:MPEG4|H\.?264|H264|HEVC|H\.?265|AVC)[^\n]{4,100})", "\n".join(lines), re.I)
        return m.group(1).strip() if m else "Video specs not listed"
    except Exception as e:
        return f"Topic error: {e}"

def _cs_search_private(tr_sess: requests.Session, title: str, pub_size_str: str) -> dict | None:
    r = tr_sess.get(PRIVATE_TRACKER_SEARCH_URL, params={PRIVATE_TRACKER_PARAM: title}, timeout=25)
    if r.status_code == 429:
        raise RuntimeError("Rate-limited (HTTP 429)")
    if r.status_code in (401, 403):
        raise RuntimeError(f"Tracker auth HTTP {r.status_code}")
    if r.status_code != 200:
        return None

    soup = BeautifulSoup(r.text, "html.parser")
    rows = soup.select("tr.tCenter") or soup.select("table tr")
    pub_gb = _cs_parse_gb(pub_size_str)

    for row in rows:
        row_txt = row.get_text(" ", strip=True)
        if not _cs_code_matches(title, row_txt):
            continue
        link_el = row.select_one("a.tLink") or row.select_one("a[href*='viewtopic']") or row.select_one("a[href*='torrent']")
        if not link_el:
            continue

        m_sz = re.search(r"(\d+(?:\.\d+)?)\s*(GB|GiB|MB|MiB)", row_txt, re.I)
        priv_sz = f"{m_sz.group(1)} {m_sz.group(2)}" if m_sz else "Unknown"
        priv_gb = _cs_parse_gb(priv_sz)

        if pub_gb is not None and priv_gb is not None:
            if abs(priv_gb - pub_gb) > CROSS_SEED_SIZE_TOLERANCE_GB:
                continue

        topic_url = urllib.parse.urljoin(PRIVATE_TRACKER_SEARCH_URL, link_el.get("href", ""))
        time.sleep(1.5)
        priv_info = _cs_inspect_topic(tr_sess, topic_url)
        return {
            "private_size": priv_sz,
            "private_video_info": priv_info,
            "private_tracker_link": topic_url,
        }
    return None

def _cs_build_failed_table_text(failed_rows: list[dict]) -> str:
    name_w = max(len("file_name"), *(len(str(r.get("file_name", ""))) for r in failed_rows))
    date_w = max(len("date_added_on"), *(len(str(r.get("date_added_on", ""))) for r in failed_rows))
    sep = f"+-{'-' * name_w}-+-{'-' * date_w}-+"
    lines = [
        sep,
        f"| {'file_name'.ljust(name_w)} | {'date_added_on'.ljust(date_w)} |",
        sep,
    ]
    for r in failed_rows:
        fn = str(r.get("file_name") or "")
        dt = str(r.get("date_added_on") or "")
        lines.append(f"| {fn.ljust(name_w)} | {dt.ljust(date_w)} |")
    lines.append(sep)
    return "\n".join(lines)

def _cs_report_failed_table(failed_rows: list[dict]):
    if not failed_rows:
        return
    table_str = _cs_build_failed_table_text(failed_rows)
    print(f"\n[CROSS-SEED] Failed / Unmatched Items Table:\n{table_str}")

    header = f"📋 <b>Unmatched / Failed Items ({len(failed_rows)})</b>\n<pre>"
    footer = "</pre>"
    chunk_lines = []
    current_len = len(header) + len(footer)

    for ln in table_str.splitlines():
        add_len = len(ln) + 1
        if chunk_lines and current_len + add_len > 3900:
            send_telegram_msg(
                header + "\n".join(chunk_lines) + footer,
                bot_token=CROSS_SEED_BOT_TOKEN,
                chat_id=CROSS_SEED_CHAT_ID,
            )
            chunk_lines = [ln]
            current_len = len(header) + len(footer) + add_len
        else:
            chunk_lines.append(ln)
            current_len += add_len

    if chunk_lines:
        send_telegram_msg(
            header + "\n".join(chunk_lines) + footer,
            bot_token=CROSS_SEED_BOT_TOKEN,
            chat_id=CROSS_SEED_CHAT_ID,
        )

def cross_seed_watcher_loop():
    print("[CROSS-SEED] Worker thread initialized (20s boot delay).")
    time.sleep(20)
    if not (CROSS_SEED_SB_URL and CROSS_SEED_SB_KEY and PRIVATE_TRACKER_COOKIE):
        print("[CROSS-SEED] Missing CROSS_SEED_SB_KEY or PRIVATE_TRACKER_COOKIE; standby.")
        return

    sb_sess = _make_isolated_session(_cs_sb_headers(), pool_size=6)
    tr_sess = _make_isolated_session({
        "Cookie": PRIVATE_TRACKER_COOKIE,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    }, pool_size=6)

    while True:
        failed_items: list[dict] = []
        try:
            raw_items = _cs_fetch_false_items(sb_sess)
            active_items = [it for it in raw_items if _cs_is_within_30_days(it.get("date_added_on"))]
            expired_count = len(raw_items) - len(active_items)
            print(f"[CROSS-SEED] 6h cycle started: {len(active_items)} active FALSE items ({expired_count} >30d skipped).")

            for idx, item in enumerate(active_items, 1):
                title = item["title"]
                date_added = item.get("date_added_on") or ""
                pub_sz = item.get("size_on_public") or "N/A"
                pub_info = item.get("info") or "N/A"
                now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

                try:
                    match = _cs_search_private(tr_sess, title, pub_sz)
                    if match:
                        _cs_patch_item(sb_sess, item["id"], {
                            "found_in_private": True,
                            "private_size": match["private_size"],
                            "private_video_info": match["private_video_info"],
                            "private_tracker_link": match["private_tracker_link"],
                            "last_checked_at": now_iso,
                        })
                        send_telegram_msg(
                            f"🎯 <b>Match Found: {html.escape(title)}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━\n"
                            f"📦 <b>Public Size  :</b> {html.escape(pub_sz)}\n"
                            f"🎞️ <b>Public Info  :</b>\n<code>{html.escape(pub_info)}</code>\n\n"
                            f"🔒 <b>Private Size :</b> {html.escape(match['private_size'])}\n"
                            f"🎬 <b>Private Info :</b>\n<code>{html.escape(match['private_video_info'])}</code>\n\n"
                            f"🔗 <b>Topic Link   :</b> {html.escape(match['private_tracker_link'])}",
                            bot_token=CROSS_SEED_BOT_TOKEN,
                            chat_id=CROSS_SEED_CHAT_ID,
                        )
                    else:
                        _cs_patch_item(sb_sess, item["id"], {"last_checked_at": now_iso})
                        failed_items.append({"file_name": title, "date_added_on": date_added})
                except RuntimeError as rl_err:
                    failed_items.append({"file_name": title, "date_added_on": date_added})
                    send_telegram_msg(
                        f"⚠️ <b>Cross-Seed Paused:</b> {html.escape(str(rl_err))}",
                        bot_token=CROSS_SEED_BOT_TOKEN,
                        chat_id=CROSS_SEED_CHAT_ID,
                    )
                    time.sleep(600)
                    break
                except Exception as item_err:
                    print(f"[CROSS-SEED] Error on {title}: {item_err}")
                    failed_items.append({"file_name": title, "date_added_on": date_added})

                if idx < len(active_items):
                    time.sleep(CROSS_SEED_GAP_SECONDS)

        except Exception as cycle_err:
            print(f"[CROSS-SEED] Cycle error: {cycle_err}")

        _cs_report_failed_table(failed_items)
        print(f"[CROSS-SEED] Cycle finished (unmatched: {len(failed_items)}). Sleeping {CROSS_SEED_CYCLE_SECONDS}s.")
        gc.collect()
        time.sleep(CROSS_SEED_CYCLE_SECONDS)

# =====================================================================
# THREAD 5: AUTO .TORRENT DOWNLOADER (40/DAY IST 09:00 RESET, SKIP LAST FRI/SAT)
# =====================================================================
def _tdl_ist_quota_start_utc_iso(now_ist: datetime.datetime | None = None) -> str:
    """Aaj ke 09:00 AM IST quota cycle ka start timestamp UTC ISO mein."""
    dt = now_ist or datetime.datetime.now(IST_TZ)
    cycle_start_ist = dt.replace(hour=9, minute=0, second=0, microsecond=0)
    if dt < cycle_start_ist:
        cycle_start_ist = cycle_start_ist - datetime.timedelta(days=1)
    return cycle_start_ist.astimezone(datetime.timezone.utc).isoformat()

def _tdl_is_last_friday_or_saturday_ist(now_ist: datetime.datetime | None = None) -> tuple[bool, str]:
    """Har mahine ke last Saturday aur uske theek pehle wale Friday par True."""
    d = (now_ist or datetime.datetime.now(IST_TZ)).date()
    next_month_first = datetime.date(d.year + (1 if d.month == 12 else 0), 1 if d.month == 12 else d.month + 1, 1)
    last_day_of_month = next_month_first - datetime.timedelta(days=1)
    offset_to_sat = (last_day_of_month.weekday() - 5) % 7
    last_sat = last_day_of_month - datetime.timedelta(days=offset_to_sat)
    last_fri = last_sat - datetime.timedelta(days=1)
    if d == last_sat:
        return True, f"Last Saturday ({d.isoformat()} IST)"
    if d == last_fri:
        return True, f"Friday before Last Saturday ({d.isoformat()} IST)"
    return False, ""

def _tdl_count_downloaded_since(sb_sess: requests.Session, start_utc_iso: str) -> int:
    encoded_ts = urllib.parse.quote(start_utc_iso, safe="")
    url = f"{CROSS_SEED_SB_URL}/rest/v1/dont_download?select=title&downloaded_at=gte.{encoded_ts}"
    headers = {**_cs_sb_headers(), "Prefer": "count=exact", "Range": "0-0"}
    r = sb_sess.get(url, headers=headers, timeout=20)
    r.raise_for_status()
    cr = r.headers.get("Content-Range", "")
    if "/" in cr:
        total_part = cr.split("/")[-1].strip()
        if total_part.isdigit():
            return int(total_part)
    return len(r.json())

def _tdl_count_remaining_true_items(sb_sess: requests.Session) -> int:
    url = f"{CROSS_SEED_SB_URL}/rest/v1/cross_seed_items?select=id&found_in_private=eq.true"
    headers = {**_cs_sb_headers(), "Prefer": "count=exact", "Range": "0-0"}
    r = sb_sess.get(url, headers=headers, timeout=20)
    r.raise_for_status()
    cr = r.headers.get("Content-Range", "")
    if "/" in cr:
        total_part = cr.split("/")[-1].strip()
        if total_part.isdigit():
            return int(total_part)
    return len(r.json())

def _tdl_fetch_true_items(sb_sess: requests.Session, limit: int) -> list[dict]:
    if limit <= 0:
        return []
    url = (
        f"{CROSS_SEED_SB_URL}/rest/v1/cross_seed_items"
        f"?found_in_private=eq.true"
        f"&select=id,title,private_tracker_link"
        f"&order=id.asc&limit={limit}"
    )
    r = sb_sess.get(url, timeout=20)
    r.raise_for_status()
    return r.json()

def _tdl_extract_torrent_url(topic_url: str, html_text: str) -> str | None:
    soup = BeautifulSoup(html_text, "html.parser")
    for sel in ["a.dl-link[href*='dl.php']", "a.dl-stub[href*='dl.php']", "a[href*='dl.php']"]:
        el = soup.select_one(sel)
        if el and el.get("href"):
            return urllib.parse.urljoin(topic_url, el["href"].strip())
    for a in soup.select("a[href]"):
        href = (a.get("href") or "").strip()
        if href and (href.lower().endswith(".torrent") or "/download" in href.lower()):
            return urllib.parse.urljoin(topic_url, href)
    return None

def _tdl_safe_filename(name: str, fallback: str) -> str:
    raw = name or fallback
    clean = re.sub(r'[\\/:*?"<>|]+', "_", raw).strip()
    clean = clean or "torrent_item"
    return clean if clean.lower().endswith(".torrent") else f"{clean}.torrent"

def _tdl_extract_filename(cd_header: str | None, title: str) -> str:
    if cd_header:
        m = re.search(r"filename\*?=(?:UTF-8''|\"?)([^\";\r\n]+)", cd_header, re.I)
        if m:
            return _tdl_safe_filename(urllib.parse.unquote(m.group(1).strip().strip('"')), title)
    return _tdl_safe_filename(title, "torrent_item")

def _tdl_record_dont_download(sb_sess: requests.Session, title: str):
    url = f"{CROSS_SEED_SB_URL}/rest/v1/dont_download?on_conflict=title"
    r = sb_sess.post(
        url,
        headers={**_cs_sb_headers(), "Prefer": "resolution=merge-duplicates,return=minimal"},
        json={
            "title": title.strip().upper(),
            "downloaded_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        },
        timeout=20,
    )
    r.raise_for_status()

def _tdl_delete_true_row(sb_sess: requests.Session, row_id: int):
    url = f"{CROSS_SEED_SB_URL}/rest/v1/cross_seed_items?id=eq.{row_id}"
    sb_sess.delete(
        url,
        headers={**_cs_sb_headers(), "Prefer": "return=minimal"},
        timeout=20,
    ).raise_for_status()

def _tdl_run_batch():
    with _DL_BATCH_LOCK:
        now_ist = datetime.datetime.now(IST_TZ)
        skip_wknd, wknd_reason = _tdl_is_last_friday_or_saturday_ist(now_ist)
        if skip_wknd:
            print(f"[TORRENT-DL] Skipped today -> {wknd_reason} (preserving freeleech slots).")
            return

        sb_sess = _make_isolated_session(_cs_sb_headers(), pool_size=4)
        tr_sess = _make_isolated_session({
            "Cookie": PRIVATE_TRACKER_COOKIE,
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        }, pool_size=4)

        work_dir = f"/tmp/cs_dl_{os.getpid()}_{int(time.time())}"
        zip_path = f"/tmp/matched_torrents_{os.getpid()}_{int(time.time())}.zip"
        os.makedirs(work_dir, exist_ok=True)
        saved_paths: list[str] = []

        try:
            quota_start_iso = _tdl_ist_quota_start_utc_iso(now_ist)
            already_done = _tdl_count_downloaded_since(sb_sess, quota_start_iso)
            remaining_quota = max(0, TORRENT_DL_DAILY_CAP - already_done)
            if remaining_quota <= 0:
                print(f"[TORRENT-DL] Daily cap ({TORRENT_DL_DAILY_CAP}) already used for current 09:00 AM IST window.")
                return

            candidates = _tdl_fetch_true_items(sb_sess, limit=remaining_quota)
            if not candidates:
                print(f"[TORRENT-DL] Check complete: 0 TRUE items pending | Used today: {already_done}/{TORRENT_DL_DAILY_CAP}.")
                return

            print(f"[TORRENT-DL] Starting batch: {len(candidates)} candidate(s) | Used today: {already_done}/{TORRENT_DL_DAILY_CAP}.")

            for idx, item in enumerate(candidates, 1):
                row_id = item["id"]
                title = (item.get("title") or f"item_{row_id}").strip()
                topic_url = (item.get("private_tracker_link") or "").strip()
                if not topic_url:
                    continue

                try:
                    topic_full = urllib.parse.urljoin(PRIVATE_TRACKER_SEARCH_URL, topic_url)
                    r_page = tr_sess.get(topic_full, timeout=25)
                    if r_page.status_code == 429:
                        print("[TORRENT-DL] Rate-limited (HTTP 429); stopping batch safely.")
                        break
                    if r_page.status_code != 200:
                        print(f"[TORRENT-DL] Topic HTTP {r_page.status_code} on {title} (kept in DB).")
                        continue

                    dl_url = _tdl_extract_torrent_url(topic_full, r_page.text)
                    del r_page
                    if not dl_url:
                        print(f"[TORRENT-DL] .torrent link not found on {title} (kept in DB).")
                        continue

                    time.sleep(1.0)
                    r_dl = tr_sess.get(dl_url, headers={"Referer": topic_full}, timeout=25)
                    if r_dl.status_code == 429:
                        print("[TORRENT-DL] Download rate-limited (HTTP 429); stopping batch safely.")
                        break
                    if r_dl.status_code != 200:
                        print(f"[TORRENT-DL] Download HTTP {r_dl.status_code} on {title} (kept in DB).")
                        continue

                    cd_header = r_dl.headers.get("Content-Disposition")
                    payload_bytes = r_dl.content
                    del r_dl

                    meta_obj = bdecode(payload_bytes)
                    if not isinstance(meta_obj, dict) or "info" not in meta_obj:
                        print(f"[TORRENT-DL] Invalid bencode structure on {title} (kept in DB).")
                        del meta_obj, payload_bytes
                        continue
                    del meta_obj

                    fname = _tdl_extract_filename(cd_header, title)
                    fpath = os.path.join(work_dir, fname)
                    with open(fpath, "wb") as f:
                        f.write(payload_bytes)
                    del payload_bytes

                    _tdl_record_dont_download(sb_sess, title)
                    _tdl_delete_true_row(sb_sess, row_id)
                    saved_paths.append(fpath)
                    print(f"[TORRENT-DL] [{idx}/{len(candidates)}] Downloaded + Logged + Removed: {fname}")

                except Exception as e:
                    print(f"[TORRENT-DL] Error on {title} (kept in DB): {e}")

                if idx < len(candidates):
                    time.sleep(TORRENT_DL_GAP_SECONDS)

            if saved_paths:
                batch_cnt = len(saved_paths)
                today_total_done = already_done + batch_cnt
                remaining_in_db = _tdl_count_remaining_true_items(sb_sess)

                with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                    for p in saved_paths:
                        zf.write(p, arcname=os.path.basename(p))

                caption_txt = (
                    f"📦 <b>Matched Torrents Zip</b>\n"
                    f"Batch: <b>{batch_cnt}</b> file(s)\n"
                    f"Downloaded: <b>{today_total_done} / {TORRENT_DL_DAILY_CAP}</b> today (IST 09:00 reset)\n"
                    f"Remaining TRUE in DB: <b>{remaining_in_db}</b>"
                )
                sent_ok = send_telegram_document(zip_path, caption_txt)
                print(f"[TORRENT-DL] Zip sent to Telegram: {sent_ok} | Today: {today_total_done}/{TORRENT_DL_DAILY_CAP} | Remaining DB: {remaining_in_db}")

        except Exception as batch_err:
            print(f"[TORRENT-DL] Batch error: {batch_err}")
        finally:
            sb_sess.close()
            tr_sess.close()
            shutil.rmtree(work_dir, ignore_errors=True)
            if os.path.exists(zip_path):
                try:
                    os.remove(zip_path)
                except Exception:
                    pass
            gc.collect()

def auto_torrent_downloader_loop():
    print("[TORRENT-DL] Worker thread initialized (30s boot delay).")
    time.sleep(30)
    if not (CROSS_SEED_SB_URL and CROSS_SEED_SB_KEY and PRIVATE_TRACKER_COOKIE):
        print("[TORRENT-DL] Missing CROSS_SEED_SB_KEY or PRIVATE_TRACKER_COOKIE; standby.")
        return

    while True:
        _tdl_run_batch()
        time.sleep(TORRENT_DL_POLL_SECONDS)

# =====================================================================
# THREAD 6: 15-MIN RSS FEED WATCHER (TITLE + LINK + COVER IMAGES, RAM-SAFE)
# =====================================================================
def _rss_is_blocked_resolution(title: str) -> bool:
    if not title:
        return False
    return bool(BLOCKED_RES_PATTERN.search(title))

def _rss_parse_entries(xml_text: str) -> list[tuple[str, str, str]]:
    """Returns list of (unique_key, title, link) for RSS 2.0 and Atom feeds."""
    entries: list[tuple[str, str, str]] = []
    seen_in_feed: set[str] = set()
    root = ET.fromstring(xml_text)

    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        link = (item.findtext("link") or "").strip()
        guid = (item.findtext("guid") or link or title).strip()
        if title and (link or guid):
            key = hashlib.sha256(guid.encode("utf-8", errors="ignore")).hexdigest()[:32]
            if key not in seen_in_feed:
                seen_in_feed.add(key)
                entries.append((key, title, link or guid))

    if not entries:
        for entry in root.findall(".//{http://www.w3.org/2005/Atom}entry"):
            title = (entry.findtext("{http://www.w3.org/2005/Atom}title") or "").strip()
            link_el = entry.find("{http://www.w3.org/2005/Atom}link")
            link = (link_el.get("href") if link_el is not None else "") or ""
            eid = (entry.findtext("{http://www.w3.org/2005/Atom}id") or link or title).strip()
            if title and (link or eid):
                key = hashlib.sha256(eid.encode("utf-8", errors="ignore")).hexdigest()[:32]
                if key not in seen_in_feed:
                    seen_in_feed.add(key)
                    entries.append((key, title, link or eid))

    del root, seen_in_feed
    return entries

def _rss_extract_cover_images(page_sess: requests.Session, topic_url: str) -> list[str]:
    """Extracts main cover/preview image URLs (1 or 2+), skipping spoilers & screenshots/screenlists."""
    if not topic_url or not topic_url.startswith("http"):
        return []
    try:
        resp = page_sess.get(topic_url, timeout=25)
        if resp.status_code != 200 or not resp.text:
            del resp
            return []

        soup = BeautifulSoup(resp.text, "html.parser")
        del resp

        post_body = (
            soup.select_one("div.post_body")
            or soup.select_one("div.post-user-message")
            or soup.select_one("td.message")
        )
        if not post_body:
            del soup
            return []

        for sp in post_body.select("div.sp-wrap, div.sp-body, div.spoiler-wrap, div.spoiler-body"):
            sp.decompose()

        urls: list[str] = []
        seen_urls: set[str] = set()

        for node in post_body.find_all(["var", "img"]):
            prev_txt = node.find_previous(string=re.compile(r"Скриншоты\s+и\s+скринлисты|скринлисты|screenshots", re.I))
            if prev_txt:
                break

            img_url = ""
            if node.name == "var":
                classes = node.get("class") or []
                if "postImg" not in classes:
                    continue
                img_url = (node.get("title") or "").strip()
                if not img_url:
                    inner_img = node.select_one("img")
                    if inner_img:
                        img_url = (inner_img.get("src") or inner_img.get("data-src") or "").strip()
            elif node.name == "img":
                if node.find_parent("var", class_="postImg"):
                    continue
                classes = node.get("class") or []
                if "postImg" in classes:
                    img_url = (node.get("title") or node.get("src") or "").strip()

            if not img_url or not img_url.startswith("http"):
                continue
            full_img = urllib.parse.urljoin(topic_url, img_url)
            if full_img not in seen_urls:
                seen_urls.add(full_img)
                urls.append(full_img)

        del soup, post_body, seen_urls
        return urls
    except Exception as e:
        print(f"[RSS-IMG] Error on {topic_url}: {e}")
        return []

def _rss_fetch_photo_bytes(img_sess: requests.Session, img_url: str, referer: str) -> tuple[bytes, str] | None:
    """Downloads image bytes and converts .webp to .jpg when Pillow is available so Telegram accepts it."""
    try:
        r = img_sess.get(img_url, headers={"Referer": referer}, timeout=20)
        if r.status_code != 200 or not r.content:
            del r
            return None
        raw_bytes = r.content
        del r

        lower_u = img_url.lower().split("?", 1)[0]
        if lower_u.endswith(".webp") and _PIL_AVAILABLE:
            try:
                im = Image.open(io.BytesIO(raw_bytes)).convert("RGB")
                out_io = io.BytesIO()
                im.save(out_io, format="JPEG", quality=88)
                del raw_bytes, im
                return out_io.getvalue(), "cover.jpg"
            except Exception:
                pass

        ext = ".jpg"
        for cand in [".jpg", ".jpeg", ".png", ".webp", ".gif"]:
            if lower_u.endswith(cand):
                ext = cand
                break
        return raw_bytes, f"cover{ext}"
    except Exception as e:
        print(f"[RSS-IMG] Fetch failed for {img_url}: {e}")
        return None

def send_telegram_rss_alert(title: str, link: str, img_urls: list[str], bot_token: str = CROSS_SEED_BOT_TOKEN, chat_id: str = CROSS_SEED_CHAT_ID) -> bool:
    """Uploads 1 photo (sendPhoto multipart), 2+ photos (sendMediaGroup multipart), or fallback text."""
    safe_title = html.escape(title)
    safe_link = html.escape(link)
    caption = (
        f"📡 <b>New RSS Item</b>\n"
        f"🎬 <b>Title:</b> <code>{safe_title}</code>\n"
        f"🔗 <b>Link:</b> {safe_link}"
    )

    tg_sess = _make_isolated_session(pool_size=3)
    img_sess = _make_isolated_session({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }, pool_size=3)

    try:
        if len(img_urls) == 1:
            fetched = _rss_fetch_photo_bytes(img_sess, img_urls[0], link)
            if fetched:
                p_bytes, p_name = fetched
                r = tg_sess.post(
                    f"https://api.telegram.org/bot{bot_token}/sendPhoto",
                    data={
                        "chat_id": chat_id,
                        "caption": caption[:1024],
                        "parse_mode": "HTML",
                    },
                    files={"photo": (p_name, io.BytesIO(p_bytes), "image/jpeg")},
                    timeout=25,
                )
                del p_bytes
                if r.status_code == 200:
                    return True
                print(f"[RSS-TG] sendPhoto failed ({r.status_code}): {r.text[:120]}")

        elif len(img_urls) >= 2:
            media = []
            files_map = {}
            bufs = []
            for idx, u in enumerate(img_urls[:10]):
                fetched = _rss_fetch_photo_bytes(img_sess, u, link)
                if not fetched:
                    continue
                p_bytes, p_name = fetched
                attach_key = f"photo_{idx}"
                bio = io.BytesIO(p_bytes)
                bufs.append(bio)
                files_map[attach_key] = (f"{attach_key}_{p_name}", bio, "image/jpeg")
                entry_obj = {
                    "type": "photo",
                    "media": f"attach://{attach_key}",
                }
                if not media:
                    entry_obj["caption"] = caption[:1024]
                    entry_obj["parse_mode"] = "HTML"
                media.append(entry_obj)
                del p_bytes

            if len(media) == 1:
                media[0].pop("media", None)
                only_key = next(iter(files_map.keys()))
                r = tg_sess.post(
                    f"https://api.telegram.org/bot{bot_token}/sendPhoto",
                    data={
                        "chat_id": chat_id,
                        "caption": caption[:1024],
                        "parse_mode": "HTML",
                    },
                    files={"photo": files_map[only_key]},
                    timeout=25,
                )
            elif len(media) >= 2:
                r = tg_sess.post(
                    f"https://api.telegram.org/bot{bot_token}/sendMediaGroup",
                    data={
                        "chat_id": chat_id,
                        "media": __import__("json").dumps(media),
                    },
                    files=files_map,
                    timeout=30,
                )
            else:
                r = None

            for b in bufs:
                b.close()
            del bufs, files_map, media

            if r is not None:
                if r.status_code == 200:
                    return True
                print(f"[RSS-TG] Album send failed ({r.status_code}): {r.text[:120]}")

    except Exception as e:
        print(f"[RSS-TG] Photo send error: {e}")
    finally:
        img_sess.close()
        tg_sess.close()
        gc.collect()

    return send_telegram_msg(caption, bot_token=bot_token, chat_id=chat_id)

def rss_watcher_loop():
    init_db()
    print(f"[RSS] Worker thread initialized ({RSS_INTERVAL_SECONDS}s interval, boot={int(DEPLOY_BOOT_TIME)}).")
    time.sleep(40)

    if not PRIVATE_TRACKER_RSS_URL:
        print("[RSS] PRIVATE_TRACKER_RSS_URL not set; standby.")
        return

    rss_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }
    if PRIVATE_TRACKER_COOKIE:
        rss_headers["Cookie"] = PRIVATE_TRACKER_COOKIE

    rss_sess = _make_isolated_session(rss_headers, pool_size=4)
    baseline_seeded = not RSS_SEED_EXISTING_ON_BOOT

    while True:
        cleanup_old_seen_rss()
        try:
            r = rss_sess.get(PRIVATE_TRACKER_RSS_URL, timeout=25)
            if r.status_code == 429:
                print("[RSS] Rate-limited (HTTP 429); sleeping 10m.")
                del r
                gc.collect()
                time.sleep(600)
                continue

            if r.status_code == 200 and r.text:
                items = _rss_parse_entries(r.text)
                del r

                if not baseline_seeded:
                    seeded_cnt = 0
                    for key, title, _ in items:
                        if not is_rss_seen(key):
                            mark_rss_seen(key, title)
                            seeded_cnt += 1
                    baseline_seeded = True
                    print(f"[RSS] Post-deploy baseline set ({seeded_cnt} existing feed items ignored).")
                    del items
                    gc.collect()
                    time.sleep(RSS_INTERVAL_SECONDS)
                    continue

                new_sent = 0
                skipped_res = 0
                for key, title, link in reversed(items):
                    if is_rss_seen(key):
                        continue
                    if _rss_is_blocked_resolution(title):
                        mark_rss_seen(key, title)
                        skipped_res += 1
                        continue
                    imgs = _rss_extract_cover_images(rss_sess, link)
                    time.sleep(1.0)
                    if send_telegram_rss_alert(title, link, imgs, bot_token=CROSS_SEED_BOT_TOKEN, chat_id=CROSS_SEED_CHAT_ID):
                        mark_rss_seen(key, title)
                        new_sent += 1
                        time.sleep(1.0)
                    del imgs

                print(
                    f"[RSS] Cycle complete: {len(items)} items in feed, "
                    f"{new_sent} new sent, {skipped_res} filtered (360p-720p)."
                )
                del items
            else:
                print(f"[RSS] Feed HTTP {r.status_code}")
                del r
        except Exception as e:
            print(f"[RSS] Error: {e}")

        gc.collect()
        time.sleep(RSS_INTERVAL_SECONDS)

# =====================================================================
# THREAD 7: 15-MIN 10GB+ DIRECT .TORRENT + COVER + SIZE ALERTER
# =====================================================================
def init_big_torrent_db():
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("""
            CREATE TABLE IF NOT EXISTS seen_big_torrents (
                item_key TEXT PRIMARY KEY,
                title TEXT,
                size_gb REAL,
                sent_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
        conn.close()

def cleanup_old_big_torrents():
    try:
        with _DB_LOCK:
            conn = sqlite3.connect(DB_FILE)
            c = conn.cursor()
            c.execute("DELETE FROM seen_big_torrents WHERE sent_at < datetime('now', '-7 days')")
            conn.commit()
            conn.close()
    except Exception as e:
        print(f"[BIG-10G-DB-CLEAN] Error: {e}")

def is_big_torrent_seen(item_key: str) -> bool:
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("SELECT 1 FROM seen_big_torrents WHERE item_key = ?", (item_key,))
        row = c.fetchone()
        conn.close()
        return row is not None

def mark_big_torrent_seen(item_key: str, title: str, size_gb: float):
    with _DB_LOCK:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute(
            "INSERT OR IGNORE INTO seen_big_torrents (item_key, title, size_gb) VALUES (?, ?, ?)",
            (item_key, title, size_gb),
        )
        conn.commit()
        conn.close()

def _big_parse_size_gb(html_text: str) -> tuple[float | None, str]:
    soup = BeautifulSoup(html_text, "html.parser")
    dl_el = soup.select_one("a.dl-link[href*='dl.php'], a.dl-stub[href*='dl.php'], a[href*='dl.php']")
    search_pool = []
    if dl_el:
        parent = dl_el.find_parent(["tr", "div", "p", "li", "td"])
        if parent:
            search_pool.append(parent.get_text(" ", strip=True))
    for sel in ["#tor-size-humn", ".tor-size", "[id*='size']", "[class*='size']"]:
        for el in soup.select(sel)[:5]:
            txt = el.get_text(" ", strip=True)
            if txt:
                search_pool.append(txt)
    search_pool.append(soup.get_text(" ", strip=True))

    pattern = re.compile(r"(\d+(?:[.,]\d+)?)\s*(TB|TiB|GB|GiB|MB|MiB|ГБ|МБ)", re.IGNORECASE)
    for blob in search_pool:
        for m in pattern.finditer(blob):
            val = float(m.group(1).replace(",", "."))
            unit = m.group(2).upper()
            if unit in ("TB", "TIB"):
                gb = val * 1024.0
            elif unit in ("MB", "MIB", "МБ"):
                gb = val / 1024.0
            else:
                gb = val
            if gb >= BIG_TORRENT_MIN_GB:
                return gb, f"{val:.2f} {unit}"
    return None, "Unknown"

def _big_fetch_torrent_bytes(sess: requests.Session, topic_url: str, html_text: str, title: str) -> tuple[bytes, str] | None:
    dl_url = _tdl_extract_torrent_url(topic_url, html_text)
    if not dl_url:
        return None
    r_dl = sess.get(dl_url, headers={"Referer": topic_url}, timeout=25)
    if r_dl.status_code != 200 or not r_dl.content:
        return None
    raw = r_dl.content
    cd_header = r_dl.headers.get("Content-Disposition")
    del r_dl
    try:
        meta_obj = bdecode(raw)
        if not isinstance(meta_obj, dict) or "info" not in meta_obj:
            return None
        del meta_obj
    except Exception:
        return None
    fname = _tdl_extract_filename(cd_header, title)
    return raw, fname

def _big_send_cover_and_torrent(
    title: str,
    size_label: str,
    link: str,
    img_urls: list[str],
    torrent_bytes: bytes,
    torrent_name: str,
):
    safe_title = html.escape(title)
    safe_size = html.escape(size_label)
    safe_link = html.escape(link)
    caption = (
        f"🔥 <b>10GB+ Torrent Ready</b>\n"
        f"🎬 <b>Title:</b> <code>{safe_title}</code>\n"
        f"📦 <b>Size:</b> <b>{safe_size}</b>\n"
        f"🔗 <b>Topic:</b> {safe_link}"
    )

    photo_sent = False
    if img_urls:
        img_sess = _make_isolated_session({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        }, pool_size=2)
        tg_sess = _make_isolated_session(pool_size=2)
        try:
            fetched = _rss_fetch_photo_bytes(img_sess, img_urls[0], link)
            if fetched:
                p_bytes, p_name = fetched
                r = tg_sess.post(
                    f"https://api.telegram.org/bot{CROSS_SEED_BOT_TOKEN}/sendPhoto",
                    data={
                        "chat_id": CROSS_SEED_CHAT_ID,
                        "caption": caption[:1024],
                        "parse_mode": "HTML",
                    },
                    files={"photo": (p_name, io.BytesIO(p_bytes), "image/jpeg")},
                    timeout=25,
                )
                del p_bytes
                photo_sent = (r.status_code == 200)
        except Exception as e:
            print(f"[BIG-10G-IMG] Error: {e}")
        finally:
            img_sess.close()
            tg_sess.close()

    if not photo_sent:
        send_telegram_msg(caption, bot_token=CROSS_SEED_BOT_TOKEN, chat_id=CROSS_SEED_CHAT_ID)

    tmp_dir = f"/tmp/big10g_{os.getpid()}"
    os.makedirs(tmp_dir, exist_ok=True)
    t_path = os.path.join(tmp_dir, torrent_name)
    try:
        with open(t_path, "wb") as f:
            f.write(torrent_bytes)
        send_telegram_document(
            t_path,
            f"🧲 <b>{safe_title[:180]}</b> ({safe_size})",
            bot_token=CROSS_SEED_BOT_TOKEN,
            chat_id=CROSS_SEED_CHAT_ID,
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

def big_torrent_alert_loop():
    init_big_torrent_db()
    print(f"[BIG-10G] Worker initialized (min={BIG_TORRENT_MIN_GB}GB, interval={BIG_TORRENT_INTERVAL_SECONDS}s).")
    time.sleep(55)

    if not (PRIVATE_TRACKER_RSS_URL and PRIVATE_TRACKER_COOKIE):
        print("[BIG-10G] Missing RSS URL or Cookie; standby.")
        return

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Cookie": PRIVATE_TRACKER_COOKIE,
    }
    sess = _make_isolated_session(headers, pool_size=4)

    while True:
        cleanup_old_big_torrents()
        sent_cnt = 0
        try:
            r = sess.get(PRIVATE_TRACKER_RSS_URL, timeout=25)
            if r.status_code == 200 and r.text:
                items = _rss_parse_entries(r.text)
                del r

                for key, title, link in reversed(items):
                    if sent_cnt >= BIG_TORRENT_MAX_PER_CYCLE:
                        break
                    if is_big_torrent_seen(key) or _rss_is_blocked_resolution(title):
                        continue
                    if not link.startswith("http"):
                        continue

                    time.sleep(1.5)
                    rp = sess.get(link, timeout=25)
                    if rp.status_code != 200 or not rp.text:
                        continue

                    size_gb, size_label = _big_parse_size_gb(rp.text)
                    if size_gb is None or size_gb < BIG_TORRENT_MIN_GB:
                        del rp
                        continue

                    t_pack = _big_fetch_torrent_bytes(sess, link, rp.text, title)
                    del rp
                    if not t_pack:
                        continue

                    t_bytes, t_name = t_pack
                    imgs = _rss_extract_cover_images(sess, link)
                    _big_send_cover_and_torrent(title, size_label, link, imgs, t_bytes, t_name)
                    mark_big_torrent_seen(key, title, size_gb)
                    sent_cnt += 1
                    del t_bytes, imgs
                    time.sleep(2.0)

                print(f"[BIG-10G] Cycle complete: {sent_cnt} new >= {BIG_TORRENT_MIN_GB}GB torrents sent.")
        except Exception as e:
            print(f"[BIG-10G] Error: {e}")

        gc.collect()
        time.sleep(BIG_TORRENT_INTERVAL_SECONDS)

# =====================================================================
# FASTAPI ENDPOINTS
# =====================================================================
@app.api_route("/", methods=["GET", "HEAD"])
def ping_service():
    mem = psutil.Process().memory_info().rss / (1024 * 1024)
    cpu = psutil.cpu_percent(interval=None)
    return {
        "status": "active",
        "ram_mb": round(mem, 2),
        "cpu_percent": cpu,
        "public_ip": CURRENT_PUBLIC_IP,
        "active_torrents": len(glob.glob(f"{META_DIR}/*.torrent"))
    }

@app.post("/upload-torrent")
async def upload_torrent(file: UploadFile = File(...)):
    if not file.filename.endswith(".torrent"):
        raise HTTPException(status_code=400, detail="Only .torrent files allowed")
    file_path = os.path.join(META_DIR, file.filename)
    with open(file_path, "wb") as buffer:
        content = await file.read()
        buffer.write(content)
    return {"status": "success", "file": file.filename}

@app.on_event("startup")
def start_all():
    threading.Thread(target=sync_tracker_loop, daemon=True).start()
    threading.Thread(target=job_hunter_loop, daemon=True).start()
    threading.Thread(target=ip_watchdog_loop, daemon=True).start()
    threading.Thread(target=telegram_poller, daemon=True).start()
    threading.Thread(target=cross_seed_watcher_loop, daemon=True).start()
    threading.Thread(target=auto_torrent_downloader_loop, daemon=True).start()
    threading.Thread(target=rss_watcher_loop, daemon=True).start()
    threading.Thread(target=big_torrent_alert_loop, daemon=True).start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
