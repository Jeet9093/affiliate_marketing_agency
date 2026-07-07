#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════════════╗
║   India Affiliate & CPA Agency Scraper v9.0 (Optimised)                 ║
║                                                                          ║
║   TARGET  : Unique Agencies (PPS/PPL/PPC/Recurring)                     ║
║   SOURCE  : Google Maps + Real-time Background Enrichment               ║
║   UNIQUE  : Strict Domain Enforcement (No Duplicates)                   ║
║   FINISH  : Robust Shutdown + Guaranteed Completion Signal              ║
╚══════════════════════════════════════════════════════════════════════════╝

Optimisations over v8.3:
  - Maps workers reduced to 4, enrich threads to 3 → max 7 Playwright
    browsers (was 11) — stable on a normal laptop/VPS
  - Enrich pool has back-pressure: max 200 queued jobs, never OOM
  - save_xlsx called on a timed interval (every 90 s) instead of after
    every single enrichment — removes the per-enrichment lock contention
  - save_xlsx uses read_only=True on load to avoid RAM bloat
  - background_enrich skips records already fully enriched since queuing
  - Startup re-queue capped at 500 oldest-missing records, not unbounded
  - re_enrich_missing_phones removed (redundant — startup queue covers it)
  - scrape_maps_query: bare except → specific exception + debug log
  - scrape_maps_query: time.sleep → page.wait_for_timeout (non-blocking)
  - scrape_maps_query: "reached the end" uses JS check, not full HTML scan
  - Checkpoint saved every 25 queries (not every query) to reduce I/O
  - build_all_queries shuffles once at startup, not on every call
"""

import os, re, sys, json, time, random, hashlib, logging
import json
from pathlib import Path
import threading, argparse, warnings
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse, urljoin, quote

warnings.filterwarnings("ignore")

import requests
from bs4 import BeautifulSoup
import openpyxl
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

try:
    from tqdm import tqdm
    TQDM_OK = True
except ImportError:
    TQDM_OK = False

try:
    try:
        from ddgs import DDGS
    except ImportError:
        from duckduckgo_search import DDGS
    DDGS_OK = True
except ImportError:
    DDGS_OK = False

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_OK = True
except ImportError:
    PLAYWRIGHT_OK = False

# ═══════════════════════════════════════════════════════════════════════════
# CONFIG  — tweak these to match your machine
# ═══════════════════════════════════════════════════════════════════════════
SCRIPT_DIR       = Path(__file__).parent
OUT_DIR          = SCRIPT_DIR / "output"
CHECKPOINT_FILE  = OUT_DIR / "checkpoint_v7.json"
XLSX_FILE        = OUT_DIR / "india_performance_agencies_v7.xlsx"
LOG_FILE         = OUT_DIR / "scraper_v7.log"

TARGET            = 10000 # Target for NEW unique leads
MAX_MAPS_WORKERS  = 2     # 4 Maps browsers (safe for 8GB RAM)
MAX_SEARCH_WORKERS = 4    # 6 Search threads (lightweight)
ENRICH_THREADS_REQ = 10   # 15 Request threads (Fast)
ENRICH_THREADS_PW  = 1    # 1 Playwright thread (Heavy fallback)

STARTUP_REQUEUE   = 500   # Max old missing-data records re-queued at startup
CHECKPOINT_EVERY  = 25    # Save checkpoint every N completed Maps queries
XLSX_SAVE_INTERVAL = 50   # Seconds between timed Excel saves

REQ_TIMEOUT       = 8

# ═══════════════════════════════════════════════════════════════════════════
# GLOBAL STATE & LOCKS
# ═══════════════════════════════════════════════════════════════════════════
_lock = threading.Lock()
_enrich_req_pool = None
_enrich_pw_pool  = None
_companies_global = {}
_local_maps = threading.local()

def get_maps_page():
    """Helper to get a page from a persistent browser session (per thread)."""
    if not hasattr(_local_maps, "pw"):
        _local_maps.pw = sync_playwright().start()
        _local_maps.browser = _local_maps.pw.chromium.launch(headless=True)
        _local_maps.ctx = _local_maps.browser.new_context(user_agent=_REQ_HEADERS["User-Agent"], ignore_https_errors=True)
    return _local_maps.ctx.new_page()

def queue_enrichment(key, co):
    """Phase 1: Fast Requests-based enrichment."""
    if _enrich_req_pool:
        _enrich_req_pool.submit(background_enrich_req, key, co, _companies_global)

def queue_pw_enrichment(key, co, hints=None):
    """Phase 2: Heavy Playwright-based fallback enrichment."""
    if _enrich_pw_pool:
        _enrich_pw_pool.submit(background_enrich_pw, key, co, _companies_global, hints)

def handle_discovery(r, niche, city):
    if is_junk_url(r.get("url"), r.get("name")):
        return
    if not r.get("phone") and not r.get("url"):
        return

    with _lock:
        key = company_key(r["url"])
        if key not in _companies_global:
            r["category"] = niche
            r["region"]   = city
            r["added_at"] = datetime.now().strftime("%Y-%m-%d %H:%M")
            _companies_global[key] = r
            if r.get("phone"):
                log.info(f"✨ New Lead: {r['name'][:30]} | {r['phone']}")
            else:
                log.info(f"🌐 New Site: {r['name'][:30]}")
            
            # IMMEDIATE PARALLEL SCRAPE
            queue_enrichment(key, r)
        else:
            log.info(f"⏭️  Duplicate: {r['name'][:30]}")

# ═══════════════════════════════════════════════════════════════════════════
# SEARCH ENGINE SCRAPER (Bing/DDG)
# ═══════════════════════════════════════════════════════════════════════════
def scrape_search_query(query_obj, max_results=50):
    if not DDGS_OK:
        return
    
    wait_for_internet()
    # SAFETY DELAY: Prevents IP blocking by DuckDuckGo
    time.sleep(random.uniform(1.5, 3.5))
    
    log.info(f"🔎 Search: {query_obj['query']}")
    
    try:
        with DDGS() as ddgs:
            ddgs_results = list(ddgs.text(
                keywords=query_obj['query'],
                region='in-en',
                safesearch='moderate',
                timelimit='y',
                max_results=max_results
            ))
            
            log.info(f"   📊 Found {len(ddgs_results)} results for: {query_obj['query']}")
            
            for r in ddgs_results:
                url = r.get('href')
                if not url: continue
                
                handle_discovery({
                    "name": r.get('title', '')[:60],
                    "url":  url,
                    "phone": "",
                    "address": "",
                    "description_full": r.get('body', '')
                }, query_obj["niche"], query_obj["city"])
    except Exception as e:
        log.debug(f"Search engine error [{query_obj['query']}]: {e}")

# ═══════════════════════════════════════════════════════════════════════════
# GOOGLE MAPS SCRAPER
# ═══════════════════════════════════════════════════════════════════════════
def scrape_maps_query(query_obj, max_results=80):
    if not PLAYWRIGHT_OK:
        return
    
    wait_for_internet()
    
    # PERSISTENT SESSION PER THREAD
    if not hasattr(_local_maps, "pw"):
        try:
            _local_maps.pw = sync_playwright().start()
            _local_maps.browser = _local_maps.pw.chromium.launch(headless=True)
            _local_maps.ctx = _local_maps.browser.new_context(user_agent=_REQ_HEADERS["User-Agent"], ignore_https_errors=True)
        except Exception as e:
            log.debug(f"Failed to start persistent browser: {e}")
            return

    try:
        page = _local_maps.ctx.new_page()
        page.route("**/*", lambda route: route.abort() if route.request.resource_type in ["image", "media", "font", "stylesheet"] else route.continue_())

        url = f"https://www.google.com/maps/search/{quote(query_obj['query'])}/"
        try:
            page.goto(url, timeout=60000)
            page.wait_for_selector('div[role="feed"]', timeout=15000)
        except Exception:
            page.close()
            return

        seen_names = set()
        scroll_attempts = 0
        max_scrolls = 25 if query_obj.get("tier") == 1 else 15
        last_item_count = 0

        while scroll_attempts < max_scrolls:
            page.mouse.wheel(0, 4000)
            page.wait_for_timeout(1000) # Optimized: 1s instead of 2s

            items = page.query_selector_all('div[role="article"]')
            
            # EARLY EXIT if no new items found after a few scrolls
            if len(items) == last_item_count and scroll_attempts > 5:
                break
            last_item_count = len(items)

            for item in items:
                try:
                    name_el = item.query_selector("div.fontHeadlineSmall")
                    if not name_el: continue
                    name = name_el.inner_text().strip()
                    if name in seen_names: continue
                    seen_names.add(name)

                    full_text  = item.inner_text()
                    website_el = item.query_selector('a[aria-label*="website"]')
                    website    = website_el.get_attribute("href") if website_el else ""

                    phone = ""
                    phone_match = re.search(r"(\+91[\s-]?\d{10}|0\d{2,4}[\s-]?\d{6,8}|[6-9]\d{9})", full_text)
                    if phone_match:
                        phone = normalize_phone(phone_match.group(1)) or ""

                    handle_discovery({
                        "name":    name,
                        "url":     website,
                        "phone":   phone,
                        "address": full_text.split("\n")[2] if len(full_text.split("\n")) > 2 else "",
                    }, query_obj["niche"], query_obj["city"])

                except Exception:
                    pass

            try:
                at_end = page.evaluate("() => { const f = document.querySelector('div[role=\"feed\"]'); return f && f.lastElementChild && f.lastElementChild.textContent.includes('reached the end'); }")
                if at_end or len(items) == 0: break
            except Exception: pass
            scroll_attempts += 1

        page.close()
    except Exception as e:
        log.debug(f"Maps session error [{query_obj['query']}]: {short_scrape_error(e)}")

# ═══════════════════════════════════════════════════════════════════════════
# PATTERNS & CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════
JUNK_URL_PATTERNS = re.compile(
    r"(blog|course|study|academy|tutorial|wiki|forum|news|article|review|"
    r"top-10|best-of|youtube|facebook|instagram|linkedin|twitter|pinterest|"
    r"pdf|case-study|explained|meaning|how-to|edu|gov|shopping|electrical|"
    r"tour|travel|tourism|healthcare|hospital|clinic|school|college|university|"
    r"estate|realty|property|gaming|casino|betting|grocery|supermarket|mart|"
    r"textile|visa|programme|program|ministry|post|media|publication|"
    r"accountant|accounting|finance|financial|tax|audit|wealth|investment|"
    r"capital|chartered|sales?|quora|medium|wikipedia|reddit|glassdoor|indeed|"
    r"naukri|linkedin|facebook|instagram|twitter|pinterest|amazon|ebay|flipkart|"
    r"justdial|indiamart|yellowpages|yelp|wordpress|blogspot|tumblr|wixsite|"
    r"github|gitlab|bitbucket|stackoverflow|software|tool|app|extension)", re.IGNORECASE)

JUNK_NAME_PATTERNS = re.compile(
    r"(school|college|university|hospital|clinic|electrical|tours|travels|"
    r"shopping|mall|government|department|ministry|academy|estate|realty|"
    r"properties|gaming|casino|betting|grocery|supermarket|mart|store|"
    r"textile|visa|programme|program|post|media|publication|accountant|"
    r"accounting|finance|financial|tax|audit|wealth|investment|capital|"
    r"chartered|sales?|ngo|foundation|trust|association|society|club|temple|"
    r"church|mosque|library|museum|park|zoo|cinema|theatre|stadium|gym|spa|"
    r"salon|restaurant|cafe|hotel|resort|bakery|pharmacy|diagnostic|imaging|"
    r"lawyer|advocate|court|police|army|navy|airforce|municipality|panchayat)", re.IGNORECASE)

EMAIL_RE  = re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+")
PHONE_RE  = re.compile(r'((?:\+?91[\s\-().=]*)?(?:0[\s\-().=]*)?[6-9](?:[\s\-().=]*\d){9})')
EMPTY_MARKERS = {"", "n/a", "na", "none", "null", "-", "--"}

MODEL_KEYWORDS = {
    "PPS":       ["pay per sale", "pps", "cost per sale", "cps", "commission per sale"],
    "PPL":       ["pay per lead", "ppl", "cost per lead", "cpl", "lead generation"],
    "PPC":       ["pay per click", "ppc", "cost per click", "cpc"],
    "Recurring": ["recurring commission", "recurring revenue", "monthly commission",
                  "lifetime commission", "subscription commission"],
    "Marketing": ["marketing", "advertising", "branding", "digital", "agency", "seo", "ppc"]
}

# ═══════════════════════════════════════════════════════════════════════════
# LOGGING
# ═══════════════════════════════════════════════════════════════════════════
OUT_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

if sys.platform == "win32":
    try:
        import subprocess
        subprocess.run(["chcp", "65001"], shell=True, capture_output=True)
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

# ═══════════════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════════════
def is_junk_url(url, name=None):
    if not url or not isinstance(url, str):
        return False
    if JUNK_URL_PATTERNS.search(url):
        return True
    if name and isinstance(name, str) and JUNK_NAME_PATTERNS.search(name):
        return True
    return False

def company_key(url):
    if not url or not isinstance(url, str):
        return hashlib.md5(str(random.random()).encode()).hexdigest()[:12]
    domain = urlparse(url).netloc.lower().replace("www.", "")
    return hashlib.md5(domain.encode()).hexdigest()[:12]

def has_real_value(value):
    if value is None:
        return False
    if not isinstance(value, str):
        return True
    return value.strip().lower() not in EMPTY_MARKERS

def clean_missing_value(value):
    return value if has_real_value(value) else ""

def clean_company_placeholders(company):
    for field in ("email", "phone_web", "phone", "revenue_models"):
        company[field] = clean_missing_value(company.get(field))
    return company

def is_fully_enriched(co):
    """True if all three enrichment fields are already filled."""
    return (has_real_value(co.get("email"))
            and has_real_value(co.get("phone_web"))
            and has_real_value(co.get("revenue_models")))

def url_variants(url):
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.netloc or parsed.path).lower()
    path = parsed.path if parsed.netloc else ""
    hosts = [host]
    if host.startswith("www."):
        hosts.append(host[4:])
    else:
        hosts.append(f"www.{host}")
    variants = []
    for scheme in ("https", "http"):
        for h in hosts:
            v = f"{scheme}://{h}{path}".rstrip("/")
            if v not in variants:
                variants.append(v)
    return variants

def short_scrape_error(error):
    return str(error).splitlines()[0].replace("Page.goto: ", "")

# ═══════════════════════════════════════════════════════════════════════════
# EXCEL — timed periodic save, not per-enrichment
# ═══════════════════════════════════════════════════════════════════════════
_xlsx_lock       = threading.Lock()
_last_xlsx_save  = 0.0
_xlsx_dirty      = False   # True when in-memory data is ahead of disk

def _do_save_xlsx(companies):
    """Rebuild and write the Excel file. Always call under _xlsx_lock."""
    global _last_xlsx_save, _xlsx_dirty
    try:
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Performance Agencies"
        headers = ["Name", "Website", "Email (Web)", "Mobile (Web)", "Mobile (Maps)",
                   "Revenue Models", "City", "Category", "Address", "Description", "Added At"]
        for ci, h in enumerate(headers, 1):
            cell = ws.cell(row=1, column=ci, value=h)
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = PatternFill("solid", start_color="1F4E79")
            ws.column_dimensions[get_column_letter(ci)].width = 25
        for ri, co in enumerate(companies.values(), 2):
            fields = [co.get("name"), co.get("url"), co.get("email"), co.get("phone_web"),
                      co.get("phone"), co.get("revenue_models"), co.get("region"),
                      co.get("category"), co.get("address"), co.get("description_full"),
                      co.get("added_at")]
            for ci, val in enumerate(fields, 1):
                ws.cell(row=ri, column=ci, value=val)
        tmp = XLSX_FILE.with_suffix(".xlsx.tmp")
        wb.save(tmp)
        import shutil
        shutil.move(tmp, XLSX_FILE)
        _last_xlsx_save = time.time()
        _xlsx_dirty = False
        log.info(f"💾 Saved {len(companies)} records → {XLSX_FILE}")
    except Exception as e:
        log.warning(f"Excel save error: {e}")

def save_xlsx(companies, force=False):
    """
    Save Excel only if forced OR enough time has passed since the last save.
    Marks dirty so the shutdown path always flushes.
    """
    global _xlsx_dirty
    with _xlsx_lock:
        _xlsx_dirty = True
        if force or (time.time() - _last_xlsx_save >= XLSX_SAVE_INTERVAL):
            _do_save_xlsx(companies)

def flush_xlsx(companies):
    """Force-save at shutdown if there is unflushed data."""
    with _xlsx_lock:
        if _xlsx_dirty:
            _do_save_xlsx(companies)

def load_xlsx_into_companies():
    """Load existing Excel using read_only mode to minimise RAM."""
    try:
        if not XLSX_FILE.exists():
            return {}
        wb = openpyxl.load_workbook(XLSX_FILE, read_only=True)
        ws = wb.active
        loaded = {}
        for row in ws.iter_rows(min_row=2, values_only=True):
            if row[1]:
                key = company_key(row[1])
                loaded[key] = {
                    "name": row[0], "url": row[1],
                    "email":          clean_missing_value(row[2]),
                    "phone_web":      clean_missing_value(row[3]),
                    "phone":          clean_missing_value(row[4]),
                    "revenue_models": clean_missing_value(row[5]),
                    "region": row[6], "category": row[7],
                    "address": row[8], "description_full": row[9],
                    "added_at": row[10],
                }
        wb.close()
        if loaded:
            log.info(f"📂 Loaded {len(loaded)} records from existing Excel")
        return loaded
    except Exception as e:
        log.debug(f"Could not load Excel: {e}")
        return {}

# ═══════════════════════════════════════════════════════════════════════════
# CHECKPOINT
# ═══════════════════════════════════════════════════════════════════════════
def save_checkpoint(state):
    try:
        tmp = str(CHECKPOINT_FILE) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False)
        import shutil
        shutil.move(tmp, CHECKPOINT_FILE)
    except Exception as e:
        log.debug(f"Checkpoint save error: {e}")

# ═══════════════════════════════════════════════════════════════════════════
# PHONE / EMAIL NORMALISATION
# ═══════════════════════════════════════════════════════════════════════════
def normalize_phone(phone):
    if not phone or not isinstance(phone, str):
        return None
    clean = re.sub(r"\D", "", phone.strip())
    if clean.startswith("0091"):         clean = clean[4:]
    elif clean.startswith("91") and len(clean) == 12: clean = clean[2:]
    elif clean.startswith("0") and len(clean) == 11:  clean = clean[1:]
    if len(clean) == 10 and clean[0] in "6789":
        return "+91" + clean
    return None

def normalize_phones(phone_list):
    seen, out = set(), []
    for p in phone_list:
        n = normalize_phone(p)
        if n and n not in seen:
            seen.add(n)
            out.append(n)
    return out

def clean_email(email):
    """
    Strict cleaner — rejects version strings, numeric TLDs, truncated
    domains, concat garbage (gmail.comconn), and known junk senders.
    """
    if not email:
        return ""
    email = email.strip().lower().strip(".,;:)(\"'")
    if not email or "@" not in email:
        return ""
    local, _, domain = email.rpartition("@")
    if not local or not domain or "." not in domain:
        return ""
    tld = domain.rsplit(".", 1)[-1]
    # TLD: 2-6 pure alpha chars (.in .com .org .info .co etc)
    if not re.match(r"^[a-z]{2,6}$", tld):
        return ""
    domain_parts = domain.split(".")
    # Reject if any label starts with a digit (version numbers like f1, 4)
    if any(re.match(r"^\d", p) for p in domain_parts):
        return ""
    if any(p.isdigit() for p in domain_parts):
        return ""
    if len(local) < 2 or " " in local:
        return ""
    junk = ["sentry", "example", "noreply", "no-reply", "wix", ".png", ".jpg",
            ".jpeg", ".webp", ".gif", "bootstrap", "alpinejs", "jquery",
            "webpack", "socket.io", "cloudflare", "googletagmanager",
            "cdn.jsdelivr", "cdnjs", "unpkg.com", "hotjar", "intercom"]
    if any(j in email for j in junk):
        return ""
    return email

def normalize_obfuscated_contacts(text):
    if not text:
        return ""
    text = re.sub(r"(?i)([a-z0-9_.+-])\s*(?:\[at\]|\(at\)|\sat\s)\s*([a-z0-9-])", r"\1@\2", text)
    text = re.sub(r"(?i)([a-z0-9-])\s*(?:\[dot\]|\(dot\)|\sdot\s)\s*([a-z]{2,})", r"\1.\2", text)
    return text

# ═══════════════════════════════════════════════════════════════════════════
# HTML EXTRACTION
# ═══════════════════════════════════════════════════════════════════════════
def extract_details_from_html(html_content, visible_text, page_url):
    soup = BeautifulSoup(html_content or "", "lxml")
    for script_or_style in soup(["script", "style"]):
        script_or_style.decompose()
    text = visible_text or soup.get_text(" ", strip=True)
    contact_text = normalize_obfuscated_contacts(text)
    emails = set(clean_email(e) for e in EMAIL_RE.findall(contact_text))
    phones = set(PHONE_RE.findall(contact_text))
    contact_links = []
    found_models = []
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        hl   = href.lower()
        lt   = a.get_text(" ", strip=True).lower()
        if hl.startswith("mailto:"):
            emails.update(clean_email(e) for e in EMAIL_RE.findall(href))
        elif hl.startswith("tel:") or "wa.me/" in hl or "whatsapp" in hl or "api.whatsapp.com" in hl:
            phones.update(PHONE_RE.findall(href))
        if any(w in hl or w in lt for w in ["contact", "touch", "enquir", "connect", "support", "about"]):
            abs_link = urljoin(page_url, href)
            if abs_link.startswith("http"):
                contact_links.append(abs_link)
    text_lower = text.lower()
    for model, kws in MODEL_KEYWORDS.items():
        if any(kw in text_lower for kw in kws):
            found_models.append(model)
    meta = soup.find("meta", attrs={"name": "description"})
    description = (meta.get("content") or "")[:300] if meta else ""
    return {
        "emails":        {e for e in emails if e},
        "phones":        set(normalize_phones(list(phones))),
        "models":        list(dict.fromkeys(found_models)),
        "description":   description,
        "contact_links": list(dict.fromkeys(contact_links)),
        "text_length":   len(text),
    }

def merge_extracted_details(target, src):
    target["emails"].update(src.get("emails", set()))
    target["phones"].update(src.get("phones", set()))
    for m in src.get("models", []):
        if m not in target["models"]:
            target["models"].append(m)
    if not target["description"] and src.get("description"):
        target["description"] = src["description"]
    target["text_length"] += src.get("text_length", 0)

# ═══════════════════════════════════════════════════════════════════════════
# TWO-PHASE WEBSITE SCRAPER
# ═══════════════════════════════════════════════════════════════════════════
_REQ_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

def _phase1_requests(base_url):
    total = {"emails": set(), "phones": set(), "models": [], "description": "", "text_length": 0}
    contact_hints = []
    resolved = base_url
    session = requests.Session()
    session.headers.update(_REQ_HEADERS)
    for variant in url_variants(base_url):
        try:
            r = session.get(variant, timeout=REQ_TIMEOUT, allow_redirects=True, verify=False)
            if r.ok and r.text:
                if any(p in r.text.lower() for p in ["cloudflare", "captcha", "security check", "robot", "incapsula"]):
                    return total, contact_hints, False
                resolved = r.url
                d = extract_details_from_html(r.text, "", resolved)
                merge_extracted_details(total, d)
                contact_hints = [urljoin(resolved, lk) for lk in d.get("contact_links", [])
                                 if lk.startswith("http") or lk.startswith("/")]
                if d["text_length"] > 1200: break
        except Exception: pass
    if total["text_length"] <= 1200:
        return total, contact_hints, False
    if not (total["emails"] or total["phones"]):
        guesses = [resolved.rstrip("/") + s for s in ["/contact", "/contact-us", "/about", "/about-us", "/reach-us", "/enquiry"]]
        candidates = list(dict.fromkeys(contact_hints + guesses))[:6]
        for cand in candidates:
            try:
                r = session.get(cand, timeout=8, allow_redirects=True, verify=False)
                if r.ok and r.text:
                    merge_extracted_details(total, extract_details_from_html(r.text, "", r.url))
                    if total["emails"] and total["phones"]: break
            except Exception: pass
    return total, contact_hints, True

def _phase2_playwright(base_url, contact_hints=None):
    if not PLAYWRIGHT_OK:
        return {"emails": set(), "phones": set(), "models": [], "description": "", "text_length": 0}
    total = {"emails": set(), "phones": set(), "models": [], "description": "", "text_length": 0}
    contact_hints = contact_hints or []
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(user_agent=_REQ_HEADERS["User-Agent"], ignore_https_errors=True, viewport={'width': 1920, 'height': 1080})
            page = ctx.new_page()
            page.route("**/*", lambda route: route.abort() if route.request.resource_type in ["image", "media", "font"] else route.continue_())
            queue = url_variants(base_url)[:2]
            visited = set()
            homepage_done = False
            def _visit(url):
                nonlocal homepage_done
                if url in visited: return
                visited.add(url)
                try:
                    pw_resp = page.goto(url, timeout=30000, wait_until="domcontentloaded")
                    page.wait_for_timeout(3000)
                    try: page.wait_for_load_state("networkidle", timeout=5000)
                    except Exception: pass
                    html = page.content()
                    try: vis = page.inner_text("body") + " " + page.title()
                    except Exception: vis = ""
                    d = extract_details_from_html(html, vis, pw_resp.url if pw_resp else url)
                    merge_extracted_details(total, d)
                    if not homepage_done:
                        homepage_done = True
                        try:
                            dom_links = page.evaluate("() => Array.from(document.querySelectorAll('a[href]')).map(a => a.href).filter(h => { const v = h.toLowerCase(); return v.includes('contact') || v.includes('about') || v.includes('enquir') || v.includes('reach'); })")
                            for lk in set(dom_links):
                                if lk.startswith("http") and lk not in queue and len(queue) < 5: queue.append(lk)
                        except Exception: pass
                        for h in contact_hints:
                            if h not in queue and len(queue) < 5: queue.append(h)
                except Exception: pass
            _visit(queue[0])
            if not (total["emails"] and total["phones"]):
                for extra in list(queue[1:]):
                    _visit(extra)
                    if total["emails"] and total["phones"]: break
            browser.close()
    except Exception: pass
    return total

def _pack_result(total):
    clean_emails = list(dict.fromkeys(e for e in total["emails"] if e))[:3]
    clean_phones = list(dict.fromkeys(p for p in total["phones"] if p))[:2]
    models       = total["models"]
    return {
        "email":           ", ".join(clean_emails) if clean_emails else "",
        "phone_web":       ", ".join(clean_phones) if clean_phones else "",
        "revenue_models":  ", ".join(models) if models else "",
        "description_full": total.get("description", ""),
    }

# ═══════════════════════════════════════════════════════════════════════════
# INTERNET CHECK
# ═══════════════════════════════════════════════════════════════════════════
def wait_for_internet(target_host="8.8.8.8", port=53, timeout=5):
    import socket
    while True:
        try:
            socket.setdefaulttimeout(timeout)
            socket.socket(socket.AF_INET, socket.SOCK_STREAM).connect((target_host, port))
            return
        except Exception: time.sleep(10)

def scrape_website_deep_req(url):
    """Phase 1: Fast Requests scrape."""
    if not url or "http" not in url: return {}, [], False
    wait_for_internet()
    base = url.rstrip("/")
    log.info(f"      [REQ] Scraping: {base}")
    total, hints, ok = _phase1_requests(base)
    return _pack_result(total), hints, ok

def scrape_website_deep_pw(url, hints=None):
    """Phase 2: Heavy Playwright scrape."""
    if not url or "http" not in url: return {}
    wait_for_internet()
    base = url.rstrip("/")
    log.info(f"      [PW]  Scraping: {base}")
    total = _phase2_playwright(base, hints)
    return _pack_result(total)

# ═══════════════════════════════════════════════════════════════════════════
# ENRICHMENT
# ═══════════════════════════════════════════════════════════════════════════
def _apply_enrichment_results(key, details, companies):
    """Merges newly found details into the global record and triggers save."""
    if not details: return False
    with _lock:
        record = companies.get(key, {})
        if not record: return False
        merged = {}
        found_new = False
        for field in ("email", "phone_web", "revenue_models", "description_full"):
            new_val = details.get(field)
            if has_real_value(new_val) and new_val != record.get(field):
                merged[field] = new_val
                found_new = True
            elif has_real_value(record.get(field)):
                merged[field] = record[field]
        
        if found_new:
            record.update(merged)
            clean_company_placeholders(record)
            companies[key] = record
            save_xlsx(companies)
            return True
    return False

def background_enrich_req(key, co, companies):
    """Phase 1 Worker (Requests). Falls back to PW if no data found."""
    url = co.get("url")
    if not url: return
    with _lock:
        if is_fully_enriched(companies.get(key, {})): return

    log.info(f"   🌐 [REQ] Enriching: {co.get('name', '')[:35]}")
    try:
        details, hints, ok = scrape_website_deep_req(url)
        _apply_enrichment_results(key, details, companies)
        
        # Trigger Fallback if Phase 1 failed or found nothing useful
        has_contact = details.get("email") or details.get("phone_web")
        if not ok or not has_contact:
            log.debug(f"      ⏭️  Fallback to PW for {url}")
            queue_pw_enrichment(key, co, hints)
    except Exception as e:
        log.debug(f"      Error in REQ enrichment for {url}: {e}")

def background_enrich_pw(key, co, companies, hints=None):
    """Phase 2 Worker (Playwright)."""
    url = co.get("url")
    if not url: return
    with _lock:
        if is_fully_enriched(companies.get(key, {})): return

    log.info(f"   🌐 [PW]  Enriching: {co.get('name', '')[:35]}")
    try:
        details = scrape_website_deep_pw(url, hints)
        _apply_enrichment_results(key, details, companies)
    except Exception as e:
        log.debug(f"      Error in PW enrichment for {url}: {e}")

# ═══════════════════════════════════════════════════════════════════════════
# LOCATIONS + NICHES
# ═══════════════════════════════════════════════════════════════════════════
TIER_1_CITIES = [
    # "Mumbai", "Delhi", "New Delhi", "Bangalore",
    # "Hyderabad", "Ahmedabad", "Chennai", "Kolkata",
    # "Surat", "Pune", "Jaipur", "Lucknow",
    # "Kanpur", "Nagpur", "Indore", "Thane",
    # "Bhopal", "Visakhapatnam", "Patna", "Vadodara",
    # "Ghaziabad", "Ludhiana", "Agra", "Nashik",
    # "Faridabad", "Meerut", "Rajkot", "Varanasi",
    # "Srinagar", "Aurangabad", "Dhanbad", "Amritsar",
    # "Navi Mumbai", "Allahabad", "Ranchi", "Howrah",
    # "Jabalpur", "Gwalior", "Vijayawada", "Jodhpur",
    # "Madurai", "Raipur", "Kota", "Guwahati",
    # "Chandigarh", "Gurgaon", "Noida", "Greater Noida",
    # "Coimbatore", "Kochi", "Dehradun", "Bhubaneswar",
    # "Gandhinagar", "Mohali", "Zirakpur", "Panchkula",
    # "Secunderabad", "Trivandrum", "Mangalore", "Mysore",
    # "Pondicherry"
]
CITY_FILE = Path(__file__).parent / "non_matching_cities.json"

with open(CITY_FILE, "r", encoding="utf-8") as f:
    TIER_2_CITIES = json.load(f)
# TIER_2_CITIES = [
#     "Achalpur", "Achhnera", "Adalaj", "Adilabad",
#     "Adityapur", "Adoni", "Adoor", "Adra",
#     "Adyar", "Afzalpur", "Agartala", "Ahmednagar",
#     "Aizawl", "Ajmer", "Akola", "Akot",
#     "Alappuzha", "Aligarh", "AlipurdUrban Agglomerationr", "Alirajpur",
#     "Alwar", "Amalapuram", "Amalner", "Ambejogai",
#     "Ambikapur", "Amravati", "Amreli", "Amroha",
#     "Anakapalle", "Anand", "Anantapur", "Anantnag",
#     "Anjangaon", "Anjar", "Ankleshwar", "Arakkonam",
#     "Arambagh", "Araria", "Arrah", "Arsikere",
#     "Aruppukkottai", "Arvi", "Arwal", "Asansol",
#     "Asarganj", "Ashok Nagar", "Athni", "Attingal",
#     "Azamgarh", "Bagaha", "Bageshwar", "Bahadurgarh",
#     "Baharampur", "Bahraich", "Balaghat", "Balangir",
#     "Baleshwar Town", "Ballari", "Balurghat", "Bankura",
#     "Bapatla", "Baramula", "Barbil", "Bargarh",
#     "Barh", "Baripada Town", "Barmer", "Barnala",
#     "Barpeta", "Batala", "Bathinda", "Begusarai",
#     "Belagavi", "Bellampalle", "Belonia", "Bengaluru",
#     "Bettiah", "BhabUrban Agglomeration", "Bhadrachalam", "Bhadrak",
#     "Bhagalpur", "Bhainsa", "Bharatpur", "Bharuch",
#     "Bhatapara", "Bhavnagar", "Bhawanipatna", "Bheemunipatnam",
#     "Bhilai Nagar", "Bhilwara", "Bhimavaram", "Bhiwandi",
#     "Bhiwani", "Bhongir", "Bhuj", "Bikaner",
#     "Bilaspur", "Bobbili", "Bodhan", "Bokaro Steel City",
#     "Bongaigaon City", "Brahmapur", "Buxar", "Byasanagar",
#     "Chaibasa", "Chalakudy", "Chandausi", "Changanassery",
#     "Charkhi Dadri", "Chatra", "Cherthala", "Chhapra",
#     "Chikkamagaluru", "Chilakaluripet", "Chirala", "Chirkunda",
#     "Chirmiri", "Chittoor", "Chittur-Thathamangalam", "Cuttack",
#     "Dalli-Rajhara", "Darbhanga", "Darjiling", "Davanagere",
#     "Deesa", "Dehri-on-Sone", "Deoghar", "Dhamtari",
#     "Dharmanagar", "Dharmavaram", "Dhenkanal", "Dhoraji",
#     "Dhubri", "Dhule", "Dhuri", "Dibrugarh",
#     "Dimapur", "Diphu", "Dispur", "Dumka",
#     "Dumraon", "Durg", "Eluru", "English Bazar",
#     "Erode", "Etawah", "Faridkot", "Farooqnagar",
#     "Fatehabad", "Fatehpur Sikri", "Fazilka", "Firozabad",
#     "Firozpur", "Firozpur Cantt.", "Forbesganj", "Gadwal",
#     "Gangarampur", "Ganjbasoda", "Gaya", "Giridih",
#     "Goalpara", "Gobichettipalayam", "Gobindgarh", "Godhra",
#     "Gohana", "Gokak", "Gooty", "Gopalganj",
#     "Gudivada", "Gudur", "Gumia", "Guntakal",
#     "Guntur", "Gurdaspur", "Guruvayoor", "Habra",
#     "Hajipur", "Haldwani-cum-Kathgodam", "Hansi", "Hapur",
#     "Hardoi ", "Hardwar", "Hazaribag", "Hindupur",
#     "Hisar", "Hoshiarpur", "Hubli-Dharwad", "Hugli-Chinsurah",
#     "Ichalkaranji", "Imphal", "Itarsi", "Jagdalpur",
#     "Jaggaiahpet", "Jagraon", "Jagtial", "Jalandhar",
#     "Jalandhar Cantt.", "Jalpaiguri", "Jamalpur", "Jammalamadugu",
#     "Jammu", "Jamnagar", "Jamshedpur", "Jamui",
#     "Jangaon", "Jatani", "Jehanabad", "Jhansi",
#     "Jhargram", "Jharsuguda", "Jhumri Tilaiya", "Jind",
#     "Jorhat", "Kadapa", "Kadi", "Kadiri",
#     "Kagaznagar", "Kailasahar", "Kaithal", "Kakinada",
#     "Kalimpong", "Kalpi", "Kalyan-Dombivali", "Kamareddy",
#     "Kancheepuram", "Kandukur", "Kanhangad", "Kannur",
#     "Kapadvanj", "Kapurthala", "Karaikal", "Karimganj",
#     "Karimnagar", "Karjat", "Karnal", "Karur",
#     "Karwar", "Kasaragod", "Kashipur", "KathUrban Agglomeration",
#     "Katihar", "Kavali", "Kayamkulam", "Kendrapara",
#     "Kendujhar", "Keshod", "Khair", "Khambhat",
#     "Khammam", "Khanna", "Kharagpur", "Kharar",
#     "Khowai", "Kishanganj", "Kodungallur", "Kohima",
#     "Kolar", "Kollam", "Koratla", "Korba",
#     "Kot Kapura", "Kothagudem", "Kottayam", "Kovvur",
#     "Koyilandy", "Kozhikode", "Kullu", "Kunnamkulam",
#     "Kurnool", "Kyathampalle", "Lachhmangarh", "Ladnu",
#     "Ladwa", "Lahar", "Laharpur", "Lakheri",
#     "Lakhimpur", "Lakhisarai", "Lakshmeshwar", "Lal Gopalganj Nindaura",
#     "Lalganj", "Lalgudi", "Lalitpur", "Lalsot",
#     "Lanka", "Lar", "Lathi", "Latur",
#     "Lilong", "Limbdi", "Lingsugur", "Loha",
#     "Lohardaga", "Lonar", "Lonavla", "Longowal",
#     "Loni", "Losal", "Lumding", "Lunawada",
#     "Lunglei", "Macherla", "Machilipatnam", "Madanapalle",
#     "Maddur", "Madhepura", "Madhubani", "Madhugiri",
#     "Madhupur", "Madikeri", "Magadi", "Mahad",
#     "Mahalingapura", "Maharajganj", "Maharajpur", "Mahasamund",
#     "Mahbubnagar", "Mahe", "Mahemdabad", "Mahendragarh",
#     "Mahesana", "Mahidpur", "Mahnar Bazar", "Mahuva",
#     "Maihar", "Mainaguri", "Makhdumpur", "Makrana",
#     "Malaj Khand", "Malappuram", "Malavalli", "Malda",
#     "Malegaon", "Malerkotla", "Malkangiri", "Malkapur",
#     "Malout", "Malpura", "Malur", "Manachanallur",
#     "Manali", "Manasa", "Manavadar", "Manawar",
#     "Mancherial", "Mandalgarh", "Mandamarri", "Mandapeta",
#     "Mandawa", "Mandi", "Mandi Dabwali", "Mandideep",
#     "Mandla", "Mandsaur", "Mandvi", "Mandya",
#     "Manendragarh", "Maner", "Mangaldoi", "Mangaluru",
#     "Mangalvedhe", "Manglaur", "Mangrol", "Mangrulpir",
#     "Manihari", "Manjlegaon", "Mankachar", "Manmad",
#     "Mansa", "Manuguru", "Manvi", "Manwath",
#     "Mapusa", "Margao", "Margherita", "Marhaura",
#     "Mariani", "Marigaon", "Markapur", "Marmagao",
#     "Masaurhi", "Mathabhanga", "Mathura", "Mattannur",
#     "Mauganj", "Mavelikkara", "Mavoor", "Mayang Imphal",
#     "Medak", "Medininagar (Daltonganj)", "Medinipur", "Mehkar",
#     "Memari", "Merta City", "Mhaswad", "Mhow Cantonment",
#     "Mhowgaon", "Mihijam", "Mira-Bhayandar", "Mirganj",
#     "Miryalaguda", "Mirzapur", "Modasa", "Modinagar",
#     "Moga", "Mokameh", "Mokokchung", "Monoharpur",
#     "Moradabad", "Morena", "Morinda, India", "Morshi",
#     "Morvi", "Motihari", "Motipur", "Mount Abu",
#     "Mudabidri", "Mudalagi", "Muddebihal", "Mudhol",
#     "Mukerian", "Mukhed", "Muktsar", "Mul",
#     "Mulbagal", "Multai", "Mundargi", "Mundi",
#     "Mungeli", "Munger", "Murliganj", "Murshidabad",
#     "Murtijapur", "Murwara (Katni)", "Musabani", "Mussoorie",
#     "Muvattupuzha", "Muzaffarpur", "Nabadwip", "Nabarangapur",
#     "Nabha", "Nadbai", "Nadiad", "Nagaon",
#     "Nagapattinam", "Nagar", "Nagari", "Nagarkurnool",
#     "Nagaur", "Nagda", "Nagercoil", "Nagina",
#     "Nagla", "Nahan", "Naharlagun", "Naidupet",
#     "Naihati", "Naila Janjgir", "Nainital", "Nainpur",
#     "Najibabad", "Nakodar", "Nakur", "Nalbari",
#     "Namagiripettai", "Namakkal", "Nanded-Waghala", "Nandgaon",
#     "Nandivaram-Guduvancheri", "Nandura", "Nandurbar", "Nandyal",
#     "Nangal", "Nanjangud", "Nanjikottai", "Nanpara",
#     "Narasapuram", "Narasaraopet", "Naraura", "Narayanpet",
#     "Nargund", "Narkatiaganj", "Narkhed", "Narnaul",
#     "Narsinghgarh", "Narsipatnam", "Narwana", "Nasirabad",
#     "Natham", "Nathdwara", "Naugachhia", "Naugawan Sadat",
#     "Nautanwa", "Navalgund", "Navsari", "Nawabganj",
#     "Nawada", "Nawanshahr", "Nawapur", "Nedumangad",
#     "Neem-Ka-Thana", "Neemuch", "Nehtaur", "Nelamangala",
#     "Nellikuppam", "Nellore", "Nepanagar", "Neyveli (TS)",
#     "Neyyattinkara", "Nidadavole", "Nilambur", "Nilanga",
#     "Nimbahera", "Nirmal", "Niwai", "Niwari",
#     "Nizamabad", "Nohar", "Nokha", "Nongstoin",
#     "Noorpur", "North Lakhimpur", "Nowgong", "Nowrozabad (Khodargama)",
#     "Nuzvid", "O' Valley", "Obra", "Oddanchatram",
#     "Ongole", "Orai", "Osmanabad", "Ottappalam",
#     "Ozar", "P.N.Patti", "Pachora", "Pachore",
#     "Pacode", "Padmanabhapuram", "Padra", "Padrauna",
#     "Paithan", "Pakaur", "Palacole", "Palai",
#     "Palakkad", "Palampur", "Palani", "Palanpur",
#     "Palasa Kasibugga", "Palghar", "Pali", "Palia Kalan",
#     "Palitana", "Palladam", "Pallapatti", "Pallikonda",
#     "Palwal", "Palwancha", "Panagar", "Panagudi",
#     "Panaji", "Panamattom", "Panchla", "PandUrban Agglomeration",
#     "Pandharkaoda", "Pandharpur", "Pandhurna", "Panipat",
#     "Panna", "Panniyannur", "Panruti", "Panvel",
#     "Pappinisseri", "Paradip", "Paramakudi", "Parangipettai",
#     "Parasi", "Paravoor", "Parbhani", "Pardi",
#     "Parlakhemundi", "Parli", "Partur", "Parvathipuram",
#     "Pasan", "Paschim Punropara", "Pasighat", "Patan",
#     "Pathanamthitta", "Pathankot", "Pathardi", "Pathri",
#     "Patiala", "Patratu", "Pattamundai", "Patti",
#     "Pattran", "Pattukkottai", "Patur", "Pauni",
#     "Pauri", "Pavagada", "Pedana", "Peddapuram",
#     "Pehowa", "Pen", "Perambalur", "Peravurani",
#     "Peringathur", "Perinthalmanna", "Periyakulam", "Periyasemur",
#     "Pernampattu", "Perumbavoor", "Petlad", "Phagwara",
#     "Phalodi", "Phaltan", "Phillaur", "Phulabani",
#     "Phulera", "Phulpur", "Phusro", "Pihani",
#     "Pilani", "Pilibanga", "Pilibhit", "Pilkhuwa",
#     "Pindwara", "Pinjore", "Pipar City", "Pipariya",
#     "Piriyapatna", "Piro", "Pithampur", "Pithapuram",
#     "Pithoragarh", "Pollachi", "Polur", "Ponnani",
#     "Ponneri", "Ponnur", "Porbandar", "Porsa",
#     "Port Blair", "Powayan", "Prantij", "Pratapgarh",
#     "Prithvipur", "Proddatur", "Pudukkottai", "Pudupattinam",
#     "Pukhrayan", "Pulgaon", "Puliyankudi", "Punalur",
#     "Punch", "Punganur", "Punjaipugalur", "Puranpur",
#     "Puri", "Purna", "Purnia", "PurqUrban Agglomerationzi",
#     "Purulia", "Purwa", "Pusad", "Puthuppally",
#     "Puttur", "Qadian", "Raayachuru", "Rabkavi Banhatti",
#     "Radhanpur", "Rae Bareli", "Rafiganj", "Raghogarh-Vijaypur",
#     "Raghunathganj", "Raghunathpur", "Rahatgarh", "Rahuri",
#     "Raiganj", "Raigarh", "Raikot", "Rairangpur",
#     "Raisen", "Raisinghnagar", "Rajagangapur", "Rajahmundry",
#     "Rajakhera", "Rajaldesar", "Rajam", "Rajampet",
#     "Rajapalayam", "Rajauri", "Rajgarh", "Rajgarh (Alwar)",
#     "Rajgarh (Churu)", "Rajgir", "Rajnandgaon", "Rajpipla",
#     "Rajpura", "Rajsamand", "Rajula", "Rajura",
#     "Ramachandrapuram", "Ramagundam", "Ramanagaram", "Ramanathapuram",
#     "Ramdurg", "Rameshwaram", "Ramganj Mandi", "Ramgarh",
#     "Ramnagar", "Ramngarh", "Rampur", "Rampur Maniharan",
#     "Rampura Phul", "Rampurhat", "Ramtek", "Ranaghat",
#     "Ranavav", "Ranebennuru", "Rangia", "Rania",
#     "Ranibennur", "Ranipet", "Rapar", "Rasipuram",
#     "Rasra", "Ratangarh", "Rath", "Ratia",
#     "Ratlam", "Ratnagiri", "Rau", "Raurkela",
#     "Raver", "Rawatbhata", "Rawatsar", "Raxaul Bazar",
#     "Rayachoti", "Rayadurg", "Rayagada", "Reengus",
#     "Rehli", "Renigunta", "Renukoot", "Reoti",
#     "Repalle", "Revelganj", "Rewa", "Rewari",
#     "Rishikesh", "Risod", "Robertsganj", "Robertson Pet",
#     "Rohtak", "Ron", "Roorkee", "Rosera",
#     "Rudauli", "Rudrapur", "Rupnagar", "SUrban Agglomerationr",
#     "Sabalgarh", "Sadabad", "Sadalagi", "Sadasivpet",
#     "Sadri", "Sadulpur", "Sadulshahar", "Safidon",
#     "Safipur", "Sagar", "Sagara", "Sagwara",
#     "Saharanpur", "Saharsa", "Sahaspur", "Sahaswan",
#     "Sahawar", "Sahibganj", "Sahjanwa", "Saidpur",
#     "Saiha", "Sailu", "Sainthia", "Sakaleshapura",
#     "Sakti", "Salaya", "Salem", "Salur",
#     "Samalkha", "Samalkot", "Samana", "Samastipur",
#     "Sambalpur", "Sambhal", "Sambhar", "Samdhan",
#     "Samthar", "Sanand", "Sanawad", "Sanchore",
#     "Sandi", "Sandila", "Sanduru", "Sangamner",
#     "Sangareddy", "Sangaria", "Sangli", "Sangole",
#     "Sangrur", "Sankarankovil", "Sankari", "Sankeshwara",
#     "Santipur", "Sarangpur", "Sardarshahar", "Sardhana",
#     "Sarni", "Sarsod", "Sasaram", "Sasvad",
#     "Satana", "Satara", "Sathyamangalam", "Satna",
#     "Sattenapalle", "Sattur", "Saunda", "Saundatti-Yellamma",
#     "Sausar", "Savanur", "Savarkundla", "Savner",
#     "Sawai Madhopur", "Sawantwadi", "Sedam", "Sehore",
#     "Sendhwa", "Seohara", "Seoni", "Seoni-Malwa",
#     "Shahabad", "Shahabad, Hardoi", "Shahabad, Rampur", "Shahade",
#     "Shahbad", "Shahdol", "Shahganj", "Shahjahanpur",
#     "Shahpur", "Shahpura", "Shajapur", "Shamgarh",
#     "Shamli", "Shamsabad, Agra", "Shamsabad, Farrukhabad", "Shegaon",
#     "Sheikhpura", "Shendurjana", "Shenkottai", "Sheoganj",
#     "Sheohar", "Sheopur", "Sherghati", "Sherkot",
#     "Shiggaon", "Shikaripur", "Shikarpur, Bulandshahr", "Shikohabad",
#     "Shillong", "Shimla", "Shirdi", "Shirpur-Warwade",
#     "Shirur", "Shishgarh", "Shivamogga", "Shivpuri",
#     "Sholavandan", "Sholingur", "Shoranur", "Shrigonda",
#     "Shrirampur", "Shrirangapattana", "Shujalpur", "Siana",
#     "Sibsagar", "Siddipet", "Sidhi", "Sidhpur",
#     "Sidlaghatta", "Sihor", "Sihora", "Sikanderpur",
#     "Sikandra Rao", "Sikandrabad", "Sikar", "Silao",
#     "Silapathar", "Silchar", "Siliguri", "Sillod",
#     "Silvassa", "Simdega", "Sindagi", "Sindhagi",
#     "Sindhnur", "Singrauli", "Sinnar", "Sira",
#     "Sircilla", "Sirhind Fatehgarh Sahib", "Sirkali", "Sirohi",
#     "Sironj", "Sirsa", "Sirsaganj", "Sirsi",
#     "Siruguppa", "Sitamarhi", "Sitapur", "Sitarganj",
#     "Sivaganga", "Sivagiri", "Sivakasi", "Siwan",
#     "Sohagpur", "Sohna", "Sojat", "Solan",
#     "Solapur", "Sonamukhi", "Sonepur", "Songadh",
#     "Sonipat", "Sopore", "Soro", "Soron",
#     "Soyagaon", "Sri Madhopur", "Srikakulam", "Srikalahasti",
#     "Srinivaspur", "Srirampore", "Srisailam Project (Right Flank Colony) Township", "Srivilliputhur",
#     "Sugauli", "Sujangarh", "Sujanpur", "Sullurpeta",
#     "Sultanganj", "Sultanpur", "Sumerpur", "Sunabeda",
#     "Sunam", "Sundargarh", "Sundarnagar", "Supaul",
#     "Surandai", "Surapura", "Suratgarh", "Suri",
#     "Suriyampalayam", "Suryapet", "Tadepalligudem", "Tadpatri",
#     "Takhatgarh", "Taki", "Talaja", "Talcher",
#     "Talegaon Dabhade", "Talikota", "Taliparamba", "Talode",
#     "Talwara", "Tamluk", "Tanda", "Tandur",
#     "Tanuku", "Tarakeswar", "Tarana", "Taranagar",
#     "Taraori", "Tarbha", "Tarikere", "Tarn Taran",
#     "Tasgaon", "Tehri", "Tekkalakote", "Tenali",
#     "Tenkasi", "Tenu dam-cum-Kathhara", "Terdal", "Tezpur",
#     "Thakurdwara", "Thammampatti", "Thana Bhawan", "Thanesar",
#     "Thangadh", "Thanjavur", "Tharad", "Tharamangalam",
#     "Tharangambadi", "Theni Allinagaram", "Thirumangalam", "Thirupuvanam",
#     "Thiruthuraipoondi", "Thiruvalla", "Thiruvallur", "Thiruvananthapuram",
#     "Thiruvarur", "Thodupuzha", "Thoubal", "Thrissur",
#     "Thuraiyur", "Tikamgarh", "Tilda Newra", "Tilhar",
#     "Tindivanam", "Tinsukia", "Tiptur", "Tirora",
#     "Tiruchendur", "Tiruchengode", "Tiruchirappalli", "Tirukalukundram",
#     "Tirukkoyilur", "Tirunelveli", "Tirupathur", "Tirupati",
#     "Tiruppur", "Tirur", "Tiruttani", "Tiruvannamalai",
#     "Tiruvethipuram", "Tiruvuru", "Tirwaganj", "Titlagarh",
#     "Tittakudi", "Todabhim", "Todaraisingh", "Tohana",
#     "Tonk", "Tuensang", "Tuljapur", "Tulsipur",
#     "Tumkur", "Tumsar", "Tundla", "Tuni",
#     "Tura", "Uchgaon", "Udaipur", "Udaipurwati",
#     "Udgir", "Udhagamandalam", "Udhampur", "Udumalaipettai",
#     "Udupi", "Ujhani", "Ujjain", "Umarga",
#     "Umaria", "Umarkhed", "Umbergaon", "Umred",
#     "Umreth", "Una", "Unjha", "Unnamalaikadai",
#     "Unnao", "Upleta", "Uran", "Uran Islampur",
#     "Uravakonda", "Urmar Tanda", "Usilampatti", "Uthamapalayam",
#     "Uthiramerur", "Utraula", "Vadakkuvalliyur", "Vadalur",
#     "Vadgaon Kasba", "Vadipatti", "Vadnagar", "Vaijapur",
#     "Vaikom", "Valparai", "Valsad", "Vandavasi",
#     "Vaniyambadi", "Vapi", "Varkala", "Vasai-Virar",
#     "Vatakara", "Vedaranyam", "Vellakoil", "Vellore",
#     "Venkatagiri", "Veraval", "Vidisha", "Vijainagar, Ajmer",
#     "Vijapur", "Vijayapura", "Vijaypur", "Vikarabad",
#     "Vikramasingapuram", "Viluppuram", "Vinukonda", "Viramgam",
#     "Virudhachalam", "Virudhunagar", "Visnagar", "Viswanatham",
#     "Vita", "Vizianagaram", "Vrindavan", "Vyara",
#     "Wadgaon Road", "Wadhwan", "Wadi", "Wai",
#     "Wanaparthy", "Wani", "Wankaner", "Wara Seoni",
#     "Warangal", "Wardha", "Warhapur", "Warisaliganj",
#     "Warora", "Warud", "Washim", "Wokha",
#     "Yadgir", "Yamunanagar", "Yanam", "Yavatmal",
#     "Yawal", "Yellandu", "Yemmiganur", "Yerraguntla",
#     "Yevla", "Zaidpur", "Zamania", "Zira",
#     "Zunheboto"
# ]

NICHES = [
    "Digital Marketing Agency",
    "Affiliate Marketing Agency",
    "Sales & Marketing Agency",
    "Performance Marketing Agency",
    "Lead Generation Agency",
    "PPC & Google Ads Agency",
    "B2B Lead Generation Company",
    "Growth Marketing Agency",
    "CPA Marketing Network",
    "CPL Marketing Agency",
    "Advertising Agency",
    "Marketing Consultancy",
]

def build_all_queries():
    t1 = [{"city": c, "niche": n, "query": f"{n} in {c}", "tier": 1} for n in NICHES for c in TIER_1_CITIES]
    random.shuffle(t1)
    t2 = [{"city": c, "niche": n, "query": f"{n} in {c}", "tier": 2} for n in NICHES for c in TIER_2_CITIES]
    random.shuffle(t2)
    return t1 + t2

def run(reset=False, restart=False):
    global _enrich_req_pool, _enrich_pw_pool, _companies_global
    if reset and CHECKPOINT_FILE.exists(): CHECKPOINT_FILE.unlink()
    
    state = {"companies": {}, "done_queries": []}
    if CHECKPOINT_FILE.exists():
        with open(CHECKPOINT_FILE, encoding="utf-8") as f: state = json.load(f)
    if restart: state["done_queries"] = []

    raw = state.get("companies", {})
    _companies_global = {}
    for co in raw.values():
        clean_company_placeholders(co)
        if not is_junk_url(co.get("url"), co.get("name")):
            k = company_key(co.get("url"))
            if k not in _companies_global: _companies_global[k] = co
    
    # Load from Excel to ensure we don't re-scrape
    existing_excel = load_xlsx_into_companies()
    _companies_global.update(existing_excel)
    
    initial_count = len(_companies_global)
    # Target 10,000 NEW leads on top of existing ones
    total_target = initial_count + TARGET 
    
    done_queries = set(state["done_queries"])
    pending = [q for q in build_all_queries() if q["query"] not in done_queries]
    
    log.info(f"🚀 Starting Scraper | Existing: {initial_count} | New Target: {TARGET} | Total Goal: {total_target}")
    log.info(f"🔎 {len(pending)} Queries pending.")
    
    pbar = tqdm(total=total_target, desc="Total Unique") if TQDM_OK else None
    if pbar: pbar.update(initial_count)
    
    _enrich_req_pool = ThreadPoolExecutor(max_workers=ENRICH_THREADS_REQ)
    _enrich_pw_pool  = ThreadPoolExecutor(max_workers=ENRICH_THREADS_PW)
    
    query_count = 0
    try:
        with ThreadPoolExecutor(max_workers=MAX_MAPS_WORKERS + MAX_SEARCH_WORKERS) as pool:
            search_futures = {pool.submit(scrape_search_query, q): q for q in pending}
            maps_futures = {pool.submit(scrape_maps_query, q): q for q in pending}
            all_futures = {**search_futures, **maps_futures}
            
            for f in as_completed(all_futures):
                if len(_companies_global) >= total_target:
                    log.info(f"🎯 Target of {total_target} reached!")
                    break
                
                q_obj = all_futures[f]
                try:
                    f.result()
                except Exception as e:
                    log.debug(f"Query thread error: {e}")
                
                with _lock:
                    done_queries.add(q_obj["query"])
                    query_count += 1
                    if query_count % CHECKPOINT_EVERY == 0:
                        state["done_queries"] = list(done_queries)
                        state["companies"]    = _companies_global
                        save_checkpoint(state)
                        save_xlsx(_companies_global)
                    if pbar:
                        pbar.n = len(_companies_global)
                        pbar.refresh()
                        
    except KeyboardInterrupt:
        log.info("⚠️  Interrupted by user...")
    finally:
        log.info("⏳ Shutting down enrichment pools...")
        if _enrich_req_pool: _enrich_req_pool.shutdown(wait=True)
        if _enrich_pw_pool:  _enrich_pw_pool.shutdown(wait=True)
        
        state["done_queries"] = list(done_queries)
        state["companies"]    = _companies_global
        save_checkpoint(state)
        flush_xlsx(_companies_global)
        log.info(f"✅ Finished! Total unique records: {len(_companies_global)}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--restart", action="store_true")
    parser.add_argument("--target", type=int)
    args = parser.parse_args()
    if args.target: TARGET = args.target
    run(reset=args.reset, restart=args.restart)
