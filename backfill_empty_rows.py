#!/usr/bin/env python3
"""
backfill_empty_rows.py
──────────────────────
Re-scrapes every row in india_performance_agencies_v7.xlsx that is missing
ANY of: Email, Mobile (Web), Revenue Models.

Uses the same two-phase logic as the fixed india_affiliate_scraper.py:
  Phase 1 — requests + BeautifulSoup (fast, no browser)
  Phase 2 — Playwright, only if Phase 1 got nothing
"""

import os, re, sys, json, time, logging, argparse, warnings, threading
from pathlib import Path
from urllib.parse import urlparse, urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed

warnings.filterwarnings("ignore")

import requests
from bs4 import BeautifulSoup
import openpyxl
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_OK = True
except ImportError:
    PLAYWRIGHT_OK = False

# ── Paths ────────────────────────────────────────────────────────────────────
XLSX_IN         = Path("output/india_performance_agencies_v7.xlsx")
XLSX_OUT        = Path("output/india_performance_agencies_v7.xlsx")   # overwrite in-place
LOG_FILE        = Path("output/backfill.log")
CHECKPOINT_FILE = Path("output/backfill_checkpoint.json")

Path("output").mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ── Regex / constants ─────────────────────────────────────────────────────────
EMAIL_RE = re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+")
PHONE_RE = re.compile(r'((?:\+?91[\s\-().=]*)?(?:0[\s\-().=]*)?[6-9](?:[\s\-().=]*\d){9})')
MODEL_KEYWORDS = {
    "PPS": ["pay per sale", "pps", "cost per sale", "cps", "commission per sale"],
    "PPL": ["pay per lead", "ppl", "cost per lead", "cpl", "lead generation"],
    "PPC": ["pay per click", "ppc", "cost per click", "cpc"],
    "Recurring": ["recurring commission", "recurring revenue", "monthly commission",
                  "lifetime commission", "subscription commission"],
}
_SAVE_LOCK = threading.Lock()

# ── Checkpoint ────────────────────────────────────────────────────────────────
def save_checkpoint(done_urls: set):
    """Atomically save the set of completed URLs to disk."""
    try:
        tmp = str(CHECKPOINT_FILE) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"done_urls": list(done_urls)}, f)
        import shutil
        shutil.move(tmp, CHECKPOINT_FILE)
    except Exception as e:
        log.debug(f"Checkpoint save error: {e}")

def load_checkpoint() -> set:
    """Load previously completed URLs. Returns empty set if no checkpoint."""
    if not CHECKPOINT_FILE.exists():
        return set()
    try:
        with open(CHECKPOINT_FILE, encoding="utf-8") as f:
            data = json.load(f)
        done = set(data.get("done_urls", []))
        log.info(f"♻️  Resuming — {len(done)} URLs already completed")
        return done
    except Exception as e:
        log.debug(f"Checkpoint load error: {e}")
        return set()

def clear_checkpoint():
    if CHECKPOINT_FILE.exists():
        CHECKPOINT_FILE.unlink()
        log.info("🗑️  Checkpoint cleared")

# ── Email cleaner (strict) ────────────────────────────────────────────────────
def clean_email(email: str) -> str:
    if not email:
        return ""
    email = email.strip().lower().strip(".,;:)(\"'")
    if not email or "@" not in email:
        return ""
    local, _, domain = email.rpartition("@")
    if not local or not domain or "." not in domain:
        return ""
    tld = domain.rsplit(".", 1)[-1]
    if not re.match(r'^[a-z]{2,6}$', tld):
        return ""
    domain_parts = domain.split(".")
    if any(re.match(r'^\d', p) for p in domain_parts):
        return ""
    if any(p.isdigit() for p in domain_parts):
        return ""
    if len(local) < 2 or " " in local:
        return ""
    junk = [
        'sentry', 'example', 'noreply', 'no-reply', 'wix', '.png', '.jpg',
        '.jpeg', '.webp', '.gif', 'bootstrap', 'alpinejs', 'jquery',
        'webpack', 'socket.io', 'cloudflare', 'googletagmanager',
        'cdn.jsdelivr', 'cdnjs', 'unpkg.com', 'hotjar', 'intercom',
    ]
    if any(j in email for j in junk):
        return ""
    return email

# ── Phone normaliser ──────────────────────────────────────────────────────────
def normalize_phone(phone: str):
    if not phone or not isinstance(phone, str):
        return None
    clean = re.sub(r'\D', '', phone.strip())
    if clean.startswith('0091'):   clean = clean[4:]
    elif clean.startswith('91') and len(clean) == 12: clean = clean[2:]
    elif clean.startswith('0') and len(clean) == 11:  clean = clean[1:]
    if len(clean) == 10 and clean[0] in '6789':
        return '+91' + clean
    return None

def normalize_phones(lst):
    seen = set()
    out = []
    for p in lst:
        n = normalize_phone(p)
        if n and n not in seen:
            seen.add(n)
            out.append(n)
    return out

# ── Obfuscation un-mangler ────────────────────────────────────────────────────
def normalize_obfuscated_contacts(text: str) -> str:
    text = re.sub(r'(?i)([a-z0-9_.+-])\s*(?:\[at\]|\(at\)|\sat\s)\s*([a-z0-9-])', r'\1@\2', text)
    text = re.sub(r'(?i)([a-z0-9-])\s*(?:\[dot\]|\(dot\)|\sdot\s)\s*([a-z]{2,})', r'\1.\2', text)
    return text

# ── Core HTML parser ──────────────────────────────────────────────────────────
def extract_details_from_html(html: str, visible_text: str, page_url: str) -> dict:
    soup = BeautifulSoup(html or "", "lxml")
    
    # Strip script and style tags to avoid picking up CSS values or JS data as phone numbers
    for script_or_style in soup(["script", "style"]):
        script_or_style.decompose()

    # Use visible text only for general regex matching
    text = visible_text or soup.get_text(" ", strip=True)
    contact_text = normalize_obfuscated_contacts(text)

    emails = set(clean_email(e) for e in EMAIL_RE.findall(contact_text))
    phones = set(PHONE_RE.findall(contact_text))
    contact_links = []
    found_models = []

    # Targeted extraction from links (very reliable)
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        hl = href.lower()
        lt = a.get_text(" ", strip=True).lower()
        if hl.startswith("mailto:"):
            emails.update(clean_email(e) for e in EMAIL_RE.findall(href))
        elif hl.startswith("tel:") or "wa.me/" in hl or "whatsapp" in hl or "api.whatsapp.com" in hl:
            # Extract numbers from the href itself
            phones.update(PHONE_RE.findall(href))
        
        # Check for contact pages
        if any(w in hl or w in lt for w in ["contact", "touch", "enquir", "connect", "about", "reach"]):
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
        "emails": {e for e in emails if e},
        "phones": set(normalize_phones(list(phones))),
        "models": list(dict.fromkeys(found_models)),
        "description": description,
        "contact_links": list(dict.fromkeys(contact_links)),
        "text_length": len(text),
    }

def merge(target: dict, src: dict):
    target["emails"].update(src.get("emails", set()))
    target["phones"].update(src.get("phones", set()))
    for m in src.get("models", []):
        if m not in target["models"]:
            target["models"].append(m)
    if not target["description"] and src.get("description"):
        target["description"] = src["description"]
    target["text_length"] += src.get("text_length", 0)

def url_variants(url: str):
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.netloc or parsed.path).lower()
    path = parsed.path if parsed.netloc else ""
    hosts = [host, ("www." + host) if not host.startswith("www.") else host[4:]]
    out = []
    for scheme in ("https", "http"):
        for h in hosts:
            v = f"{scheme}://{h}{path}".rstrip("/")
            if v not in out:
                out.append(v)
    return out

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Cache-Control": "max-age=0",
}

# ── Phase 1: requests ─────────────────────────────────────────────────────────
def phase1(base_url: str):
    total = {"emails": set(), "phones": set(), "models": [], "description": "", "text_length": 0}
    contact_hints = []
    homepage_ok = False
    resolved = base_url

    # Reuse session for efficiency and to handle cookies (helps bypass some WAFs)
    session = requests.Session()
    session.headers.update(HEADERS)

    for variant in url_variants(base_url):
        try:
            r = session.get(variant, timeout=10, allow_redirects=True, verify=False)
            if r.ok and r.text:
                resolved = r.url
                d = extract_details_from_html(r.text, "", resolved)
                merge(total, d)
                contact_hints = [urljoin(resolved, lk) for lk in d.get("contact_links", [])
                                 if lk.startswith("http") or lk.startswith("/")]
                # Threshold increased to 1200 to ensure thin pages/blocks trigger Phase 2
                if d["text_length"] > 1200:
                    homepage_ok = True
                break
        except Exception as e:
            log.debug(f"P1 homepage {variant}: {e}")

    if not homepage_ok:
        return total, contact_hints, False

    # Fetch contact / about page if still missing contacts
    if not (total["emails"] or total["phones"]):
        guesses = [resolved.rstrip("/") + s for s in
                   ["/contact", "/contact-us", "/about", "/about-us", "/reach-us", "/enquiry"]]
        for cand in list(dict.fromkeys(contact_hints + guesses))[:6]:
            try:
                r = session.get(cand, timeout=8, allow_redirects=True, verify=False)
                if r.ok and r.text:
                    merge(total, extract_details_from_html(r.text, "", r.url))
                    if total["emails"] and total["phones"]:
                        break
            except Exception as e:
                log.debug(f"P1 contact {cand}: {e}")

    return total, contact_hints, True

# ── Phase 2: Playwright ───────────────────────────────────────────────────────
def phase2(base_url: str, contact_hints=None):
    contact_hints = contact_hints or []
    total = {"emails": set(), "phones": set(), "models": [], "description": "", "text_length": 0}
    if not PLAYWRIGHT_OK:
        return total
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            ctx = browser.new_context(
                user_agent=HEADERS["User-Agent"],
                ignore_https_errors=True,
                viewport={'width': 1920, 'height': 1080}
            )
            pg = ctx.new_page()
            pg.route("**/*", lambda route: route.abort()
                     if route.request.resource_type in ["image", "media", "font"]
                     else route.continue_())

            queue = url_variants(base_url)[:2]
            visited = set()
            homepage_done = False

            def _visit(url):
                nonlocal homepage_done
                if url in visited:
                    return
                visited.add(url)
                pw_resp = None
                try:
                    pw_resp = pg.goto(url, timeout=30000, wait_until="domcontentloaded")
                    # Give extra time for JS to load contact details
                    pg.wait_for_timeout(3000)
                    try:
                        pg.wait_for_load_state("networkidle", timeout=5000)
                    except Exception:
                        pass
                except Exception as e:
                    log.debug(f"PW goto {url}: {e}")
                try:
                    html = pg.content()
                    try:
                        vis = pg.inner_text("body") + " " + pg.title()
                    except Exception:
                        vis = ""
                    d = extract_details_from_html(html, vis, pw_resp.url if pw_resp else url)
                    merge(total, d)
                    if not homepage_done:
                        homepage_done = True
                        try:
                            dom_links = pg.evaluate("""() => Array.from(document.querySelectorAll('a[href]'))
                                .map(a => a.href)
                                .filter(h => { const v = h.toLowerCase();
                                    return v.includes('contact') || v.includes('about') ||
                                           v.includes('enquir') || v.includes('reach'); })""")
                            for lk in set(dom_links):
                                if lk.startswith("http") and lk not in queue and len(queue) < 5:
                                    queue.append(lk)
                        except Exception:
                            pass
                        for h in contact_hints:
                            if h not in queue and len(queue) < 5:
                                queue.append(h)
                except Exception as e:
                    log.debug(f"PW extract {url}: {e}")

            _visit(queue[0])
            if not (total["emails"] and total["phones"]):
                for extra in list(queue[1:]):
                    _visit(extra)
                    if total["emails"] and total["phones"]:
                        break
            browser.close()
    except Exception as e:
        log.debug(f"PW session {base_url}: {e}")
    return total

# ── Internet Check ───────────────────────────────────────────────────────────
def wait_for_internet(target_host="8.8.8.8", port=53, timeout=5):
    """Wait until internet connection is available."""
    import socket
    first_fail = True
    while True:
        try:
            socket.setdefaulttimeout(timeout)
            # Try to connect to Google DNS (very fast/reliable)
            socket.socket(socket.AF_INET, socket.SOCK_STREAM).connect((target_host, port))
            if not first_fail:
                log.info("📶 Internet connection restored. Resuming...")
            return
        except (socket.error, Exception):
            if first_fail:
                log.warning("📶 Internet connection lost. Pausing script...")
                first_fail = False
            time.sleep(10)

# ── Two-phase entry point ─────────────────────────────────────────────────────
def scrape(url: str, phase1_only: bool = False) -> dict:
    if not url or "http" not in url:
        return {}
    
    # Check internet before every scrape
    wait_for_internet()
    
    base = url.rstrip("/")
    log.info(f"  🔍 Scraping: {base}")

    total, hints, ok = phase1(base)
    if not ok and not phase1_only:
        log.debug(f"  Phase1 empty → Playwright for {base}")
        total = phase2(base, hints)

    clean_emails = list(dict.fromkeys(e for e in total["emails"] if e))[:3]
    clean_phones = list(dict.fromkeys(p for p in total["phones"] if p))[:2]
    models = total["models"]
    desc = total.get("description", "")

    if clean_emails or clean_phones or models:
        parts = []
        if clean_emails: parts.append(f"Emails: {', '.join(clean_emails)}")
        if clean_phones: parts.append(f"Phones: {', '.join(clean_phones)}")
        if models:       parts.append(f"Models: {', '.join(models)}")
        log.info(f"  ✅ {' | '.join(parts)}")
    else:
        log.info(f"  ⚠️  Nothing found ({total['text_length']} chars)")

    return {
        "email":           ", ".join(clean_emails) if clean_emails else "",
        "phone_web":       ", ".join(clean_phones) if clean_phones else "",
        "revenue_models":  ", ".join(models) if models else "",
        "description_full": desc,
    }

# ── Excel load / save ─────────────────────────────────────────────────────────
def load_rows():
    wb = openpyxl.load_workbook(XLSX_IN)
    ws = wb.active
    headers = [c.value for c in ws[1]]
    rows = []
    for row in ws.iter_rows(min_row=2, values_only=True):
        rows.append(dict(zip(headers, row)))
    wb.close()
    return headers, rows

def save_rows(headers, rows):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Performance Agencies"
    for ci, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=ci, value=h)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", start_color="1F4E79")
        ws.column_dimensions[get_column_letter(ci)].width = 25
    for ri, row in enumerate(rows, 2):
        for ci, h in enumerate(headers, 1):
            ws.cell(row=ri, column=ci, value=row.get(h))
    tmp = XLSX_OUT.with_suffix(".xlsx.tmp")
    wb.save(tmp)
    import shutil
    shutil.move(tmp, XLSX_OUT)
    log.info(f"💾 Saved {len(rows)} rows → {XLSX_OUT}")

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="Backfill missing email/phone/model data in the Excel output.")
    ap.add_argument("--workers",     type=int, default=3,    help="Parallel scrape threads (default 3)")
    ap.add_argument("--limit",       type=int, default=None, help="Max rows to process")
    ap.add_argument("--phase1-only", action="store_true",    help="Skip Playwright entirely")
    ap.add_argument("--all",         action="store_true",    help="Re-scrape ALL rows, not just empty ones")
    ap.add_argument("--reset",       action="store_true",    help="Ignore checkpoint and start from scratch")
    args = ap.parse_args()

    if args.reset:
        clear_checkpoint()

    if not XLSX_IN.exists():
        log.error(f"Input file not found: {XLSX_IN}")
        sys.exit(1)

    log.info(f"📂 Loading {XLSX_IN} …")
    headers, rows = load_rows()
    log.info(f"   {len(rows)} rows loaded.")

    done_urls = load_checkpoint()

    COL_EMAIL = "Email (Web)"
    COL_PHONE = "Mobile (Web)"
    COL_MODEL = "Revenue Models"
    COL_URL   = "Website"
    COL_SRCH  = "Searched"

    if COL_SRCH not in headers:
        headers.append(COL_SRCH)

    def needs_work(row):
        if not row.get(COL_URL):
            return False
        if args.all:
            return True
        # If already searched and still empty, we don't need to work on it unless --all
        if row.get(COL_SRCH) == "Yes":
            return False
        return not row.get(COL_EMAIL) or not row.get(COL_PHONE) or not row.get(COL_MODEL)

    all_targets = [(i, r) for i, r in enumerate(rows) if needs_work(r)]
    skipped     = [(i, r) for i, r in all_targets if r.get(COL_URL, "").rstrip("/") in done_urls]
    targets     = [(i, r) for i, r in all_targets if r.get(COL_URL, "").rstrip("/") not in done_urls]

    if skipped:
        log.info(f"⏭️  Skipping {len(skipped)} rows already completed in previous run")

    if args.limit:
        targets = targets[:args.limit]

    log.info(f"🎯 {len(targets)} rows to enrich"
             + (f" (limited to {args.limit})" if args.limit else ""))

    if not targets:
        log.info("Nothing to do!")
        if not all_targets or len(skipped) == len(all_targets):
            clear_checkpoint()
        return

    done        = 0
    lock        = threading.Lock()
    SAVE_EVERY  = 50
    CKPT_EVERY  = 25

    def process(idx_row):
        nonlocal done
        idx, row = idx_row
        url = row.get(COL_URL, "")
        result = scrape(url, phase1_only=args.phase1_only)

        with lock:
            for new_key, col in [("email",          COL_EMAIL),
                                  ("phone_web",      COL_PHONE),
                                  ("revenue_models", COL_MODEL),
                                  ("description_full", "Description")]:
                new_val = result.get(new_key, "")
                if new_val and not rows[idx].get(col):
                    rows[idx][col] = new_val

            # Mark as searched
            rows[idx][COL_SRCH] = "Yes"

            done_urls.add(url.rstrip("/"))
            done += 1

            if done % CKPT_EVERY == 0:
                save_checkpoint(done_urls)

            if done % SAVE_EVERY == 0:
                save_rows(headers, rows)
                log.info(f"⏳ Progress: {done}/{len(targets)} rows enriched")

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(process, t) for t in targets]
        try:
            for f in as_completed(futures):
                exc = f.exception()
                if exc:
                    log.debug(f"Worker error: {exc}")
        except KeyboardInterrupt:
            log.info("⚠️  Interrupted — saving progress …")

    save_rows(headers, rows)
    save_checkpoint(done_urls)

    remaining = [(i, r) for i, r in enumerate(rows)
                 if needs_work(r) and r.get(COL_URL, "").rstrip("/") not in done_urls]
    if not remaining:
        clear_checkpoint()
        log.info(f"✅ All done! {done} rows enriched → {XLSX_OUT}")
    else:
        log.info(f"✅ Session complete — {done} rows enriched | "
                 f"{len(remaining)} rows still pending (run again to continue) → {XLSX_OUT}")

if __name__ == "__main__":
    main()
