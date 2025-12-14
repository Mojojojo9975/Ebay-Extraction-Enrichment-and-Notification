

import json, time, os, re
from datetime import datetime, timedelta
from urllib.parse import urlencode
import base64
import requests
import pandas as pd
from bs4 import BeautifulSoup
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
import asyncio, aiohttp


async def fetch_item(session, url):
    async with session.get(url, timeout=20) as resp:
        html = await resp.text()
        return extract_from_html(html)

async def enrich_items_async(urls):
    async with aiohttp.ClientSession() as session:
        tasks = [fetch_item(session, url) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=True)


# ---------- Config helpers ----------
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CONFIG_PATH = os.path.join(SCRIPT_DIR, "config.json")
cutoff = datetime.utcnow() - timedelta(minutes=25)



def enrich_single_item(r, client, cfg):
    """Enrich a single eBay item using API → OpenLibrary → scraper fallback."""
    item_id = r["itemId"]
    title = (r.get("title") or "").strip()[:80]
    url = r.get("itemWebUrl")
    print(f"\n[enrich:{item_id}] Processing '{title}'")

    extracted = {
        "author": None,
        "publisher": None,
        "isbn10": None,
        "isbn13": None,
        "publication_year": None
    }

    # --- STEP 1: Try eBay API first ---
    try:
        details = client.get_item_details(item_id)
        if details:
            aspects = (
                details.get("localizedAspects")
                or details.get("itemSpecifics")
                or details.get("additionalProductIds")
                or []
            )

            if isinstance(aspects, list):
                for a in aspects:
                    try:
                        name = a.get("name", "").lower()
                        val = a.get("value")
                        if not val:
                            continue
                        if isinstance(val, list):
                            val = val[0]
                        if "author" in name:
                            extracted["author"] = val
                        elif "publisher" in name:
                            extracted["publisher"] = val
                        elif "isbn" in name:
                            v = re.sub(r"[^0-9Xx]", "", str(val))
                            if len(v) == 13:
                                extracted["isbn13"] = v
                            elif len(v) == 10:
                                extracted["isbn10"] = v
                        elif "publication year" in name:
                            extracted["publication_year"] = str(val)
                    except Exception:
                        continue
    except Exception as e:
        print(f"[enrich:{item_id}] API error: {e}")

    # --- STEP 2: Try OpenLibrary fallback (only if missing key info) ---
    missing_info = not (
        extracted["isbn13"] or extracted["isbn10"]
        or extracted["publisher"] or extracted["publication_year"]
    )

    if missing_info and title:
        try:
            resp = requests.get(
                f"https://openlibrary.org/search.json?title={title}",
                timeout=8
            )
            if resp.status_code == 200:
                data = resp.json()
                if data.get("docs"):
                    doc = data["docs"][0]
                    extracted["isbn13"] = extracted.get("isbn13") or (doc.get("isbn", [None])[0])
                    extracted["author"] = extracted.get("author") or (doc.get("author_name", [None])[0])
                    extracted["publisher"] = extracted.get("publisher") or (doc.get("publisher", [None])[0])
                    extracted["publication_year"] = extracted.get("publication_year") or str(doc.get("first_publish_year", ""))
                    print(f"[enrich:{item_id}] OpenLibrary data found for '{title}'")
        except Exception as e:
            print(f"[enrich:{item_id}] OpenLibrary fallback error: {e}")

    # --- STEP 3: Scrape only if still missing ---
    need_scrape = not (
        extracted["isbn13"] or extracted["isbn10"]
        or extracted["publisher"] or extracted["publication_year"]
    )

    scraped = {}
    if need_scrape and url:
        print(f"[enrich:{item_id}] Missing info → scraping {url}")
        try:
            page = requests.get(url, timeout=5)
            if page.status_code == 200:
                scraped = extract_from_html(page.text)
                if not any(scraped.values()):
                    print(f"[enrich:{item_id}] Scraper found no data.")
            else:
                print(f"[enrich:{item_id}] HTTP error {page.status_code} on scrape")
        except Exception as e:
            print(f"[enrich:{item_id}] Scraper error: {e}")

    # --- STEP 4: Merge all sources ---
    final = {
        "author": extracted.get("author") or scraped.get("author"),
        "publisher": extracted.get("publisher") or scraped.get("publisher"),
        "isbn10": extracted.get("isbn10") or scraped.get("isbn10"),
        "isbn13": extracted.get("isbn13") or scraped.get("isbn13"),
        "publication_year": extracted.get("publication_year") or scraped.get("publication_year"),
    }

    enriched_row = dict(r)
    enriched_row.update(final)

    print(
        f"[enrich:{item_id}] ✅ Done | Author: {final['author']} | "
        f"Publisher: {final['publisher']} | ISBN13: {final['isbn13']} | "
        f"ISBN10: {final['isbn10']} | Year: {final['publication_year']}"
    )

    return enriched_row



async def enrich_items_async(df, client, cfg):
    all_rows = df.to_dict(orient="records")
    tasks = [asyncio.to_thread(enrich_single_item, r, client, cfg) for r in all_rows]
    results = await asyncio.gather(*tasks)
    return results

def get_price_bounds_from_txt(txt_path):
    """
    Reads all lines in the search file and extracts numeric price_max values.
    Returns (min_price, max_price) in normal currency units (not cents).
    """


    if not os.path.exists(txt_path):
        print(f"[get_price_bounds_from_txt] File not found: {txt_path}")
        return None, None

    prices = []
    with open(txt_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "price_max" not in line:
                continue

            # Example line: title:foo, price_max:3000
            m = re.search(r"price_max\s*:\s*(\d+)", line)
            if m:
                try:
                    val_cents = int(m.group(1))
                    val = val_cents / 100.0  # convert to currency
                    prices.append(val)
                except Exception:
                    continue

    if not prices:
        print("[get_price_bounds_from_txt] No price_max values found.")
        return None, None

    min_p = min(prices)
    max_p = max(prices)
    print(f"[get_price_bounds_from_txt] Found {len(prices)} price limits -> min={min_p}, max={max_p}")
    return min_p, max_p

def is_relevant_item(item, terms):
    title = (item.get("title") or "").lower()
    aspects = item.get("localizedAspects") or item.get("itemSpecifics") or []
    publisher, author = "", ""

    if isinstance(aspects, list):
        for a in aspects:
            n = str(a.get("name", "")).lower()
            v = " ".join(a.get("value", [])) if isinstance(a.get("value"), list) else str(a.get("value", ""))
            if "publisher" in n:
                publisher = v
            elif "author" in n:
                author = v
    elif isinstance(aspects, dict):  # fallback
        publisher = " ".join(aspects.get("Publisher", []))
        author = " ".join(aspects.get("Author", []))

    full_text = f"{title} {author} {publisher}"
    for term in terms:
        if term and term in full_text:
            print(f"✅ Matched '{term}' in '{title[:60]}'")
            return True
    print(f"[is_relevant_item] ❌ No term match for '{title[:60]}'")
    return False


def filter_items_before_enrich(summaries, txt_path, max_price=50000):
    """Filter out items that are too expensive or unrelated to txt terms."""
    print("\n[filter_items_before_enrich] Loading search terms...")
    terms, has_isbn_only = load_search_terms(txt_path)
    print(f"[filter_items_before_enrich] Loaded {len(terms)} keyword terms")

    filtered = []
    for it in summaries:
        price_val = float(it.get("price", {}).get("value", 0))
        title = (it.get("title") or "").lower()
        aspects = it.get("localizedAspects") or {}
        publisher = " ".join(aspects.get("Publisher", [])) if "Publisher" in aspects else ""
        author = " ".join(aspects.get("Author", [])) if "Author" in aspects else ""
        full_text = f"{title} {author} {publisher}"

        # ✅ Condition 1 — Matches any text term
        if any(term in full_text for term in terms):
            filtered.append(it)
            print(f"[filter_items_before_enrich] ✅ Text match -> '{title[:60]}'")
            continue

        # ✅ Condition 2 — Keep if ISBN-only filters exist (we’ll check ISBNs after enrichment)
        if has_isbn_only:
            filtered.append(it)
            print(f"[filter_items_before_enrich] ✅ Kept (ISBN-only rule) -> '{title[:60]}'")

    print(f"[filter_items_before_enrich] ✅ Kept {len(filtered)} / {len(summaries)} items for enrichment")
    return filtered

def load_search_terms(path):
    """
    Extract title/author/publisher keywords for pre-filtering,
    and mark whether a line is ISBN-only (so we don't skip those).
    """
    terms = []
    isbn_only = False

    with open(path, encoding="utf-8") as f:
        for line in f:
            parts = [p.strip() for p in line.split(",") if p.strip()]
            has_isbn = any(p.startswith("isbn:") for p in parts)
            has_text_fields = any(p.startswith(("title:", "author:", "publisher:")) for p in parts)

            # For pre-filter keywords
            for p in parts:
                if ":" not in p:
                    continue
                k, v = p.split(":", 1)
                k = k.strip().lower()
                v = v.strip().lower()
                if k in ["title", "author", "publisher"] and v:
                    terms.append(v)

            # Keep track if file has any isbn-only filters
            if has_isbn and not has_text_fields:
                isbn_only = True

    print(f"[load_search_terms] Extracted {len(terms)} keyword terms. ISBN-only lines found: {isbn_only}")
    return terms, isbn_only

def get_rendered_html(url, wait_time=6):
    """Render the page with headless Chrome so JavaScript content loads."""
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1920,1080")

    print(f"[get_rendered_html] Launching headless Chrome for {url}")
    try:
        driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=options)
        driver.get(url)
        time.sleep(wait_time)  # let JS execute
        html = driver.page_source
        print(f"[get_rendered_html] Page loaded, length={len(html)}")
        return html
    except Exception as e:
        print(f"[get_rendered_html] Error: {e}")
        return ""
    finally:
        try:
            driver.quit()
        except:
            pass

def load_config():
    print("[load_config] Loading config.json")
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    # defaults
    cfg.setdefault("api_delay", 1)
    cfg.setdefault("categories", [])
    cfg.setdefault("page_limit", 50)
    cfg.setdefault("max_pages_per_category", 2)
    cfg.setdefault("search_q", "book")
    return cfg

def save_config(cfg):
    print("[save_config] Saving config.json (tokens may be updated).")
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)





def parse_iso_utc(s):
    if not s:
        return None
    try:
        # e.g. "2025-10-26T14:37:01.000Z" -> make it ISO offset-aware
        return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        try:
            # fallback parsing
            return datetime.strptime(s.split(".")[0], "%Y-%m-%dT%H:%M:%S")
        except Exception:
            return None

# ---------- OAuth management (refresh + interactive as fallback) ----------
class EbayAuth:
    TOKEN_URL = "https://api.ebay.com/identity/v1/oauth2/token"

    def __init__(self, cfg):
        self.cfg = cfg
        # list of credential dicts (client_id, client_secret, access_token, token_expiry)
        self.credentials = cfg.get("ebay_credentials", [])
        self.index = int(cfg.get("current_cred_index", 0) or 0)
        # ensure token fields exist for each credential
        for cred in self.credentials:
            cred.setdefault("access_token", "")
            cred.setdefault("token_expiry", "")
        # load current cred fields into memory
        self._load_current_credentials()

    def _load_current_credentials(self):
        creds = self.credentials[self.index]
        self.client_id = creds["client_id"]
        self.client_secret = creds["client_secret"]
        self.access_token = creds.get("access_token", "").strip()
        self.token_expiry = None
        expiry_str = creds.get("token_expiry", "")
        if expiry_str:
            try:
                self.token_expiry = datetime.fromisoformat(expiry_str)
            except Exception:
                self.token_expiry = None

    def _save_current_token(self, token, expires_in):
        # store token & expiry into the current credential entry
        expiry_dt = datetime.utcnow() + timedelta(seconds=int(expires_in))
        self.credentials[self.index]["access_token"] = token
        self.credentials[self.index]["token_expiry"] = expiry_dt.isoformat()
        # update in-memory values too
        self.access_token = token
        self.token_expiry = expiry_dt
        # persist config
        self.cfg["ebay_credentials"] = self.credentials
        self.cfg["current_cred_index"] = self.index
        save_config(self.cfg)

    def _basic_auth_header(self):
        raw = f"{self.client_id}:{self.client_secret}"
        return "Basic " + base64.b64encode(raw.encode()).decode()

    def get_bearer(self, force_refresh=False):
        """
        Return a valid bearer token for the *current* credential set.
        Reuse token until expiry unless force_refresh=True.
        """
        if not force_refresh and self.access_token and self.token_expiry and datetime.utcnow() < self.token_expiry:
            return self.access_token
        # otherwise fetch a new token for current credential
        ok = self.fetch_application_token()
        if ok:
            return self.access_token
        return None

    def fetch_application_token(self):
        try:
            headers = {
                "Content-Type": "application/x-www-form-urlencoded",
                "Authorization": self._basic_auth_header(),
            }
            data = {
                "grant_type": "client_credentials",
                "scope": "https://api.ebay.com/oauth/api_scope"
            }
            resp = requests.post(self.TOKEN_URL, headers=headers, data=data, timeout=15)
            if resp.status_code == 200:
                token_data = resp.json()
                token = token_data["access_token"]
                expires_in = int(token_data.get("expires_in", 7200))
                self._save_current_token(token, expires_in)
                print(f"[EbayAuth] Token refreshed for credential #{self.index + 1} (expires in {expires_in}s).")
                return True
            else:
                print(f"[EbayAuth] Token fetch failed: {resp.status_code} {resp.text}")
                return False
        except Exception as e:
            print(f"[EbayAuth.fetch_application_token] Exception: {e}")
            return False

    def rotate_credentials(self):
        """Rotate to the next credential set and ensure a token exists for it."""
        if not self.credentials:
            return
        self.index = (self.index + 1) % len(self.credentials)
        self._load_current_credentials()
        # persist index
        self.cfg["current_cred_index"] = self.index
        save_config(self.cfg)
        print(f"[EbayAuth] Rotated to credential set #{self.index + 1}")
        # ensure a token exists for this cred; fetch if missing/expired
        if not (self.access_token and self.token_expiry and datetime.utcnow() < self.token_expiry):
            self.fetch_application_token()



# ---------- Browse API client ----------
class EbayClient:
    BASE = "https://api.ebay.com/buy/browse/v1"
    SEARCH = BASE + "/item_summary/search"
    ITEM = BASE + "/item/{}"  # format itemId

    def __init__(self, cfg, auth: EbayAuth):
        self.cfg = cfg
        self.auth = auth
        self.page_limit = int(cfg.get("page_limit", 50))
        self.api_delay = float(cfg.get("api_delay", 1))
        self.max_pages = int(cfg.get("max_pages_per_category", 2))
        self.query = cfg.get("search_q", "")

    def headers(self):
        token = self.auth.get_bearer()
        return {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json"

        }

    def search_category(self, category_id, max_items=150, offset=0, price_max=None, price_min=None):
        """Search category using eBay Browse API, optionally filtering by price."""
        print(f"[search_category] Searching category {category_id} (offset {offset})")
        items = []
        start_offset = offset
        

    # Only USED / OLD books
        condition_filter = "conditionIds:{3000|4000|5000|6000}"
        buying_options_filter = "buyingOptions:{FIXED_PRICE|AUCTION}"
        filters = f"{condition_filter},{buying_options_filter} "

        while len(items) < max_items:
            params = {
                "category_ids": category_id,
                "limit": min(self.page_limit, max_items - len(items)),
                "offset": offset,
                "q": ("arts","Paintings","Lithographs","Etchings","prints","Catalogues","Woodcuts","Linocuts","Engravings","Illustrations","drawings","photographs","plates","artist","artists","architecture","architect","architects","photographer","photographers","art","Painting","Lithograph","Etching","print","Catalogue","Woodcut","Linocut","Engraving","Illustration","drawing","photograph","plate","warhol","picasso","chagall","miro","kandinsky","calder","dali","dubuffet","ernst","miroir","siecle","verve","haring","giocometti","leger","matisse") ,  
                "sort": "newlyListed",
                "filter": filters
            }

            # 🔥 apply price filter directly on API
           # if price_max or price_min:
           #     if price_min and price_max:
           #         params["filter"] = f"price:[{price_min}..{price_max}]"
           #     elif price_max:
           #         params["filter"] = f"price:[..{price_max}]"
           #     elif price_min:
           #         params["filter"] = f"price:[{price_min}..]"


            url = self.SEARCH + "?" + urlencode(params)
            print(f"[search_category] Request: {url}")

            resp = requests.get(self.SEARCH, headers=self.headers(), params=params)
            if resp.status_code == 429:
                print("[search_category] 429 Too Many Requests → rotating credentials...")
                self.auth.rotate_credentials()
                return self.search_category(category_id, max_items, offset, price_max, price_min)
            if resp.status_code != 200:
                print(f"[search_category] Error {resp.status_code}: {resp.text}")
                break

            

            body = resp.json()
            page_items = body.get("itemSummaries", [])
            print(f"[search_category] Received {len(page_items)} items (offset {offset})")
            if not page_items:
                break

            items.extend(page_items)
            offset += len(page_items)
            time.sleep(self.api_delay)

            if len(page_items) < params["limit"]:
                break

        print(f"[search_category] Finished category {category_id}, total items collected: {len(items)} (started at offset {start_offset})")
        return items


    def get_item_details(self, item_id, retries=0, max_retries=3):
        url = self.ITEM.format(item_id)
        try:
            resp = requests.get(url, headers=self.headers(), timeout=15)
        except Exception as e:
            print(f"[get_item_details] Request exception: {e}")
            return None

        # Rate limit -> rotate credentials and retry (bounded)
        if resp.status_code == 429:
            if retries < len(self.auth.credentials):
                print("[get_item_details] 429 Too Many Requests → rotating credentials and retrying...")
                self.auth.rotate_credentials()
                time.sleep(1)
                return self.get_item_details(item_id, retries + 1, max_retries)
            print("[get_item_details] Rate-limited across all credentials; aborting.")
            return None

        # Unauthorized -> try refresh token for current cred, then retry once
        if resp.status_code in (401, 403):
            if retries < 1:
                print("[get_item_details] 401/403 -> refreshing token and retrying...")
                self.auth.fetch_application_token()
                return self.get_item_details(item_id, retries + 1, max_retries)
            else:
                print("[get_item_details] 401/403 after refresh -> rotating credentials...")
                self.auth.rotate_credentials()
                return self.get_item_details(item_id, retries + 1, max_retries)

        if resp.status_code != 200:
            print(f"[get_item_details] Error {resp.status_code}: {resp.text}")
            return None
        return resp.json()
        

    def get_item_details_batch(self, item_ids):
        """Fetch up to 20 items in a single call."""
        joined = ",".join(item_ids)
        url = f"{self.BASE}/item?item_ids={joined}"
        print(f"[get_item_details_batch] Requesting batch of {len(item_ids)} items")
        resp = requests.get(url, headers=self.headers())
        if resp.status_code != 200:
            print(f"[get_item_details_batch] Error {resp.status_code}: {resp.text}")
            return []
        data = resp.json()
        # The API returns a list under 'items'
        return data.get("items", [])

# ---------- Scraping helpers ----------
def extract_from_html(html_text):
   
    soup = BeautifulSoup(html_text, "html.parser")
    result = {
        "author": None,
        "publisher": None,
        "isbn10": None,
        "isbn13": None,
        "synopsis": None,
        "publication_year": None,
    }

    # Search for all possible info sections
    info_sections = soup.find_all(
        ["div"],
        class_=["tabs__content", "x-prp-product-details", "ux-layout-section-evo"],)
    if not info_sections:
        print("[extract_from_html] No info sections found — continuing anyway.")
        text_combined = soup.get_text(" ", strip=True)
    else:
        text_combined = " ".join([s.get_text(" ", strip=True) for s in info_sections])

    text_combined = " ".join([s.get_text(" ", strip=True) for s in info_sections])
    print(f"[extract_from_html] Found info sections. Total text length: {len(text_combined)}")

    # --- Author ---
    m = re.search(r"Author[:\s]*([A-Za-zÀ-ÖØ-öø-ÿ'\-,.\s]{3,100})", text_combined, re.IGNORECASE)
    if m:
        result["author"] = m.group(1).strip()

    # --- Publisher ---
    m = re.search(r"Publisher[:\s]*([A-Za-zÀ-ÖØ-öø-ÿ'\-,.\s]{3,100})", text_combined, re.IGNORECASE)
    if m:
        result["publisher"] = m.group(1).strip()

    # --- ISBN ---
    found_isbn = re.findall(r"(97[89][0-9]{10}|\b[0-9]{10}\b)", text_combined.replace("-", ""))
    for f in found_isbn:
        fclean = re.sub(r"[^0-9Xx]", "", f)
        if len(fclean) == 13 and not result["isbn13"]:
            result["isbn13"] = fclean
        elif len(fclean) == 10 and not result["isbn10"]:
            result["isbn10"] = fclean

    # --- Publication Year ---
        # --- Publication Year (improved logic for "ux-layout-section-evo__col") ---
    for dl in soup.find_all("dl"):
        print(dl.get("class"))
    y_match = re.search(r"Publication\s*Year[:\s]*([0-9]{4})", text_combined, re.IGNORECASE)
    if y_match:
        result["publication_year"] = y_match.group(1)
    else:
        # Search through <dl> structures
        for dl in soup.find_all("dl"):
            classes = dl.get("class", [])
            if any("publicationYear" in c for c in classes):
                year_val = dl.find("dd")
                if year_val:
                    span = year_val.find("span", class_="ux-textspans")
                    if span:
                        year_text = span.get_text(strip=True)
                        if re.match(r"^(19|20)\d{2}$", year_text):
                            result["publication_year"] = year_text
                            print(f"[extract_from_html] Publication Year extracted: {year_text}")
                            break

    # --- Synopsis ---
    syn_match = re.search(r"Synopsis[:\s]*(.*)", text_combined, re.IGNORECASE)
    if syn_match:
        snippet = syn_match.group(1).strip()
        snippet = re.split(r"(Publisher|Author|ISBN|Dewey|Series|Dimensions|Publication Year)[:\s]", snippet)[0].strip()
        result["synopsis"] = snippet[:2000]

    print(
        f"[extract_from_html] Extracted -> author: {result['author']}, "
        f"publisher: {result['publisher']}, isbn13: {result['isbn13']}, "
        f"isbn10: {result['isbn10']}, year: {result['publication_year']}"
    )

    return result




# ---------- Main orchestration ----------
def main():
    cfg = load_config()
    auth = EbayAuth(cfg)
    client = EbayClient(cfg, auth)

    from datetime import datetime, timedelta
    import time


    # Record when API calls begin
    api_start_time = datetime.utcnow()
    time_window_minutes = cfg.get("time_window_minutes", 5)
    cutoff = api_start_time - timedelta(minutes=time_window_minutes)
    search_file = cfg.get("search_file", "searches3.txt")
    min_price, max_price = get_price_bounds_from_txt(os.path.join(SCRIPT_DIR, search_file))
    if not max_price:
        max_price = 500.0  # fallback if none found
    print(f"[main] Using price range filter: {min_price} .. {max_price}")

    print(f"[main] API started at {api_start_time.isoformat()} UTC")
    print(f"[main] Collecting only listings created since {cutoff.isoformat()} UTC")

    all_items = []
    page_limit = cfg.get("page_limit", 50)
    max_pages = cfg.get("max_pages_per_category", 0)  # 0 -> unlimited
    api_delay = cfg.get("api_delay", 1)

    for cat in cfg.get("categories", []):
        print(f"[main] Starting category {cat}")
        page = 0
        stop_by_cutoff = False

        while True:
            page += 1
            print(f"[main] Fetching page {page} for category {cat} ...")
            try:
                # Compute offset dynamically with small overlap
                offset = (page - 1) * (page_limit)  # overlap ~10 items between pages
                page_items = client.search_category(cat, max_items=page_limit, offset=offset, price_max=max_price, price_min=min_price)


            except Exception as e:
                print(f"[main] Error fetching page {page} for category {cat}: {e}")
                break

            if not page_items:
                print(f"[main] No items returned for page {page} — stopping category {cat}.")
                break

            # Filter items by creation date
            recent_items = []
            for it in page_items:
                created = parse_iso_utc(it.get("itemCreationDate") or it.get("itemOriginDate"))
                title = it.get("title", "").strip()[:80]  # trim long titles for readability
                if created:
                    print(f"[debug] {created.isoformat()} UTC — {title}")
                else:
                    print(f"[debug] (no date) — {title}")

                if created and created >= cutoff:
                    recent_items.append(it)

            all_items.extend(recent_items)

            print(
                f"[main] Page {page}: {len(page_items)} items ({len(recent_items)} within last {time_window_minutes} min)"
            )

            # Stop conditions
            if not recent_items:
                stop_by_cutoff = True
                print(
                    f"[main] No recent items found on page {page} for category {cat}; "
                    f"stopping pagination."
                )
                break
            if max_pages > 0 and page >= max_pages:
                print(f"[main] Reached max_pages_per_category={max_pages}; stopping.")
                break

            time.sleep(api_delay)

        print(
            f"[main] Finished category {cat}: {page} pages scanned, "
            f"{'stopped by cutoff' if stop_by_cutoff else 'stopped by end of results'}."
        )

    print(f"[main] Total item summaries collected: {len(all_items)}")

    # Save raw search results
    raw_out = os.path.join(SCRIPT_DIR, cfg.get("output_raw_json", "ebay_raw_search.json"))
    with open(raw_out, "w", encoding="utf-8") as f:
        json.dump(all_items, f, indent=2, ensure_ascii=False)
    print(f"[main] Saved raw item summaries to {raw_out}")

    print("[main] Filtering items against search terms and max price...")

    max_price = max_price  # cents → $500; adjust as needed or move to config
    filtered_items = all_items
    if not filtered_items:
        print("[main] No relevant items after filtering. Exiting early.")
        return

    # Build DataFrame from summaries
    rows = []
    for it in filtered_items:
        row = {
            "itemId": it.get("itemId"),
            "title": it.get("title"),
            "price": None,
            "currency": None,
            "itemWebUrl": it.get("itemWebUrl") or it.get("itemWebUrl"),
            "epid": it.get("epid"),
            "gtin": it.get("gtin"),
            "categoryPath": it.get("categoryPath"),
            "categoryId": it.get("categoryId")
            or (it.get("categoryIdPath", "").split("|")[-1] if it.get("categoryIdPath") else None),
            "itemCreationDate": it.get("itemCreationDate"),
        }
        price_obj = it.get("price")

        bid_obj = it.get("currentBidPrice")

        if price_obj:
            try:
                row["price"] = float(price_obj.get("value"))
                row["currency"] = price_obj.get("currency")
            except:
                row["price"] = None

       
        if (row["price"] is None or row["price"] == 0) and bid_obj:
            try:
                row["price"] = float(bid_obj.get("value"))
                row["currency"] = bid_obj.get("currency")
            except:
                row["price"] = None
        rows.append(row)

    df = pd.DataFrame(rows)
    print(f"[main] DataFrame created with {len(df)} rows. Columns: {list(df.columns)}")

    # For each row, call item details endpoint (structured details)
    enriched = []
    
    enriched = asyncio.run(enrich_items_async(df, client, cfg))


    df_enriched = pd.DataFrame(enriched)
    out_excel = os.path.join(SCRIPT_DIR, cfg.get("output_excel", "ebay_items.xlsx"))
    df_enriched.to_excel(out_excel, index=False)
    print(f"[main] Saved enriched items Excel to: {out_excel}")
    matches = match_books(cfg, enriched)
    if matches:
        print(f"[main] {len(matches)} matching books found — sending email.")
        send_notification_email(cfg, matches)
    else:
        print("[main] No matching books found.")


def parse_filter(line):
    parts = [p.strip() for p in line.strip().split(',') if p.strip()]
    d = {}
    for p in parts:
        if ':' in p:
            k, v = p.split(':', 1)
            d[k.strip()] = v.strip()
    return d

def contains_all_keywords(text, keywords):
    if not text:
        return False
    for kw in keywords:
        if kw.lower() not in text.lower():
            return False
    return True

# ---------- Email Notification ----------
def send_notification_email(cfg, books):
    print("[send_notification_email] Preparing email")
    subject = cfg.get('subject', 'Ebay Search Results')
    sender_smtp = cfg.get('sender_smtp')
    sender_port = int(cfg.get('sender_port', 587))
    sender_email = cfg.get('sender_email')
    sender_password = cfg.get('sender_password')
    receiver_email = cfg.get('receiver_email')
    receiver_email_bcc = cfg.get('receiver_email_bcc')

    receiver_emails = [receiver_email]
    if receiver_email_bcc:
        receiver_emails.append(receiver_email_bcc)

    message = MIMEMultipart()
    message["From"] = sender_email
    message["To"] = receiver_email
    message["Subject"] = subject + " - Ebay"

    booksLinksList = []
    for book in books:
        link = book.get('itemWebUrl', '')
        title = book.get('title', '')
        author = book.get('author', '')
        publisher = book.get('publisher', '')
        isbn = book.get('isbn13') or book.get('isbn10') or ''
        price_display = f"{book.get('price',0):.2f} {book.get('currency','')} (current bid)"
        matched_lines = "<br />".join(book.get('search', []))
        entry = (
            f"<b>{title}</b><br />"
            f"Author: {author}<br />Publisher: {publisher}<br />ISBN: {isbn}<br />"
            f"Price: {price_display}<br />"
            f"<a href='{link}'>{link}</a><br />"
            f"<i>Matched Filters (with line numbers):</i><br />{matched_lines}<br />"
            f"https://keepa.com/#!search/1-{isbn}<br />"
            f"https://www.ebay.com/sh/research?marketplace=EBAY-US&keywords={isbn}&dayRange=1095&endDate=1736983162524&startDate=1642375162524&categoryId=0&offset=0&limit=50&tabName=SOLD&tz=America%2FChicago<br />"
            f"https://www.vialibri.net/searches?all_text={isbn}&sort=price.asc"
            )
        booksLinksList.append(entry)

    body_html = (
        "<html><body>"
        f"<h3>Total Matches: {len(books)}</h3><br />"
        "Found Books:<br /><br />"
        + "<br /><br />".join(booksLinksList)
        + "</body></html>"
    )
    message.attach(MIMEText(body_html, 'html'))
    text = message.as_string()

    print(f"[send_notification_email] Connecting to SMTP {sender_smtp}:{sender_port}")
    try:
        with smtplib.SMTP(sender_smtp, sender_port) as server:
            server.ehlo()
            server.starttls()
            server.ehlo()
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, receiver_emails, text)
        print("[send_notification_email] Email sent successfully.")
    except Exception as e:
        print(f"[send_notification_email] Error sending email: {e}")


# ---------- Matching logic ----------
def match_books(cfg, all_items):
    search_file = os.path.join(SCRIPT_DIR, cfg.get("search_file", "testsearch.txt"))
    if not os.path.exists(search_file):
        print("[match_books] Search file not found:", search_file)
        return []

    result_books = []
    with open(search_file, "r", encoding="utf-8") as f:
        lines = [l.strip() for l in f.readlines() if l.strip()]

    for idx, line in enumerate(lines, start=1):
        
        filt = parse_filter(line)
        if not filt:
            continue

        for book in all_items:

            skip_due_to_missing = False
            for key, val in filt.items():
                if not val.strip():
                    continue  # ignore empty filters

                # Skip all_text here — it's not required to exist
                if key == "all_text":
                    continue

                # Title, author, publisher
                if key in ["title", "author", "publisher"]:
                    if not str(book.get(key, "")).strip():
                        skip_due_to_missing = True
                        break

                # ISBN check
                elif key == "isbn":
                    isbn10 = str(book.get("isbn10", "")).strip()
                    isbn13 = str(book.get("isbn13", "")).strip()
                    if not isbn10 and not isbn13:
                        skip_due_to_missing = True
                        break

                # Price check (for either price_max or price_min)
                elif key in ["price_max", "price_min"]:
                    price = book.get("price")
                    if price is None or float(price) == 0.0:
                        skip_due_to_missing = True
                        break

                # Year check (for year_min or year_max)
                elif key in ["year_min", "year_max"]:
                    year = str(book.get("publication_year", "")).strip()
                    if not year.isdigit():
                        skip_due_to_missing = True
                        break

            if skip_due_to_missing:
                continue
            


            matches = True
    

            # --- price max ---
            price = float(book.get('price', 0.0) or 0.0)
            if 'price_max' in filt and filt['price_max']:
                try:
                    max_price = float(filt['price_max']) / 100  # your .txt values are in cents
                except Exception:
                    max_price = 0.0
                if price > max_price:
                    continue  # too expensive

            # --- publication year ---
            pub_year = None
            year_val = str(book.get('publication_year', '') or '').strip()
            if year_val.isdigit():
                pub_year = int(year_val)

            # Only compare if publication year exists
            if pub_year:
                if 'year_min' in filt and filt['year_min'] and pub_year < int(filt['year_min']):
                    continue
                if 'year_max' in filt and filt['year_max'] and pub_year > int(filt['year_max']):
            
                    continue
            #if matches:
             #   print(f"[debug] Checking {book.get('title')} | Price: {price} | Year: {pub_year}")            

            # --- title ---
            if matches and 'title' in filt and filt['title']:
                if not contains_all_keywords(book.get('title', ''), [filt['title']]):
                    matches = False

            # --- author ---
            if matches and 'author' in filt and filt['author']:
                val = filt['author'].lower()
                if not (contains_all_keywords(book.get('author', ''), [val]) or contains_all_keywords(book.get('title', ''), [val])):
                    matches = False

            # --- publisher ---
            if matches and 'publisher' in filt and filt['publisher']:
                val = filt['publisher'].lower()
                if not (contains_all_keywords(book.get('publisher', ''), [val]) or contains_all_keywords(book.get('title', ''), [val])):
                    matches = False

            # --- ISBN ---
            if matches and 'isbn' in filt and filt['isbn']:
                target = filt['isbn'].replace('-', '').strip()
                found_isbn = False
                for key in ('isbn10', 'isbn13'):
                    if book.get(key) and book[key].replace('-', '').strip() == target:
                        found_isbn = True
                        break
                if not found_isbn:
                    matches = False

            # --- all_text: must match at least one of title, author, publisher ---
            if matches and 'all_text' in filt and filt['all_text']:
                val = filt['all_text'].lower()
                title = str(book.get('title', '') or '').lower()
                author = str(book.get('author', '') or '').lower()
                publisher = str(book.get('publisher', '') or '').lower()
                synopsis = str(book.get('synopsis', '') or '').lower()
                if not (val in title or val in author or val in publisher or val in synopsis):
                    matches = False

            if not matches:
                continue

            # ✅ all fields matched
            match_info = f"Line {idx}: {line}"
            print(f"✅ [match_books] MATCH FOUND — {match_info}")
            if 'search' in book:
                book['search'].append(match_info)
            else:
                book['search'] = [match_info]
            result_books.append(book)

    print(f"[match_books] Total matches found: {len(result_books)}")
    return result_books




if __name__ == "__main__":
    main()
