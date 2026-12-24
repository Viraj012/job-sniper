#!/usr/bin/env python3
"""
Job Sniper - get pinged within minutes of a company posting a job.

Priority order:
  1. Official company career APIs (Greenhouse, Lever, Ashby, Workday, Amazon)
  2. Aggregator feed (SimplifyJobs) as a backup - skipped if the same job
     was already caught from the company's own site.

Usage:
  python sniper.py            # normal run: detect new jobs, notify, save state
  python sniper.py --test     # check every source works, no notifications, no saving
  python sniper.py --dry-run  # show what WOULD be notified, don't send or save
  python sniper.py --ping     # send a test message to every Discord channel
  python sniper.py --summary  # normal run, then send today's daily report right away
  python sniper.py --weekly   # normal run, then send this week's report right away
  python sniper.py --remind   # normal run, then send the "check these career pages" reminder right away
"""
import html
import json
import os
import re
import sys
import time
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import requests
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(ROOT, "companies.yaml")
STATE_PATH = os.getenv("STATE_PATH") or os.path.join(ROOT, "state", "seen.json")
HEADERS = {"User-Agent": "Mozilla/5.0 (personal job alert bot)"}
TIMEOUT = 45  # Anduril's board is ~2,600 jobs and sometimes slow
MAX_ALERTS_PER_SOURCE = 25  # protects you from a 300-message spam storm if a board reshuffles IDs
LOCAL_TZ = ZoneInfo("America/New_York")
US_PACIFIC = ZoneInfo("America/Los_Angeles")  # last US time zone to change date, so "today" never ends early
REMOTE = re.compile(r"remote|anywhere|distributed", re.I)

COLORS = {"big_tech": 0x4285F4, "startup": 0x22C55E, "boston": 0xC8102E, "aggregator": 0x9CA3AF, "late": 0xA855F7}
SECTION_NAMES = {"big_tech": "🏢 Big Tech", "startup": "🚀 Startups", "boston": "🦞 Boston", "aggregator": "📰 Job Boards",
                 "late": "🕐 Posted 1-3h ago"}


# ───────────────────────── fetchers ─────────────────────────
# Each returns a list of dicts: id, title, location, url, posted (datetime or None)

def _ts(value):
    """Turn ISO strings / epoch seconds / epoch ms into an aware datetime."""
    if value in (None, ""):
        return None
    try:
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value / 1000 if value > 1e11 else value, tz=timezone.utc)
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, OSError):
        return None


def _strip_html(text):
    text = html.unescape(html.unescape(text or ""))  # some boards (Greenhouse) double-escape their HTML
    text = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", text)
    text = re.sub(r"(?i)<br\s*/?>|</(p|li|div|h\d|ul|ol)>", "\n", text)
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"[ \t\r\f\v]+", " ", re.sub(r"\n\s*\n+", "\n\n", text)).strip()


def _day(text):
    """'December 22, 2026' -> date-level datetime (Amazon)."""
    try:
        return datetime.strptime(text.strip(), "%B %d, %Y").replace(tzinfo=timezone.utc)
    except (AttributeError, ValueError):
        return None


def fetch_greenhouse(slug, **_):
    r = requests.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs", headers=HEADERS, timeout=TIMEOUT)
    r.raise_for_status()
    return [{
        "id": str(j["id"]),
        "title": j["title"],
        "location": (j.get("location") or {}).get("name", ""),
        "url": j["absolute_url"],
        "posted": _ts(j.get("first_published") or j.get("updated_at")),
        "pay_lookup": f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs/{j['id']}?pay_transparency=true",
    } for j in r.json().get("jobs", [])]


def fetch_lever(slug, **_):
    r = requests.get(f"https://api.lever.co/v0/postings/{slug}?mode=json", headers=HEADERS, timeout=TIMEOUT)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list):
        raise ValueError("not a Lever board")
    return [{
        "id": j["id"],
        "title": j["text"],
        "location": (j.get("categories") or {}).get("location", ""),
        "url": j["hostedUrl"],
        "posted": _ts(j.get("createdAt")),
        "date_is_created": True,  # Lever only exposes creation time, which can predate going live
        "desc": "\n\n".join([j.get("descriptionPlain") or ""]
                            + [f"{x.get('text', '')}\n{_strip_html(x.get('content', ''))}" for x in j.get("lists") or []]
                            + [j.get("additionalPlain") or ""]),
    } for j in data]


def fetch_ashby(slug, **_):
    r = requests.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true",
                     headers=HEADERS, timeout=TIMEOUT)
    r.raise_for_status()
    return [{
        "id": j["id"],
        "title": j["title"],
        "location": j.get("location", ""),
        "url": j.get("jobUrl") or f"https://jobs.ashbyhq.com/{slug}/{j['id']}",
        "posted": _ts(j.get("publishedAt")),
        "pay": ((j.get("compensation") or {}).get("compensationTierSummary")
                or (j.get("compensation") or {}).get("scrapeableCompensationSalarySummary") or ""),
        "desc": j.get("descriptionPlain") or "",
    } for j in r.json().get("jobs", []) if j.get("isListed", True)]


def fetch_workday(host, tenant, site, pages=5, **_):
    """Workday's public career-site JSON API (used by Nvidia, Salesforce, Adobe, etc.).
    Searching with a keyword sorts by relevance (new jobs get buried), so we fetch the
    newest postings with an empty search instead and let the title filters do the work."""
    jobs = {}
    for page in range(pages):
        for wait in (3, 8, 15, None):  # Workday rate-limits shared cloud IPs (GitHub runners); back off and retry
            r = requests.post(
                f"https://{host}/wday/cxs/{tenant}/{site}/jobs",
                json={"appliedFacets": {}, "limit": 20, "offset": page * 20, "searchText": ""},
                headers={**HEADERS, "Content-Type": "application/json", "Accept": "application/json"},
                timeout=TIMEOUT,
            )
            if r.status_code != 429 or wait is None:
                break
            time.sleep(wait)
        r.raise_for_status()
        postings = r.json().get("jobPostings", [])
        for j in postings:
            path = j.get("externalPath", "")
            jobs[path] = {
                "id": path,
                "title": j.get("title", ""),
                "location": j.get("locationsText", ""),
                "url": f"https://{host}/{site}{path}",
                "posted": None,  # Workday only says "Posted Today"
                "posted_text": j.get("postedOn", ""),
            }
        if len(postings) < 20:
            break
    return list(jobs.values())


def fetch_eightfold(host, domain, pages=6, location="", filters=None, **_):
    """Eightfold career sites (jobs.nvidia.com, apply.careers.microsoft.com). Newest first, 10 per page."""
    jobs = {}
    for page in range(pages):
        params = {"domain": domain, "query": "", "location": location, "start": page * 10,
                  "sort_by": "timestamp", **(filters or {})}
        for wait in (3, 8, 15, 30, None):  # Eightfold sometimes answers 429 "try again later"
            r = requests.get(f"https://{host}/api/pcsx/search", params=params,
                             headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT)
            if r.status_code != 429 or wait is None:
                break
            time.sleep(wait)
        r.raise_for_status()
        positions = (r.json().get("data") or {}).get("positions") or []
        for j in positions:
            jid = str(j.get("atsJobId") or j["id"])
            posted = _ts(j.get("postedTs"))
            jobs[jid] = {
                "id": jid,
                "title": j.get("name", ""),
                "location": "; ".join(j.get("locations") or []),
                "url": f"https://{host}{j.get('positionUrl', '')}",
                "posted": None,  # treat postedTs as a date (Nvidia only gives midnight)
                "posted_day": posted,
                "posted_text": posted.strftime("%b %d") if posted else "",
            }
        if len(positions) < 10:
            break
        time.sleep(1)
    return list(jobs.values())


BROWSER_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def _midnight(d):
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def fetch_apple(teams=("SFTWR", "MLAI"), location="postLocation-USA", pages=4, **_):
    """jobs.apple.com search API (needs a CSRF token from the same session). Newest first, 20 per page."""
    s = requests.Session()
    s.headers["User-Agent"] = BROWSER_UA
    tok = s.get("https://jobs.apple.com/api/v1/CSRFToken", timeout=TIMEOUT).headers["x-apple-csrf-token"]
    jobs = {}
    for page in range(1, pages + 1):
        body = {"query": "", "page": page, "locale": "en-us", "sort": "newest",
                "filters": {"locations": [location], "teams": [{"team": f"teamsAndSubTeams-{t}"} for t in teams]},
                "format": {"longDate": "MMMM D, YYYY", "mediumDate": "MMM D, YYYY"}}
        r = s.post("https://jobs.apple.com/api/v1/search", json=body, timeout=TIMEOUT,
                   headers={"x-apple-csrf-token": tok, "Origin": "https://jobs.apple.com",
                            "Referer": "https://jobs.apple.com/en-us/search"})
        r.raise_for_status()
        rows = (r.json().get("res") or {}).get("searchResults") or []
        for j in rows:
            pid = j["positionId"]
            if pid in jobs or j.get("type") == "PIPE":  # PIPE = evergreen retail roles whose date always says "now"
                continue
            g = j.get("postDateInGMT")
            ts = _ts(re.sub(r"(\.\d{6})\d*", r"\1", g)) if g else None
            jobs[pid] = {
                "id": pid,
                "title": j["postingTitle"],
                "location": "; ".join(loc["name"] for loc in j.get("locations", [])),
                "url": f"https://jobs.apple.com/en-us/details/{pid}/{j.get('transformedPostingTitle', '')}"
                       f"?team={(j.get('team') or {}).get('teamCode', '')}",
                "posted": ts,
                "posted_text": j.get("postingDate", ""),
                "us": True,  # the search itself is limited to the USA
            }
        if len(rows) < 20:
            break
    return list(jobs.values())


def fetch_adobe(categories=("Engineering and Product",), country="United States of America", **_):
    """careers.adobe.com (Phenom). One request returns every matching job; we sort by date ourselves."""
    body = {"lang": "en_us", "deviceType": "desktop", "country": "us", "pageName": "search-results",
            "ddoKey": "refineSearch", "sortBy": "Most recent", "subsearch": "", "from": 0, "jobs": True,
            "counts": False, "all_fields": ["category", "country"], "size": 500, "clearAll": False,
            "jdsource": "facets", "isSliderEnable": False, "pageId": "page11", "siteType": "external",
            "keywords": "", "global": True, "locationData": {},
            "selected_fields": {"country": [country], "category": list(categories)}}
    r = requests.post("https://careers.adobe.com/widgets", json=body, timeout=TIMEOUT,
                      headers={"User-Agent": BROWSER_UA, "Origin": "https://careers.adobe.com",
                               "Referer": "https://careers.adobe.com/us/en/search-results"})
    r.raise_for_status()
    out = []
    for j in r.json()["refineSearch"]["data"]["jobs"]:
        pd = j.get("postedDate") or ""
        day = _midnight(datetime.strptime(pd[:10], "%Y-%m-%d")) if pd else None
        out.append({
            "id": j["jobId"],
            "title": j["title"],
            "location": "; ".join(j.get("multi_location") or [j.get("location", "")]),
            "url": f"https://careers.adobe.com/us/en/job/{j['jobId']}",
            "posted": None, "posted_day": day, "posted_text": pd[:10], "us": True,
        })
    return out


def fetch_draftkings(country="United States", pages=3, **_):
    """careers.draftkings.com job list (HTML, newest first, 20 per page) + sitemap for posting dates."""
    s = requests.Session()
    s.headers.update({"User-Agent": BROWSER_UA, "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
                      "Accept-Language": "en-US,en;q=0.9"})
    sm = s.get("https://careers.draftkings.com/sitemap.xml", timeout=TIMEOUT).text
    lastmod = dict(re.findall(r"/jobs/(jr\d+)/[^<]*</loc>\s*<lastmod>([^<]+)</lastmod>", sm))
    pat = re.compile(r'<a href="(/jobs/(jr\d+)/[^"]+)" class="stretched-link js-view-job">([^<]+)</a>'
                     r'.*?map-marker"></use></svg>\s*([^<]+?)\s*</li>', re.S)
    out = []
    for page in range(1, pages + 1):
        r = s.get("https://careers.draftkings.com/jobs/", params={"country": country, "page": page}, timeout=TIMEOUT)
        r.raise_for_status()
        rows = pat.findall(r.text)
        if page == 1 and not rows and "js-view-job" not in r.text:
            raise RuntimeError("DraftKings page layout changed or blocked")
        for path, jid, title, loc in rows:
            lm = lastmod.get(jid)
            day = _midnight(_ts(lm)) if lm and _ts(lm) else None
            out.append({"id": jid.upper(), "title": html.unescape(title.strip()), "location": html.unescape(loc),
                        "url": "https://careers.draftkings.com" + path,
                        "posted": None, "posted_day": day, "posted_text": lm[:10] if lm else "", "us": True})
        if len(rows) < 20:
            break
    return out


def fetch_amazon(searches=("software engineer",), **_):
    jobs = {}
    for term in searches:
        r = requests.get(
            "https://www.amazon.jobs/en/search.json",
            params={"base_query": term, "sort": "recent", "result_limit": 50, "country": "USA"},
            headers=HEADERS, timeout=TIMEOUT,
        )
        r.raise_for_status()
        for j in r.json().get("jobs", []):
            jid = str(j.get("id_icims") or j.get("id"))
            jobs[jid] = {
                "id": jid,
                "title": j.get("title", ""),
                "location": j.get("normalized_location") or j.get("location", ""),
                "url": "https://www.amazon.jobs" + j.get("job_path", ""),
                "posted": None,
                "posted_day": _day(j.get("posted_date")),
                "posted_text": j.get("posted_date", ""),
                "desc": _strip_html("\n\n".join(j.get(k) or "" for k in
                                                ("description", "basic_qualifications", "preferred_qualifications"))),
            }
    return list(jobs.values())


def fetch_simplify(url, **_):
    r = requests.get(url, headers=HEADERS, timeout=60)
    r.raise_for_status()
    return [{
        "id": j["id"],
        "title": j["title"],
        "company": j.get("company_name", "?"),
        "citizen_only": "citizenship is required" in (j.get("sponsorship") or "").lower(),
        "location": "; ".join(j.get("locations") or []),
        "url": j["url"],
        "posted": _ts(j.get("date_posted")),
        "closed": not j.get("active"),  # closed listings are kept only to date-check the other lists
    } for j in r.json() if j.get("is_visible", True)]


def fetch_speedyapply(url, **_):
    """speedyapply's GitHub new-grad tables (links go straight to company career sites)."""
    r = requests.get(url, headers=HEADERS, timeout=60)
    r.raise_for_status()
    today = datetime.now(US_PACIFIC)  # their "0d / 1d ago" is relative to the US day, not UTC
    out = []
    for line in r.text.splitlines():
        if not line.startswith("| <a"):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) not in (5, 6):  # FAANG/Quant tables have a salary column, "Other" doesn't
            continue
        pay = cells[3] if len(cells) == 6 else ""
        link = re.search(r'href="([^"]+)"', cells[-2])
        age = re.match(r"(\d+)\s*([dhw])", cells[-1])
        if not (link and age):
            continue
        age_days = int(age.group(1)) * {"h": 0, "d": 1, "w": 7}[age.group(2)]
        url = html.unescape(link.group(1))
        out.append({"id": url, "company": _strip_html(cells[0]), "title": _strip_html(cells[1]),
                    "location": _strip_html(cells[2]), "url": url, "pay": pay if "$" in pay else "",
                    "posted": None, "posted_day": _midnight(today - timedelta(days=age_days)),
                    "posted_text": f"{age.group(0)} ago"})
    return out


# ── Hacker News "Ask HN: Who is hiring?" (official public API via Algolia; founders post their own jobs)
ALGOLIA = "https://hn.algolia.com/api/v1"

_HN_ROLE = re.compile(r"engineer|developer|scientist|swe\b|sde\b|programmer|architect|researcher|"
                   r"member of technical staff|\bmts\b|founding|intern|new grad|ml\b|\bai\b|devops|sre\b|"
                   r"full[- ]?stack|back[- ]?end|front[- ]?end|data|designer|manager|lead|head of|"
                   r"product|analyst|hiring|roles?\b|positions?\b", re.I)
_HN_REMOTE = re.compile(r"\bremote\b|\bwfh\b|anywhere|distributed", re.I)
_HN_ONSITE = re.compile(r"\bon[- ]?site\b|\bin[- ]?office\b|\bin[- ]?person\b|\bhybrid\b", re.I)
_HN_LOC = re.compile(r"\bremote\b|\bonsite\b|\bon-site\b|\bhybrid\b|\b(US|USA|U\.S\.|United States|North America|"
                  r"NYC|SF|SFBA|Bay Area|New York|San Francisco|Boston|Seattle|Austin|Los Angeles|LA|Chicago|"
                  r"Denver|Atlanta|Miami|Washington|DC|Cambridge|Palo Alto|Mountain View|Berkeley|Oakland|"
                  r"Toronto|London|Berlin|Europe|EU|UK|Canada|Remote)\b|,\s*[A-Z]{2}\b", re.I)
_HN_URL = re.compile(r"https?://|www\.|\.(com|io|ai|co|dev|org|net|so|app)\b", re.I)
_HN_ATS = re.compile(r"https?://(?:job-boards\.|boards\.)?greenhouse\.io/[\w-]+|https?://jobs\.ashbyhq\.com/[\w.-]+|"
                  r"https?://jobs\.lever\.co/[\w-]+|https?://apply\.workable\.com/[\w-]+|https?://[\w-]+\.breezy\.hr|"
                  r"https?://[\w-]+\.recruitee\.com|https?://wellfound\.com/company/[\w-]+|"
                  r"https?://www\.ycombinator\.com/companies/[\w-]+/jobs", re.I)
_HN_VISA = re.compile(r"[^.\n|]*\b(visa|h-?1b|sponsor\w*|green card|work authori[sz]ation|"
                   r"us citizens?(hip)?|security clearance)\b[^.\n|]*", re.I)


def _hn_plain(h):
    h = html.unescape(re.sub(r"(?i)<p>|<br\s*/?>", "\n", h or ""))
    return re.sub(r"<[^>]+>", "", h).strip()


def _hn_current_thread():
    """Newest 'Ask HN: Who is hiring?' story by user whoishiring (story_id, title)."""
    r = requests.get(f"{ALGOLIA}/search_by_date", headers=HEADERS, timeout=TIMEOUT,
                     params={"tags": "story,author_whoishiring", "hitsPerPage": 10})
    r.raise_for_status()
    for h in r.json()["hits"]:  # newest first; skip "Who wants to be hired?" and "Freelancer?"
        if h["title"].lower().startswith("ask hn: who is hiring"):
            return int(h["objectID"]), h["title"]
    raise RuntimeError("no 'Who is hiring?' thread found")


def _hn_parse(c, story_id):
    raw = c.get("comment_text") or ""
    text = _hn_plain(raw)
    header = text.split("\n", 1)[0].strip()
    parts = [p.strip() for p in re.split(r"\s*[|•]\s*", header) if p.strip()]
    company = re.sub(r"\s*\(.*?\)\s*$", "", parts[0]) if parts else ""
    rest = parts[1:]
    loc_parts = [p for p in rest if _HN_LOC.search(p) and not _HN_URL.search(p)]
    role_parts = [p for p in rest if p not in loc_parts and _HN_ROLE.search(p) and not _HN_URL.search(p)
                  and not _HN_VISA.fullmatch(p)]
    links = list(dict.fromkeys(html.unescape(u) for u in re.findall(r'href="([^"]+)"', raw)))
    ats = list(dict.fromkeys(m.group(0) for u in links for m in [_HN_ATS.match(u)] if m))
    visa = "; ".join(dict.fromkeys(m.group(0).strip() for m in _HN_VISA.finditer(text)))[:300]
    hn_url = f"https://news.ycombinator.com/item?id={c['objectID']}"
    return {
        "id": f"hn-{c['objectID']}",
        "company": company[:80],
        "title": (" / ".join(role_parts) or header)[:200],
        "location": " / ".join(loc_parts)[:200],
        "url": (ats or links or [hn_url])[0],
        "posted": datetime.fromtimestamp(c["created_at_i"], tz=timezone.utc),
        "desc": text,
        # extras (ignored by code that doesn't know them)
        "hn_url": hn_url,
        "remote": bool(_HN_REMOTE.search(header)),
        "onsite": bool(_HN_ONSITE.search(header)),
        "visa": visa,
        "links": links,
        "ats_links": ats,
        "thread_id": story_id,
        "multi_role": True,
    }


def fetch_hn_whoshiring(lookback_hours=72, **_):
    """Top-level comments in the current 'Ask HN: Who is hiring?' thread from the last N hours.

    One search request per 1000 comments (normally 1). Algolia indexes new HN comments within ~1-3 min.
    """
    story_id, _title = _hn_current_thread()
    since = int(time.time() - lookback_hours * 3600)
    out, page = [], 0
    while True:
        r = requests.get(f"{ALGOLIA}/search_by_date", headers=HEADERS, timeout=TIMEOUT, params={
            "tags": f"comment,story_{story_id}", "numericFilters": f"created_at_i>{since}",
            "hitsPerPage": 1000, "page": page})
        r.raise_for_status()
        d = r.json()
        out += [_hn_parse(c, story_id) for c in d["hits"]
                if c.get("parent_id") == story_id and c.get("comment_text")]  # top-level = job posts
        page += 1
        if page >= d.get("nbPages", 0):
            return out


def discover_hn_boards(months=2):
    """Greenhouse/Ashby/Lever boards linked from recent HN hiring threads -> [[ats, slug, company], ...]."""
    r = requests.get(f"{ALGOLIA}/search_by_date", headers=HEADERS, timeout=TIMEOUT,
                     params={"tags": "story,author_whoishiring", "hitsPerPage": 3 * months + 3})
    r.raise_for_status()
    threads = [int(h["objectID"]) for h in r.json()["hits"]
               if h["title"].lower().startswith("ask hn: who is hiring")][:months]
    pat = re.compile(r"(?:job-boards\.|boards\.)?greenhouse\.io/([\w-]+)|jobs\.ashbyhq\.com/([\w.%-]+)|"
                     r"jobs\.lever\.co/([\w-]+)", re.I)
    found = {}
    for sid in threads:
        page = 0
        while True:
            d = requests.get(f"{ALGOLIA}/search_by_date", headers=HEADERS, timeout=TIMEOUT, params={
                "tags": f"comment,story_{sid}", "hitsPerPage": 1000, "page": page}).json()
            for c in d["hits"]:
                if c.get("parent_id") != sid:
                    continue
                company = re.sub(r"\s*\(.*$", "", _hn_plain(c.get("comment_text")).split("|", 1)[0]).strip()[:40]
                for m in pat.finditer(html.unescape(c.get("comment_text") or "")):
                    ats = ["greenhouse", "ashby", "lever"][[i for i, g in enumerate(m.groups()) if g][0]]
                    slug = [g for g in m.groups() if g][0]
                    if slug.lower() not in ("embed", "j", "v1", "api", "jobs"):
                        name = company if company and ":" not in company and len(company) <= 30 \
                            and not company.lower().startswith(("update", "hiring", "we ")) \
                            else slug.replace("-", " ").title()
                        found.setdefault((ats, slug.lower()), [ats, slug, name])
            page += 1
            if page >= d.get("nbPages", 0):
                break
    return list(found.values())


# ── Big-company career sites (Goldman GraphQL, Oracle Recruiting Cloud, Avature, embedded-JSON pages)
def fetch_goldman(pages=2, functions=("Software Engineering", "Quantitative Engineering", "Data Engineering"), **_):
    """higher.gs.com GraphQL (api-higher.gs.com). USA + job-function filtered, newest first, exact post time."""
    q = ("query GetRoles($s: RoleSearchQueryInput!) { roleSearch(searchQueryInput: $s) { totalCount items { "
         "roleId jobTitle jobFunction lastPostedDate locations { city state country } "
         "compensation { minSalary maxSalary currency } externalSource { sourceId } } } }")
    filters = [{"filterCategoryType": "LOCATION", "filters": [{"filter": "United States", "subFilters": []}]}]
    if functions:
        filters.append({"filterCategoryType": "JOB_FUNCTION",
                        "filters": [{"filter": f, "subFilters": []} for f in functions]})
    out = {}
    for page in range(pages):
        v = {"s": {"page": {"pageSize": 50, "pageNumber": page},
                   "sort": {"sortStrategy": "POSTED_DATE", "sortOrder": "DESC"},
                   "filters": filters, "experiences": ["EARLY_CAREER", "PROFESSIONAL"], "searchTerm": ""}}
        r = requests.post("https://api-higher.gs.com/gateway/api/v1/graphql", json={"query": q, "variables": v},
                          headers={"User-Agent": BROWSER_UA, "Origin": "https://higher.gs.com",
                                   "Referer": "https://higher.gs.com/"}, timeout=TIMEOUT)
        r.raise_for_status()
        items = r.json()["data"]["roleSearch"]["items"]
        for j in items:
            if j["roleId"].endswith("NOTICE_OF_FILING_LCA"):  # labor-condition notices, not jobs
                continue
            sid = (j.get("externalSource") or {}).get("sourceId") or j["roleId"]
            comp = j.get("compensation") or {}
            ts = _ts(j.get("lastPostedDate"))
            out[sid] = {
                "id": sid, "title": j["jobTitle"],
                "location": "; ".join(", ".join(x for x in (l.get("city"), l.get("state"), l.get("country")) if x)
                                      for l in j.get("locations") or []),
                "url": f"https://higher.gs.com/roles/{sid}",
                "posted": ts, "posted_text": ts.strftime("%b %d %H:%M UTC") if ts else "", "us": True,
                "pay": (f"${comp['minSalary']:,.0f} - ${comp['maxSalary']:,.0f}"
                        if comp.get("minSalary") and comp.get("maxSalary") else ""),
            }
        if len(items) < 50:
            break
    return list(out.values())


def fetch_oracle(host, site, job_url="", locations=(), location_id=None, categories=(), pages=4, **_):
    """Oracle Recruiting Cloud public REST (JPMorgan, Oracle, Uber, Akamai). 25 per page, newest first, date-only.
    locations / categories are facet ids (see locationsFacet / categoriesFacet in any response)."""
    out = {}
    for page in range(pages):
        finder = f"findReqs;siteNumber={site},limit=25,offset={page * 25},sortBy=POSTING_DATES_DESC"
        if location_id:
            finder += f",locationId={location_id}"
        if locations:
            finder += ",selectedLocationsFacet=" + ";".join(map(str, locations))
        if categories:
            finder += ",selectedCategoriesFacet=" + ";".join(map(str, categories))
        r = requests.get(f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
                         f"?onlyData=true&expand=requisitionList.secondaryLocations&finder={finder}",
                         headers={"User-Agent": BROWSER_UA, "Accept": "application/json"}, timeout=TIMEOUT)
        r.raise_for_status()
        rows = (r.json().get("items") or [{}])[0].get("requisitionList") or []
        for j in rows:
            pd = j.get("PostedDate") or ""
            locs = [j.get("PrimaryLocation") or ""] + [x.get("Name", "") for x in j.get("secondaryLocations") or []]
            out[j["Id"]] = {
                "id": j["Id"], "title": j["Title"], "location": "; ".join(l for l in locs if l),
                "url": job_url.format(id=j["Id"]) if job_url
                       else f"https://{host}/hcmUI/CandidateExperience/en/sites/{site}/job/{j['Id']}",
                "posted": None, "posted_day": _midnight(datetime.strptime(pd[:10], "%Y-%m-%d")) if pd else None,
                "posted_text": pd, "us": bool(locations or location_id),
            }
        if len(rows) < 25:
            break
        time.sleep(1)
    return list(out.values())


def fetch_avature(host, path="careers/SearchJobs", per_page=12, pages=3, **_):
    """Avature career portals (bloomberg.avature.net, careers.twosigma.com). Server-rendered HTML list.
    Bloomberg's default order is newest first; Two Sigma's is A-Z (72 jobs -> set pages: 8, per_page: 10)."""
    s = requests.Session()
    s.headers["User-Agent"] = BROWSER_UA
    pat = re.compile(r'<a class="link" href="(https://[^"]+/JobDetail/[^"]+?/(\d+))">\s*([^<]+?)\s*</a>'
                     r'.*?(?:list-item-location|paragraph_inner-span)">([^<]*)<', re.S)
    out = {}
    for page in range(pages):
        r = s.get(f"https://{host}/{path}/", params={"jobRecordsPerPage": per_page, "jobOffset": page * per_page},
                  timeout=TIMEOUT)
        r.raise_for_status()
        rows = pat.findall(r.text)
        for url, jid, title, loc in rows:
            out[jid] = {"id": jid, "title": html.unescape(title), "location": html.unescape(loc.strip()), "url": url,
                        "posted": None, "posted_text": ""}
        if len(rows) < per_page:
            break
        time.sleep(1)
    return list(out.values())


def fetch_atlassian(**_):
    """atlassian.com/company/careers/all-jobs embeds every job as JSON (~200 jobs, ~1.8 MB page). No dates."""
    r = requests.get("https://www.atlassian.com/company/careers/all-jobs", headers={"User-Agent": BROWSER_UA},
                     timeout=TIMEOUT)
    r.raise_for_status()
    key = '"careersGallery","parameters":{"data":{"type":"json","value":'
    i = r.text.find(key)
    if i < 0:
        raise RuntimeError("Atlassian page layout changed")
    arr, _ = json.JSONDecoder().raw_decode(r.text, i + len(key))
    out = []
    for a in arr:
        f = a["fields"]
        locs = f.get("locations") or []
        named = [l for l in locs if l != "Remote - Remote"]  # bare "Remote - Remote" is attached to non-US jobs too
        out.append({"id": f["id"], "title": f["title"], "location": "; ".join(named or locs),
                    "url": f"https://www.atlassian.com/company/careers/details/{f['id']}",
                    "posted": None, "posted_text": "", "category": f.get("category")})
    return out


def fetch_shopify(**_):
    """shopify.com/careers embeds every open role as JSON ("roles":[...]). No dates on the list."""
    r = requests.get("https://www.shopify.com/careers", headers={"User-Agent": BROWSER_UA}, timeout=TIMEOUT)
    r.raise_for_status()
    m = re.search(r'"roles":(\[\{"id":"[0-9a-f-]{36}")', r.text)
    if not m:
        raise RuntimeError("Shopify page layout changed")
    arr, _ = json.JSONDecoder().raw_decode(r.text, m.start(1))
    return [{"id": j["id"], "title": j["title"], "location": "; ".join(j.get("locations") or [j.get("location", "")]),
             "url": "https://www.shopify.com" + j["href"], "posted": None, "posted_text": ""} for j in arr]


def _date_only(text):
    return _midnight(datetime.strptime(text[:10], "%Y-%m-%d")) if text else None


def fetch_eightfold_v2(host, domain, location="", teams=(), pages=3, **_):
    """Older Eightfold API (/api/apply/v2/jobs) for sites where /api/pcsx is off (Netflix). 10 per page, newest first."""
    jobs = {}
    for page in range(pages):
        for wait in (3, 8, 15, 30, None):  # Eightfold sometimes answers 429 "try again later"
            r = requests.get(f"https://{host}/api/apply/v2/jobs", timeout=TIMEOUT,
                             headers={**HEADERS, "Accept": "application/json"},
                             params={"domain": domain, "query": "", "location": location, "start": page * 10,
                                     "num": 10, "sort_by": "timestamp", "Teams": list(teams)})
            if r.status_code != 429 or wait is None:
                break
            time.sleep(wait)
        r.raise_for_status()
        pos = r.json().get("positions") or []
        for j in pos:
            jid = str(j.get("ats_job_id") or j["id"])
            day = _midnight(datetime.fromtimestamp(j["t_create"], timezone.utc)) if j.get("t_create") else None
            jobs[jid] = {"id": jid, "title": j.get("name", ""), "location": "; ".join(j.get("locations") or []),
                         "url": j.get("canonicalPositionUrl") or f"https://{host}/careers/job/{j['id']}",
                         "posted": None, "posted_day": day, "posted_text": day.strftime("%b %d") if day else ""}
        if len(pos) < 10:
            break
        time.sleep(1)
    return list(jobs.values())

def fetch_phenom(host, locale="us/en", categories=(), country="United States of America", **_):
    """Phenom career sites (careers.cisco.com, jobs.ebayinc.com, careers.adobe.com). One request, all matches."""
    sel = {"country": [country]}
    if categories:
        sel["category"] = list(categories)
    body = {"lang": "en_us", "deviceType": "desktop", "country": "us", "pageName": "search-results",
            "ddoKey": "refineSearch", "sortBy": "Most recent", "subsearch": "", "from": 0, "jobs": True,
            "counts": False, "all_fields": ["category", "country"], "size": 500, "clearAll": False,
            "jdsource": "facets", "isSliderEnable": False, "pageId": "page11", "siteType": "external",
            "keywords": "", "global": True, "locationData": {}, "selected_fields": sel}
    r = requests.post(f"https://{host}/widgets", json=body, timeout=TIMEOUT,
                      headers={"User-Agent": BROWSER_UA, "Origin": f"https://{host}",
                               "Referer": f"https://{host}/{locale}/search-results"})
    r.raise_for_status()
    out = []
    for j in r.json()["refineSearch"]["data"]["jobs"]:
        pd = j.get("postedDate") or ""
        out.append({"id": j["jobId"], "title": j["title"],
                    "location": "; ".join(j.get("multi_location") or [j.get("location", "")]),
                    "url": f"https://{host}/{locale}/job/{j['jobId']}",
                    "posted": None, "posted_day": _date_only(pd), "posted_text": pd[:10], "us": True})
    return out

def fetch_ibm(categories=("Software Engineering", "Data & Analytics", "Research"), size=100, **_):
    """ibm.com/careers search API (Elasticsearch behind www.ibm.com/careers/search). Newest first, date-only."""
    must = [{"term": {"field_keyword_05": "United States"}}]
    if categories:
        must.append({"terms": {"field_keyword_08": list(categories)}})
    body = {"appId": "careers", "scopes": ["careers2"], "query": {"bool": {"must": []}},
            "post_filter": {"bool": {"must": must}}, "size": size, "sort": [{"dcdate": "desc"}, "_score"],
            "lang": "zz", "localeSelector": {}, "sm": {"query": "", "lang": "zz"},
            "_source": ["title", "url", "dcdate", "field_keyword_08", "field_keyword_18", "field_keyword_19"]}
    r = requests.post("https://www-api.ibm.com/search/api/v2", json=body, timeout=TIMEOUT,
                      headers={**HEADERS, "Content-Type": "application/json"})
    r.raise_for_status()
    out = []
    for h in r.json()["hits"]["hits"]:
        s = h["_source"]
        jid = (re.search(r"jobId=(\d+)", s.get("url", "")) or [None, h["_id"]])[1]
        out.append({"id": jid, "title": s.get("title", ""), "location": s.get("field_keyword_19", ""),
                    "url": s.get("url", ""), "posted": None, "posted_day": _date_only(s.get("dcdate")),
                    "posted_text": s.get("dcdate", ""), "us": True})
    return out

def fetch_workable(slug, pages=10, **_):
    """apply.workable.com public v3 API (Hugging Face). 'published' is date-only (midnight UTC)."""
    jobs, body = [], {"query": "", "location": [], "department": [], "worktype": [], "remote": []}
    for _page in range(pages):
        r = requests.post(f"https://apply.workable.com/api/v3/accounts/{slug}/jobs", json=body,
                          headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
        for j in data.get("results", []):
            loc = j.get("location") or {}
            where = ", ".join(x for x in (loc.get("city"), loc.get("region"), loc.get("country")) if x)
            published = _ts(j.get("published"))
            jobs.append({
                "id": j["shortcode"],
                "title": j.get("title", ""),
                "location": ("Remote, " + where if j.get("remote") else where).strip(", "),
                "url": f"https://apply.workable.com/{slug}/j/{j['shortcode']}/",
                "posted": None,  # date only, so don't treat as a precise timestamp
                "posted_day": published,
                "posted_text": published.strftime("%b %d") if published else "",
            })
        if not data.get("nextPage"):
            break
        body = {**body, "token": data["nextPage"]}
    return jobs


def fetch_smartrecruiters(company_id, country="", pages=5, **_):
    """api.smartrecruiters.com public Posting API (Canva). Newest first, up to 100 per page."""
    jobs = []
    for page in range(pages):
        params = {"limit": 100, "offset": page * 100}
        if country:
            params["country"] = country  # e.g. "us"
        r = requests.get(f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings",
                         params=params, headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
        content = data.get("content", [])
        for j in content:
            posted = _ts(j.get("releasedDate"))
            loc = j.get("location") or {}
            jobs.append({
                "id": str(j["id"]),
                "title": j.get("name", ""),
                "location": ("Remote, " if loc.get("remote") else "") + (loc.get("fullLocation") or loc.get("city") or ""),
                "url": f"https://jobs.smartrecruiters.com/{company_id}/{j['id']}",
                "posted": posted,
                "posted_text": posted.strftime("%b %d %H:%M UTC") if posted else "",
            })
        if (page + 1) * 100 >= data.get("totalFound", 0) or not content:
            break
    return jobs


def fetch_rippling(slug, page_size=100, max_pages=20, **_):
    """ats.rippling.com public board API. The list has no posting date (new IDs are caught by the seen-set).
    Note: Cloudflare challenges browser-looking UAs without JS; the plain bot UA gets JSON."""
    jobs = []
    for page in range(max_pages):
        r = requests.get(f"https://ats.rippling.com/api/v2/board/{slug}/jobs",
                         params={"page": page, "pageSize": page_size},
                         headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT)
        r.raise_for_status()
        data = r.json()
        for j in data.get("items", []):
            jobs.append({
                "id": j["id"],
                "title": j.get("name", ""),
                "location": "; ".join(l.get("name", "") for l in j.get("locations") or []),
                "url": j.get("url") or f"https://ats.rippling.com/{slug}/jobs/{j['id']}",
                "posted": None,
                "posted_text": "",
            })
        if page + 1 >= data.get("totalPages", 0):
            break
        time.sleep(0.5)
    return jobs


def fetch_gem(slug, **_):
    """jobs.gem.com public job-board API (Groq, Retool). Greenhouse-like shape."""
    r = requests.get(f"https://api.gem.com/job_board/v0/{slug}/job_posts/", headers=HEADERS, timeout=TIMEOUT)
    r.raise_for_status()
    return [{
        "id": str(j["id"]),
        "title": j.get("title", ""),
        "location": (j.get("location") or {}).get("name", ""),
        "url": j.get("absolute_url") or f"https://jobs.gem.com/{slug}/{j['id']}",
        "posted": _ts(j.get("first_published_at") or j.get("created_at")),
        "posted_text": "",
        "desc": j.get("content_plain") or "",
    } for j in r.json()]


FULL_LIST_ATS = {"greenhouse", "ashby", "lever", "workable", "gem", "rippling", "atlassian", "shopify"}

FETCHERS = {
    "greenhouse": fetch_greenhouse, "lever": fetch_lever, "ashby": fetch_ashby,
    "workday": fetch_workday, "eightfold": fetch_eightfold, "amazon": fetch_amazon,
    "apple": fetch_apple, "adobe": fetch_adobe, "draftkings": fetch_draftkings, "speedyapply": fetch_speedyapply, "hn": fetch_hn_whoshiring,
    "goldman": fetch_goldman, "oracle": fetch_oracle, "avature": fetch_avature,
    "atlassian": fetch_atlassian, "shopify": fetch_shopify, "eightfold_v2": fetch_eightfold_v2,
    "phenom": fetch_phenom, "ibm": fetch_ibm, "workable": fetch_workable, "smartrecruiters": fetch_smartrecruiters,
    "rippling": fetch_rippling, "gem": fetch_gem, "simplify": fetch_simplify,
}


def fetch_source(src, state):
    """Fetch one company. ats: auto tries Greenhouse → Ashby → Lever and remembers the hit."""
    ats = src.get("ats", "auto")
    if ats == "auto":
        known = state.setdefault("_detected_ats", {}).get(src["name"])
        order = [known] if known else ["greenhouse", "ashby", "lever"]
        last_err = None
        for candidate in order:
            try:
                jobs = FETCHERS[candidate](**src)
                state["_detected_ats"][src["name"]] = candidate
                return jobs, candidate
            except Exception as e:  # noqa: BLE001
                last_err = e
        raise RuntimeError(f"not found on Greenhouse/Ashby/Lever as '{src.get('slug')}' ({last_err})")
    return FETCHERS[ats](**src), ats


# ───────────────────────── filtering ─────────────────────────

def compile_filters(cfg):
    f = cfg.get("filters", {})
    rx = lambda words: re.compile("|".join(words), re.I) if words else None  # noqa: E731
    return {
        "include": rx(f.get("title_include", [])),
        "exclude": rx(f.get("title_exclude", [])),
        "location": rx(f.get("location_include", [])),
        "foreign": rx(f.get("location_exclude", [])),
        "priority": rx(cfg.get("priority_titles", [])),
        "boston": rx(cfg.get("boston_locations", [])),
    }


def in_usa(loc, flt):
    """True if any of the job's locations is in the US. 'Remote' counts only if no other country is named."""
    for part in re.split(r";|\||\s/\s|\n", loc):
        part = part.strip()
        if not part:
            continue
        if part.lower().strip(" .") in ("na", "n/a", "tbd", "various", "multiple", "multiple locations", "unspecified"):
            return True  # location not stated: let it through (same as a blank location)
        foreign = bool(flt["foreign"] and flt["foreign"].search(part))
        if foreign:
            continue
        if (flt["location"] and flt["location"].search(part)) or REMOTE.search(part):
            return True
    return False


def _title_ok(t, flt):
    if flt["include"] and not flt["include"].search(t):
        return False
    return not (flt["exclude"] and flt["exclude"].search(t))


def passes(job, flt):
    t, loc = job["title"], job.get("location") or ""
    if job.get("multi_role"):  # HN posts list several roles: keep the post if any one role fits
        if not any(_title_ok(part, flt) for part in re.split(r"\s*(?:/|,|;|\band\b|\bor\b)\s*", t) if part):
            return False
    elif not _title_ok(t, flt):
        return False
    if loc and not job.get("us") and not in_usa(loc, flt):
        return False
    return True


def age_hours(job):
    """How long ago the company posted this job, in hours (None if the source doesn't say)."""
    now = datetime.now(timezone.utc)
    if job.get("posted"):
        return max(0.0, (now - job["posted"]).total_seconds() / 3600)
    if job.get("posted_day"):  # date only: today counts as 0 h, yesterday as 24 h (US Pacific calendar)
        return max(0, (now.astimezone(US_PACIFIC).date() - job["posted_day"].date()).days) * 24.0
    m = re.search(r"posted (today|yesterday|(\d+)\+? days? ago)", job.get("posted_text") or "", re.I)  # Workday
    if m:
        word = m.group(1).lower()
        return 0.0 if word == "today" else 24.0 if word == "yesterday" else int(m.group(2)) * 24.0
    return None


def is_fresh(job, max_age_hours):
    age = age_hours(job)
    if age is None or not max_age_hours:
        return True  # unknown date: the job only just appeared on the board, so let it through
    limit = max(max_age_hours, 14 * 24) if job.get("date_is_created") else max_age_hours
    return age <= limit


def norm(s):
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


# ───────────────────────── notifications ─────────────────────────

def age_text(job):
    if job.get("posted_day") and not job.get("posted"):  # site publishes a date only
        age = age_hours(job)
        return "Today (just appeared)" if age == 0 else "Yesterday" if age == 24 else job["posted_day"].strftime("%b %d")
    if re.search(r"posted today", job.get("posted_text") or "", re.I):
        return "Today (just appeared)"
    if job.get("posted"):
        mins = int((datetime.now(timezone.utc) - job["posted"]).total_seconds() // 60)
        if mins < 0:
            return "just now"
        if mins < 60:
            return f"{mins} min ago"
        if mins < 1440:
            return f"{mins // 60} h ago"
        return job["posted"].strftime("%b %d")
    return job.get("posted_text") or "unknown"


def add_pay(job):
    """Fill job['pay'] from Greenhouse's pay-transparency data (one request, only for jobs we alert on)."""
    if job.get("pay") or not job.get("pay_lookup"):
        return
    try:
        d = requests.get(job["pay_lookup"], headers=HEADERS, timeout=TIMEOUT).json()
        for p in d.get("pay_input_ranges") or []:
            lo, hi, cur = p.get("min_cents", 0) // 100, p.get("max_cents", 0) // 100, p.get("currency_type", "USD")
            if lo or hi:
                sym = "$" if cur == "USD" else f"{cur} "
                job["pay"] = f"{sym}{lo // 1000}K – {sym}{hi // 1000}K" if lo >= 1000 else f"{sym}{lo:,} – {sym}{hi:,}"
                return
        for m in d.get("metadata") or []:  # some companies (e.g. Datadog) put it in a custom field
            if re.search(r"pay|salary|compensation", m.get("name", ""), re.I) and m.get("value"):
                v = m["value"]
                job["pay"] = (" – ".join(f"${int(float(x)):,}" for x in (v.get("min_value"), v.get("max_value")) if x)
                              if isinstance(v, dict) else str(v))[:100]
                return
    except Exception:  # noqa: BLE001  - pay is a nice-to-have, never block an alert on it
        pass


def resolve_date(job, src, ats):
    """Find a posting date for a job whose list entry had none (Workday detail API, or the job page's JSON-LD)."""
    try:
        if ats == "workday":
            d = requests.get(f"https://{src['host']}/wday/cxs/{src['tenant']}/{src['site']}{job['id']}",
                             headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT).json()
            info = d.get("jobPostingInfo") or {}
            job["posted_text"] = info.get("postedOn") or ""
            if info.get("startDate"):
                job["posted_day"] = _date_only(info["startDate"])
            if info.get("jobDescription"):
                job["desc"] = _strip_html(info["jobDescription"])
            return
        ua = HEADERS["User-Agent"] if ats == "rippling" else BROWSER_UA
        t = requests.get(job["url"], headers={"User-Agent": ua, "Accept": "text/html"}, timeout=TIMEOUT).text
        for block in re.findall(r'<script[^>]*application/ld\+json[^>]*>(.*?)</script>', t, re.S):
            try:
                d = json.loads(block)
            except ValueError:
                continue
            for x in d if isinstance(d, list) else [d]:
                if isinstance(x, dict) and x.get("datePosted"):
                    ts = _ts(x["datePosted"])
                    if ts and len(str(x["datePosted"])) > 10:
                        job["posted"] = ts
                    elif ts:
                        job["posted_day"] = _midnight(ts)
                    return
    except Exception as e:  # noqa: BLE001
        print(f"   (couldn't look up a date for {job.get('title', '')[:40]}: {str(e)[:50]})")


def fetch_description(job):
    """Best-effort full job description for one job we're about to alert on."""
    if job.get("desc"):
        return
    ats, src = job.get("_ats"), job.get("_src") or {}
    try:
        if ats == "greenhouse":
            d = requests.get(job["pay_lookup"], headers=HEADERS, timeout=TIMEOUT).json()
            job["desc"] = _strip_html(d.get("content", ""))
        elif ats == "eightfold":
            pid = job["url"].rstrip("/").rsplit("/", 1)[-1]
            d = requests.get(f"https://{src['host']}/api/pcsx/position_details",
                             params={"position_id": pid, "domain": src["domain"], "hl": "en"},
                             headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT).json()
            job["desc"] = _strip_html((d.get("data") or {}).get("jobDescription", ""))
        elif ats == "workday":
            d = requests.get(f"https://{src['host']}/wday/cxs/{src['tenant']}/{src['site']}{job['id']}",
                             headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT).json()
            job["desc"] = _strip_html((d.get("jobPostingInfo") or {}).get("jobDescription", ""))
        else:  # Apple, Adobe, DraftKings, job-board links: read the posting page itself
            t = requests.get(job["url"], headers={"User-Agent": BROWSER_UA, "Accept": "text/html"}, timeout=TIMEOUT).text
            m = re.search(r'__staticRouterHydrationData = JSON\.parse\((".*?")\);', t, re.S)  # Apple
            if m:
                found = []
                def walk(o):
                    if isinstance(o, dict):
                        for k, v in o.items():
                            if k in ("jobSummary", "description", "minimumQualifications", "preferredQualifications",
                                     "responsibilities", "educationAndExperience", "keyQualifications") \
                                    and isinstance(v, str) and len(v) > 40:
                                found.append(v)
                            else:
                                walk(v)
                    elif isinstance(o, list):
                        for v in o:
                            walk(v)
                walk(json.loads(json.loads(m.group(1))))
                job["desc"] = _strip_html("\n\n".join(found))
            else:
                for block in re.findall(r'<script[^>]*application/ld\+json[^>]*>(.*?)</script>', t, re.S):
                    try:
                        d = json.loads(block)
                    except ValueError:
                        continue
                    d = d[0] if isinstance(d, list) and d else d
                    if isinstance(d, dict) and d.get("description"):
                        job["desc"] = _strip_html(d["description"])
                        break
                else:
                    main = re.search(r"(?is)<main[^>]*>(.*)</main>", t)
                    job["desc"] = _strip_html(main.group(1) if main else t)[:20000]
    except Exception as e:  # noqa: BLE001  - a missing description must never block an alert
        print(f"   (no description for {job.get('company')}: {str(e)[:60]})")


# Skills/tools we look for in job descriptions. canonical name -> regex
TECH = {
    "Python": r"\bpython\b", "Java": r"\bjava\b(?!script)", "Go": r"\bgolang\b|\bgo\b(?= ?(?:,|/|and|or|\)|lang))",
    "C++": r"c\+\+", "C#": r"c#|\.net\b", ".NET": r"\.net\b|asp\.net", "TypeScript": r"typescript",
    "JavaScript": r"javascript|\bnode(?:\.?js)?\b", "Rust": r"\brust\b", "Kotlin": r"\bkotlin\b", "Swift": r"\bswift\b",
    "Scala": r"\bscala\b", "Ruby": r"\bruby\b|\brails\b", "SQL": r"\bsql\b", "React": r"\breact\b",
    "Spring": r"\bspring\b", "gRPC": r"\bgrpc\b", "REST APIs": r"\brest(?:ful)?\b", "GraphQL": r"graphql",
    "Microservices": r"micro-?services", "Distributed systems": r"distributed systems?",
    "Kafka": r"\bkafka\b", "Event-driven": r"event[- ]driven|message queues?|pub/?sub",
    "PostgreSQL": r"postgres", "MySQL": r"mysql", "MongoDB": r"mongo", "Redis": r"\bredis\b",
    "NoSQL": r"nosql|dynamodb|cassandra|cosmos", "BigQuery": r"bigquery", "Snowflake": r"\bsnowflake\b",
    "Databricks": r"databricks", "Spark": r"\bspark\b", "Airflow": r"airflow", "ETL / data pipelines": r"\betl\b|data pipelines?",
    "AWS": r"\baws\b|amazon web services", "Azure": r"\bazure\b", "GCP": r"\bgcp\b|google cloud",
    "Docker": r"docker|containers?\b", "Kubernetes": r"kubernetes|\bk8s\b|\baks\b|\beks\b|\bgke\b",
    "Terraform": r"terraform|infrastructure as code", "CI/CD": r"ci/cd|continuous (integration|delivery|deployment)",
    "Linux": r"\blinux\b|\bunix\b", "Git": r"\bgit\b", "Testing": r"unit test|integration test|test[- ]driven|\btdd\b",
    "Machine learning": r"machine learning|\bml\b", "LLMs": r"\bllms?\b|large language model|genai|generative ai",
    "PyTorch": r"pytorch", "TensorFlow": r"tensorflow", "MLOps": r"mlops|model deployment",
    "eBPF": r"ebpf", "Security": r"\bsecurity\b", "Observability": r"observability|monitoring|prometheus|grafana|datadog",
    "System design": r"system design|scalab", "Concurrency": r"concurren|multi-?thread",
}
TECH_RX = {k: re.compile(v, re.I) for k, v in TECH.items()}


def analyze(job, my_skills):
    """Adds match % / missing skills / required years from the job description."""
    desc = job.get("desc") or ""
    if not desc:
        return
    wanted = [k for k, rx in TECH_RX.items() if rx.search(desc)]
    if my_skills and len(wanted) >= 3:
        have = [k for k in wanted if k.lower() in my_skills]
        job["match"] = round(100 * len(have) / len(wanted))
        job["have_n"], job["want_n"] = len(have), len(wanted)
        job["missing"] = [k for k in wanted if k.lower() not in my_skills][:6]
    years = [int(a) for a in re.findall(r"(\d{1,2})\s*\+?\s*(?:(?:-|–|to)\s*\d{1,2}\s*)?\+?\s*years?(?:[^.\n]{0,60}?)experience",
                                           desc, re.I) if 0 < int(a) <= 15]
    if years:
        job["years"] = min(years)


# Jobs a non-citizen can't take. Checked against the full job description.
_CITIZEN = re.compile(
    r"(must|required to|need to|requires?)\s+(be\s+)?(a\s+)?(u\.?s\.?|united states)\s+citizen"
    r"|(u\.?s\.?|united states)\s+citizen(ship)?\s+(is\s+)?(required|only|mandatory)"
    r"|(only|exclusively)\s+(open\s+to\s+)?(u\.?s\.?|united states)\s+citizens"
    r"|requires?\s+(u\.?s\.?|united states)\s+citizenship|citizenship\s+is\s+(a\s+)?(required|requirement)", re.I)
_CLEARANCE = re.compile(r"(security|secret|top secret|ts/sci|\bsci|public trust|doe\s+[lq]\w*)\s+(security\s+)?"
                        r"clearance|\bts/sci\b|polygraph|clearance\s+is\s+required", re.I)
_US_PERSON = re.compile(r"u\.?s\.?\s+persons?\b|\bitar\b|export[- ]control", re.I)
_US_PERSON_RULE = re.compile(r"citizen|permanent resident|green card|u\.?s\.?\s+person", re.I)
_OPTIONAL = re.compile(r"benefici|preferred|a plus|\bplus\b|nice to have|not (necessary|required)|bonus|helpful|desired", re.I)
_NO_SPONSOR = re.compile(
    r"(not|unable to|cannot|can't|won't|will not|does not|do not|no)\s+(be\s+able\s+to\s+)?(currently\s+)?"
    r"(provide|offer|support|sponsor)\w*\s+(\w+\s+){0,3}?(visa|immigration|sponsorship|h-?1b|work authori)"
    r"|sponsorship\s+(is\s+)?(not\s+available|unavailable)|without\s+(the\s+need\s+for\s+)?(current\s+or\s+future\s+)?"
    r"(employer\s+|visa\s+)?sponsorship|\bno\s+(visa\s+)?sponsorship", re.I)


def _window(text, m, n=160):
    return text[max(0, m.start() - n): m.end() + n]


def work_auth_check(job, block_us_person=True):
    """Sets job['citizen_only'] (drop it) and job['no_sponsor'] (warn) from the description."""
    desc = job.get("desc") or ""
    reason = "U.S. citizens only" if job.get("citizen_only") else ""
    if not reason and _CITIZEN.search(desc):
        reason = "U.S. citizens only"
    if not reason:
        for m in _CLEARANCE.finditer(desc):  # "clearance is beneficial / not necessary" doesn't count
            if not _OPTIONAL.search(_window(desc, m, 120)):
                reason = "security clearance required"
                break
    if not reason and block_us_person:
        for m in _US_PERSON.finditer(desc):  # export-control (ITAR/EAR) jobs: citizens + green card holders only
            if _US_PERSON_RULE.search(_window(desc, m, 300)):
                reason = "U.S. person only (export control)"
                break
    job["citizen_only"] = reason
    job["no_sponsor"] = bool(_NO_SPONSOR.search(desc))


def is_hot(job):
    age = age_hours(job)
    return age is not None and age < 1 and job.get("posted") is not None


def discord_send(webhook, job, section, mention=False):
    fields = [
        {"name": "📍 Location", "value": (job.get("location") or "—")[:1000], "inline": True},
        {"name": "🕒 Posted", "value": age_text(job), "inline": True},
    ]
    if job.get("pay"):
        fields.append({"name": "💰 Pay", "value": job["pay"][:200], "inline": True})
    if job.get("missing"):
        fields.append({"name": "🧰 Skills you don't list", "value": ", ".join(job["missing"])[:1000], "inline": True})
    if job.get("years"):
        fields.append({"name": "📅 Experience", "value": f"{job['years']}+ years", "inline": True})
    if job.get("no_sponsor"):
        fields.append({"name": "🛂 Visa", "value": "⚠️ Says no visa sponsorship", "inline": True})
    fields.append({"name": "🔗 Source", "value": job["source_label"], "inline": True})
    embed = {
        "title": (("🔥 " if is_hot(job) else "") + job["title"])[:250],
        "url": job["url"],
        "color": COLORS.get(section, 0x888888),
        "author": {"name": f"{job['company']}  •  {SECTION_NAMES.get(section, section)}"},
        "fields": fields,
        "footer": {"text": "Apply fast 🏃"},
    }
    payload = {"embeds": [embed]}
    buttons = [{"type": 2, "style": 5, "label": "Apply", "emoji": {"name": "🚀"}, "url": job["url"][:512]}]
    payload["components"] = [{"type": 1, "components": buttons}]
    webhook = webhook + ("&" if "?" in webhook else "?") + "with_components=true"
    if mention:  # early-career roles: @everyone forces a phone notification even in a muted channel
        payload["content"] = "@everyone 🎓 Early-career role"
        payload["allowed_mentions"] = {"parse": ["everyone"]}
    for _ in range(4):
        r = requests.post(webhook, json=payload, timeout=TIMEOUT)
        if r.status_code == 429:  # Discord rate limit
            time.sleep(float(r.json().get("retry_after", 2)) + 0.25)
            continue
        r.raise_for_status()
        return
    raise RuntimeError("Discord kept rate-limiting")


def telegram_send(token, chat_id, job, section):
    text = (f"<b>{SECTION_NAMES.get(section, section)}</b>\n"
            f"<b>{job['company']}</b>: {job['title']}\n"
            f"📍 {job.get('location') or '—'}   🕒 {age_text(job)}\n"
            f"<a href=\"{job['url']}\">Apply →</a>")
    requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                  json={"chat_id": chat_id, "text": text, "parse_mode": "HTML",
                        "disable_web_page_preview": True}, timeout=TIMEOUT).raise_for_status()


def notify(job, sections, mention=False):
    """Send to every section's channel. Returns False if any send failed (the job is then retried next run)."""
    ok, delivered = True, False
    tg_token, tg_chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    for i, section in enumerate(sections):
        hook = os.getenv(f"DISCORD_WEBHOOK_{section.upper()}") or os.getenv("DISCORD_WEBHOOK_DEFAULT")
        try:
            if hook:
                discord_send(hook, job, section, mention=mention and i == 0)  # ping once, not per channel
                delivered = True
            elif i == 0:
                print(f"  ! no webhook configured for {section}")
            if tg_token and tg_chat:
                telegram_send(tg_token, tg_chat, job, section)
                delivered = True
        except Exception as e:  # noqa: BLE001
            ok = False
            print(f"  ! notify failed ({section}): {str(e).split(' for url')[0]}")
        time.sleep(0.4)
    return ok and delivered  # nothing delivered (e.g. missing webhook) → not marked seen, retried later


def send_notice(text):
    """One-off status message (e.g. a company's site failing) to the reports channel."""
    hook = os.getenv("DISCORD_WEBHOOK_SUMMARY") or os.getenv("DISCORD_WEBHOOK_DEFAULT")
    if hook:
        try:
            requests.post(hook, json={"content": text[:1900]}, timeout=TIMEOUT).raise_for_status()
        except Exception as e:  # noqa: BLE001
            print(f"  ! notice failed: {str(e).split(' for url')[0]}")


def send_reminder(cfg, label):
    """Daily nudge with direct links to career pages the bot doesn't read (Google, Meta, Tesla, LinkedIn...)."""
    hook = os.getenv("DISCORD_WEBHOOK_REMINDERS")
    groups = cfg.get("daily_check_links") or {}
    if not hook or not groups:
        print("  (no reminders webhook or links configured)")
        return False
    def line(x):
        links = x.get("links") or {"Open": x.get("url")}
        return f"**{x['name']}**: " + " · ".join(f"[{label}]({url})" for label, url in links.items() if url)
    fields = [{"name": g, "value": "\n".join(line(x) for x in items)[:1024], "inline": False}
              for g, items in groups.items()]
    embed = {"title": f"👀 {label} check: open these and look for jobs posted today",
             "description": "These sites can't be checked automatically. Takes ~5 minutes; newest jobs first where possible.",
             "color": 0x0EA5E9, "fields": fields[:25]}
    requests.post(hook, json={"embeds": [embed]}, timeout=TIMEOUT).raise_for_status()
    print("  👀 reminder sent")
    return True


def send_weekly(wk):
    hook = (os.getenv("DISCORD_WEBHOOK_SUMMARY") or os.getenv("DISCORD_WEBHOOK_DEFAULT")
            or os.getenv("DISCORD_WEBHOOK_AGGREGATOR"))
    if not hook:
        return
    total = sum(wk["alerts"].values())
    lines = [f"**{total} new job{'s' if total != 1 else ''}** this week"]
    if total:
        lines.append(" · ".join(f"{SECTION_NAMES[k]} {v}" for k, v in wk["sections"].items() if k in SECTION_NAMES))
        top = sorted(wk["alerts"].items(), key=lambda kv: -kv[1])[:8]
        lines.append("**Most hiring:** " + ", ".join(f"{c} {n}" for c, n in top))
    if wk.get("skill_jobs", 0) >= 10:
        mine = {x.strip().lower() for x in os.getenv("RESUME_SKILLS", "").split(",") if x.strip()}
        n = wk["skill_jobs"]
        top = sorted(wk["skills"].items(), key=lambda kv: -kv[1])[:10]
        lines.append(f"\n**Most-asked skills** (from {n} new matching jobs):")
        lines.append("  ".join(f"{'✓' if k.lower() in mine else '✗'} {k} {100 * v // n}%" for k, v in top))
    pt = wk.get("_post_times") or {}
    total = sum(sum(v["d"]) for v in pt.values())
    if total >= 30:
        days = [sum(v["d"][i] for v in pt.values()) for i in range(7)]
        hours = [sum(v["h"][i] for v in pt.values()) for i in range(24)]
        names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
        top_days = sorted(range(7), key=lambda i: -days[i])[:3]
        blocks = {"6–9am": range(6, 9), "9am–12pm": range(9, 12), "12–3pm": range(12, 15),
                  "3–6pm": range(15, 18), "6–9pm": range(18, 21), "9pm–6am": list(range(21, 24)) + list(range(0, 6))}
        top_blocks = sorted(blocks, key=lambda b: -sum(hours[h] for h in blocks[b]))[:2]
        lines.append(f"\n**⏰ When jobs get posted** ({total} postings tracked, Boston time):")
        lines.append(f"Busiest days: {', '.join(f'{names[i]} {100 * days[i] // total}%' for i in top_days)} · "
                     f"busiest times: {', '.join(top_blocks)}")
        busy = sorted(pt.items(), key=lambda kv: -sum(kv[1]["d"]))[:6]
        per = []
        for co, v in busy:
            if sum(v["d"]) >= 5:
                d = names[max(range(7), key=lambda i: v["d"][i])]
                b = max(blocks, key=lambda k: sum(v["h"][h] for h in blocks[k]))
                per.append(f"{co}: {d}, {b}")
        if per:
            lines.append("Peak times: " + " · ".join(per))
    if wk["best"]:
        lines.append("\n**Top picks for your skills:**")
        lines += [f"• [{c}: {t}]({u})" for m, c, t, u in wk["best"][:5]]
    embed = {"title": f"🗓️ Weekly report · week of {wk['start']}", "description": "\n".join(lines)[:4000],
             "color": 0x8B5CF6}
    requests.post(hook, json={"embeds": [embed]}, timeout=TIMEOUT).raise_for_status()
    print("  🗓️ weekly report sent")


def send_summary(st):
    hook = (os.getenv("DISCORD_WEBHOOK_SUMMARY") or os.getenv("DISCORD_WEBHOOK_DEFAULT")
            or os.getenv("DISCORD_WEBHOOK_AGGREGATOR"))
    if not hook:
        print("  (no webhook for the daily summary)")
        return
    total = sum(st["alerts"].values())
    day = datetime.strptime(st["date"], "%Y-%m-%d").strftime("%a %b %d")
    lines = []
    if total:
        lines.append(f"**{total} new job{'s' if total != 1 else ''}** sent to you today")
        lines.append(" · ".join(f"{SECTION_NAMES[k]} {v}" for k, v in st["sections"].items() if k in SECTION_NAMES))
        top = sorted(st["alerts"].items(), key=lambda kv: -kv[1])[:10]
        lines.append("**By company:** " + ", ".join(f"{c} {n}" for c, n in top))
    else:
        lines.append("**No new matching jobs today.** The bot is running fine; companies just didn't post any.")
    lines.append(f"\nChecked **{st.get('companies', 0)} companies** ({st.get('scanned', 0):,} open postings) "
                 f"· {st['runs']} checks today")
    if st["errors"]:
        bad = [n for n, c in st["errors"].items() if c >= max(1, st["runs"] // 2)]
        if bad:
            lines.append("⚠️ Couldn't reach today: " + ", ".join(sorted(bad)))
    embed = {"title": f"📊 Daily report · {day}", "description": "\n".join(lines)[:4000], "color": 0xF59E0B}
    requests.post(hook, json={"embeds": [embed]}, timeout=TIMEOUT).raise_for_status()
    print("  📊 daily summary sent")


# ───────────────────────── main ─────────────────────────

def ping():
    """Send one test alert to every configured Discord channel (run via the Actions 'ping' option)."""
    failed = 0
    for section in COLORS:
        hook = os.getenv(f"DISCORD_WEBHOOK_{section.upper()}")
        if not hook:
            print(f"- {section:<11} no webhook secret set")
            continue
        test = {"company": "Job Sniper", "title": f"✅ Test alert: {SECTION_NAMES[section]} channel is connected",
                "url": "https://github.com", "location": "Your phone", "posted": datetime.now(timezone.utc),
                "source_label": "Test"}
        try:
            discord_send(hook, test, section)
            print(f"✓ {section:<11} sent")
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"✗ {section:<11} FAILED: {str(e).split(' for url')[0]}")  # never print the webhook URL
    sys.exit(1 if failed else 0)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "--ping":
        return ping()
    cfg = yaml.safe_load(open(CONFIG_PATH))
    flt = compile_filters(cfg)
    max_age = cfg.get("max_age_hours", 1)
    late_age = cfg.get("late_max_age_hours", 3)  # official jobs 1-3h old go to the "late" channel
    max_age_lists = cfg.get("job_list_max_age_hours", 12)
    state = json.load(open(STATE_PATH)) if os.path.exists(STATE_PATH) else {}

    # GitHub runs skip "runner: home" companies (their sites block GitHub's servers); the Mac runner
    # (RUNNER=home) checks only those.
    runner = os.getenv("RUNNER", "github")
    sources = []
    for category, companies in cfg.get("companies", {}).items():
        for c in companies or []:
            if c.get("runner", "github") == runner:
                sources.append({**c, "category": category})
    aggregators = [{"ats": "simplify", **a, "category": "aggregator"} for a in cfg.get("aggregators", [])]
    if runner != "github":
        aggregators = []

    # Auto-discovered startups: boards linked from HN "Who is hiring?" posts (refreshed once a day).
    if cfg.get("auto_discover_startups", True) and mode != "--test" and runner == "github":
        today = datetime.now(LOCAL_TZ).strftime("%Y-%m-%d")
        if state.get("_hn_boards_day") != today:
            try:
                state["_hn_boards"] = discover_hn_boards()
                state["_hn_boards_day"] = today
                print(f"  🔎 HN discovery: {len(state['_hn_boards'])} startup job boards")
            except Exception as e:  # noqa: BLE001
                print(f"  ! HN discovery failed: {str(e)[:80]}")
        known = {(s.get("ats"), str(s.get("slug", "")).lower()) for s in sources}
        for ats, slug, company in state.get("_hn_boards", []):
            if (ats, slug.lower()) not in known:
                sources.append({"name": f"{company} (via HN)", "ats": ats, "slug": slug,
                                "category": "startup", "quiet": True})

    def run(src):
        try:
            jobs, ats = fetch_source(src, state)
            return src, jobs, ats, None
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            if "Expecting value" in msg or "JSONDecodeError" in type(e).__name__:
                e = RuntimeError("the job site returned a web page instead of job data (usually an outage on their side)")
            elif msg.startswith(("502", "503", "504")) or " 503 " in msg or "Service Unavailable" in msg:
                e = RuntimeError(f"the job site is down right now ({msg.split(' for url')[0]})")
            return src, [], None, e

    # 1) Official company sites first, in parallel
    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(run, sources))
    # 2) Aggregators after, so they can be deduped against company hits
    agg = [run(a) for a in aggregators]
    # Job lists date a job by when *they* added it, so an old job re-added today looks brand new.
    # Use the earliest date any list has for the same company + title (closed listings included).
    earliest = {}
    for _, jobs, _, err in agg:
        for j in jobs if not err else []:
            d = j.get("posted") or j.get("posted_day")
            k = norm(j.get("company")) + norm(j["title"])
            if d and (k not in earliest or d < earliest[k]):
                earliest[k] = d
    for i, (src, jobs, ats, err) in enumerate(agg):
        for j in jobs:
            e = earliest.get(norm(j.get("company")) + norm(j["title"]))
            if e and e < (j.get("posted") or j.get("posted_day") or e):
                j["posted"], j["posted_day"] = e, None
        agg[i] = (src, [j for j in jobs if not j.get("closed")], ats, err)
    results += agg

    caught = set()  # norm(company)+norm(title) caught from official sites this run or earlier
    for key in state.get("_caught", []):
        caught.add(key)

    total_new, errors, failed_names = 0, [], []
    skill_pool = {}  # new matching jobs this run → "most-asked skills" in the weekly report
    deferred = set()  # (key, job id) held back by the per-company burst cap; sent on later runs
    all_alerts, pending, scanned, ok_sources = [], [], 0, 0
    for src, jobs, ats, err in results:
        name = src["name"]
        if err:
            if src.get("quiet"):
                continue  # auto-discovered board that's gone or renamed: ignore silently
            errors.append(f"{name}: {err}")
            failed_names.append(name)
            print(f"✗ {name:<22} ERROR {str(err)[:90]}")
            continue
        relevant = [j for j in jobs if passes(j, flt)]
        for j in relevant:
            j["_src"], j["_ats"] = src, ats
        ok_sources += src["category"] != "aggregator"
        scanned += len(jobs)
        print(f"✓ {name:<22} {ats:<10} {len(jobs):>5} jobs, {len(relevant):>4} match filters")
        if mode == "--test":
            continue

        key = f"{src['category']}:{name}"
        # If how we read this company changed (deeper pages, filters, different site), jobs we never saw
        # before become visible. Treat that like a first run: remember them silently instead of alerting.
        fp = json.dumps({k: v for k, v in sorted(src.items()) if not k.startswith("_")}, sort_keys=True, default=str)
        fp_store = state.setdefault("_source_cfg", {})
        changed = key in state and fp_store.get(key) not in (None, fp)
        fp_store[key] = fp
        first_run = key not in state or changed
        if changed:
            print(f"   ↳ settings for {name} changed: re-learning its current jobs silently")
        seen = set(state.get(key, []))
        new = [j for j in relevant if j["id"] not in seen]
        if not first_run:
            skill_pool.update({(name, j["id"]): j for j in new if j.get("desc")})
            if src["category"] != "aggregator":
                pt = state.setdefault("_post_times", {}).setdefault(name, {"d": [0] * 7, "h": [0] * 24})
                for j in new:
                    if j.get("posted") and (age_hours(j) or 99) <= 3:  # exact, genuinely new posting
                        t = j["posted"].astimezone(LOCAL_TZ)
                        pt["d"][t.weekday()] += 1
                        pt["h"][t.hour] += 1

        # Jobs without a posting date: look the date up on the job's own page. If there's still no date,
        # only trust "never seen before" when the site gives its complete job list.
        undated_new = [j for j in new if age_hours(j) is None]
        full_list = ats in FULL_LIST_ATS or src.get("full_list")
        if not first_run and undated_new:
            if len(undated_new) > cfg.get("undated_burst_limit", 5):
                print(f"   ↳ {len(undated_new)} undated jobs appeared at once: remembering silently (likely older jobs)")
                for j in undated_new:
                    j["_no_alert"] = True
            else:
                for j in undated_new:
                    resolve_date(j, src, ats)
                    if age_hours(j) is None and not full_list:
                        j["_no_alert"] = True  # can't prove it's new → never alert

        # Workday often shows only "3 Locations": read the real locations before deciding it's in the US.
        if not first_run and ats == "workday":
            for j in new:
                if re.fullmatch(r"\s*\d+\s+locations\s*", j.get("location") or "", re.I):
                    try:
                        d = requests.get(f"https://{src['host']}/wday/cxs/{src['tenant']}/{src['site']}{j['id']}",
                                         headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT).json()
                        info = d.get("jobPostingInfo") or {}
                        locs = [info.get("location") or ""] + list(info.get("additionalLocations") or [])
                        j["location"] = "; ".join(x for x in locs if x) or j["location"]
                        if info.get("postedOn"):
                            j["posted_text"] = info["postedOn"]
                    except Exception as e:  # noqa: BLE001
                        print(f"   (couldn't read locations for {j['title'][:40]}: {str(e)[:50]})")
                    if not in_usa(j["location"], flt):
                        j["_no_alert"] = True  # all real locations are outside the US

        alerts, stale = [], 0
        for j in new:
            if j.get("_no_alert"):
                stale += 1
                continue
            limit = src.get("max_age_hours") or (max_age_lists if src["category"] == "aggregator" else max_age)
            late = False
            if not is_fresh(j, limit):
                if src["category"] != "aggregator" and late_age and is_fresh(j, late_age):
                    late = True  # 1-3h old (e.g. caught up after an outage): goes to the "late" channel
                else:
                    stale += 1  # newly visible but posted long ago (repost, reshuffle, slow aggregator)
                    continue
            j.setdefault("company", name)
            j["source_label"] = "Official site" if src["category"] != "aggregator" else name
            ck = norm(j["company"]) + norm(j["title"])
            if src["category"] == "aggregator" and ck in caught:
                continue  # already caught from the company itself - skip the slow copy
            if src["category"] != "aggregator":
                caught.add(ck)
            sections = [src.get("channel") or src["category"]]
            if src["category"] != "boston" and flt["boston"] and flt["boston"].search(j.get("location") or ""):
                sections.append("boston")
            if late:
                sections = ["late"]
            alerts.append((j, sections))

        if stale and not first_run:
            print(f"   ↳ ignored {stale} job(s) that appeared now but weren't posted recently")
        if first_run:
            print(f"   ↳ first run for {name}: remembered {len(relevant)} existing jobs silently")
        elif len(alerts) > MAX_ALERTS_PER_SOURCE:
            print(f"   ↳ {len(alerts)} new at once: sending {MAX_ALERTS_PER_SOURCE} now, the rest on the next runs")
            deferred.update((key, j["id"]) for j, _ in alerts[MAX_ALERTS_PER_SOURCE:])  # not marked seen → retried
            alerts = alerts[:MAX_ALERTS_PER_SOURCE]

        if not first_run and src.get("alert", True):
            all_alerts += [(j, sections, key) for j, sections in alerts]

        keep = relevant if src["category"] == "aggregator" else jobs  # keep the big feed's state small
        pending.append((key, seen, {j["id"] for j in keep}, ats))

    # Oldest first, freshest last: the newest message in each channel is always the freshest job.
    merged = []
    for j, secs, key in all_alerts:
        # Merge only true duplicates: the same job listed once per location (same title, posted within
        # 10 minutes) or job-list copies. Two openings with the same title on different teams stay separate.
        tgt = None
        for m in merged:
            mj = m[0]
            if norm(mj["company"]) + norm(mj["title"]) != norm(j["company"]) + norm(j["title"]):
                continue
            same_time = (mj.get("posted") and j.get("posted")
                         and abs((mj["posted"] - j["posted"]).total_seconds()) <= 600)
            if same_time or (key.startswith("aggregator:") and m[2].startswith("aggregator:")):
                tgt = m
                break
        if tgt is None:
            merged.append((j, secs, key))
        elif j.get("location") and j["location"] not in (tgt[0].get("location") or ""):
            tgt[0]["location"] = f"{tgt[0].get('location') or ''}; {j['location']}".strip("; ")
    all_alerts = merged
    all_alerts.sort(key=lambda a: -(age_hours(a[0]) or 0))
    failed, sent = set(), []
    my_skills = {x.strip().lower() for x in os.getenv("RESUME_SKILLS", "").split(",") if x.strip()}
    if mode != "--test" and all_alerts:
        def prep(a):
            j = a[0]
            j["_section"] = a[1][0]
            fetch_description(j)
            add_pay(j)
            analyze(j, my_skills)
            work_auth_check(j, cfg.get("block_us_person_only", True))
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(prep, all_alerts))
        max_years = cfg.get("max_years_required", 4)
        for j, _, _ in all_alerts:
            if not j.get("citizen_only") and max_years and (j.get("years") or 0) > max_years:
                j["citizen_only"] = f"asks for {j['years']}+ years"  # reuse the skip path below
        blocked = [a for a in all_alerts if a[0].get("citizen_only")]
        for j, _, _ in blocked:  # still marked as seen, so they never come back
            print(f"   ⛔ skipped {j['company']}: {j['title']} ({j['citizen_only']})")
        all_alerts = [a for a in all_alerts if not a[0].get("citizen_only")]
    if mode != "--test":
        for j, sections, key in all_alerts:
            total_new += 1
            mention = bool(flt["priority"] and flt["priority"].search(j["title"]))
            print(f"   🆕 [{'/'.join(sections)}] {j['company']}: {j['title']} ({age_text(j)})"
                  f"{'  💰 ' + j['pay'] if j.get('pay') else ''}"
                  f"{'  🧰 missing ' + ', '.join(j['missing']) if j.get('missing') else ''}"
                  f"{'  📅 ' + str(j['years']) + '+ yrs' if j.get('years') else ''}{'  🎓' if mention else ''}")
            if mode == "--dry-run":
                continue
            if notify(j, sections, mention):
                sent.append((j, sections))
            else:
                failed.add((key, j["id"]))  # not marked seen, so the next run tries again
        for key, seen, ids, ats in pending:
            ids = {i for i in ids if (key, i) not in failed and (key, i) not in deferred}
            # Boards that always return their full job list can forget closed jobs (keeps state small).
            # Newest-only sources (Workday, Eightfold, Amazon, Avature...) keep history so old jobs can't look new.
            state[key] = sorted(ids if ats in FULL_LIST_ATS else seen | ids)

    if mode == "--test":
        print(f"\n{len(errors)} source(s) failed." if errors else "\nAll sources OK.")
        return
    if mode != "--dry-run":
        streak = state.setdefault("_fail_streak", {})
        alert_after = cfg.get("failure_alert_runs", 12)  # 12 runs × 5 min ≈ 1 hour
        failing = {e.split(":", 1)[0]: e.split(":", 1)[1].strip() for e in errors}
        for nm in list(streak):
            if nm not in failing:
                if streak.pop(nm) >= alert_after:
                    send_notice(f"✅ **{nm}** is reachable again; alerts from it have resumed.")
        for nm, why in failing.items():
            streak[nm] = streak.get(nm, 0) + 1
            if streak[nm] == alert_after:
                send_notice(f"⚠️ **{nm}**'s job site has failed for about an hour ({why[:120]}). "
                            "New jobs there may be delayed until it recovers.")
    if mode != "--dry-run" and runner != "github":
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        with open(STATE_PATH, "w") as f:  # Mac runner: just save what it has seen; reports come from GitHub
            json.dump(state, f, indent=0, sort_keys=True)
    elif mode != "--dry-run":
        # daily report: counts reset at midnight Boston time, sent once after daily_summary_hour
        now_local = datetime.now(LOCAL_TZ)
        # "check these yourself" reminders, once per configured hour (Boston time)
        rem = state.get("_reminders") or {}
        today_key = now_local.strftime("%Y-%m-%d")
        if rem.get("date") != today_key:
            rem = {"date": today_key, "sent": []}
        due_hours = [h for h in cfg.get("reminder_hours", []) if now_local.hour >= h and h not in rem["sent"]]
        if due_hours or mode == "--remind":
            latest = max(due_hours) if due_hours else now_local.hour
            label = "Test" if mode == "--remind" and not due_hours else ("Morning" if latest < 12 else "Afternoon")
            try:
                if send_reminder(cfg, label):
                    rem["sent"] += due_hours  # one reminder covers any missed earlier slot today
            except Exception as e:  # noqa: BLE001
                print(f"  ! reminder failed: {str(e).split(' for url')[0]}")
        for sp in cfg.get("special_reminders", []):
            tag = f"special:{sp.get('weekday')}:{sp.get('hour')}"
            if now_local.weekday() == sp.get("weekday") and now_local.hour >= sp.get("hour", 0) \
                    and tag not in rem["sent"]:
                hook = os.getenv("DISCORD_WEBHOOK_REMINDERS")
                if hook:
                    try:
                        body = " · ".join(f"[{k}]({u})" for k, u in (sp.get("links") or {}).items())
                        requests.post(hook, json={"embeds": [{"title": f"⚡ {sp.get('title', 'Reminder')}",
                                                              "description": body[:4000], "color": 0xEF4444}]},
                                      timeout=TIMEOUT).raise_for_status()
                        rem["sent"].append(tag)
                        print(f"  ⚡ special reminder sent: {sp.get('title', '')[:50]}")
                    except Exception as e:  # noqa: BLE001
                        print(f"  ! special reminder failed: {str(e).split(' for url')[0]}")
        state["_reminders"] = rem
        st = state.get("_stats") or {}
        if st.get("date") != now_local.strftime("%Y-%m-%d"):
            st = {"date": now_local.strftime("%Y-%m-%d"), "runs": 0, "alerts": {}, "sections": {}, "errors": {}}
        st["runs"] += 1
        st["companies"], st["scanned"] = ok_sources, scanned
        for j, sections in sent:
            st["alerts"][j["company"]] = st["alerts"].get(j["company"], 0) + 1
            st["sections"][sections[0]] = st["sections"].get(sections[0], 0) + 1
        for n in failed_names:
            st["errors"][n] = st["errors"].get(n, 0) + 1
        due = now_local.hour >= cfg.get("daily_summary_hour", 21) and not st.get("sent")
        if mode == "--summary" or due:
            try:
                send_summary(st)
                st["sent"] = st.get("sent") or due
            except Exception as e:  # noqa: BLE001
                print(f"  ! daily summary failed: {str(e).split(' for url')[0]}")
        state["_stats"] = st

        # weekly report: counts per ISO week (Mon-Sun), sent once on Sunday after weekly_report_hour
        wk_id = now_local.strftime("%G-W%V")
        wk = state.get("_week") or {}
        if wk.get("week") != wk_id:
            wk = {"week": wk_id, "start": (now_local - timedelta(days=now_local.weekday())).strftime("%b %d"),
                  "alerts": {}, "sections": {}, "best": []}
        for j, _, _ in all_alerts:
            if j.get("desc"):
                skill_pool[(j["company"], j["id"])] = j
        sk = wk.setdefault("skills", {})
        counted = set(wk.get("counted", []))
        for (src_name, jid), j in skill_pool.items():
            tag = f"{norm(src_name)[:14]}:{str(jid)[-24:]}"
            if tag in counted:
                continue  # each job counts once per week, even if it shows up again
            counted.add(tag)
            wk["skill_jobs"] = wk.get("skill_jobs", 0) + 1
            for k, rx in TECH_RX.items():
                if rx.search(j["desc"]):
                    sk[k] = sk.get(k, 0) + 1
        for j, sections in sent:
            wk["alerts"][j["company"]] = wk["alerts"].get(j["company"], 0) + 1
            wk["sections"][sections[0]] = wk["sections"].get(sections[0], 0) + 1
            if j.get("match") is not None:
                wk["best"].append([j["match"], j["company"], j["title"][:80], j["url"][:300]])
        wk["best"] = sorted(wk["best"], key=lambda b: -b[0])[:10]
        wk["counted"] = sorted(counted)
        due = (now_local.weekday() == 6 and now_local.hour >= cfg.get("weekly_report_hour", 18)
               and not wk.get("sent"))
        if mode == "--weekly" or due:
            try:
                send_weekly({**wk, "_post_times": state.get("_post_times", {})})
                wk["sent"] = wk.get("sent") or due
            except Exception as e:  # noqa: BLE001
                print(f"  ! weekly report failed: {str(e)[:80]}")
        state["_week"] = wk
        state["_caught"] = sorted(caught)[-20000:]
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        with open(STATE_PATH, "w") as f:
            json.dump(state, f, indent=0, sort_keys=True)
    print(f"\nDone: {total_new} new job(s), {len(errors)} source error(s).")


if __name__ == "__main__":
    main()
