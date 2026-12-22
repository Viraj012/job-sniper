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
"""
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(ROOT, "companies.yaml")
STATE_PATH = os.path.join(ROOT, "state", "seen.json")
HEADERS = {"User-Agent": "Mozilla/5.0 (personal job alert bot)"}
TIMEOUT = 25
MAX_ALERTS_PER_SOURCE = 25  # protects you from a 300-message spam storm if a board reshuffles IDs

COLORS = {"big_tech": 0x4285F4, "startup": 0x22C55E, "boston": 0xC8102E, "aggregator": 0x9CA3AF}
SECTION_NAMES = {"big_tech": "🏢 Big Tech", "startup": "🚀 Startups", "boston": "🦞 Boston", "aggregator": "📰 Job Boards"}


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
    } for j in data]


def fetch_ashby(slug, **_):
    r = requests.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}", headers=HEADERS, timeout=TIMEOUT)
    r.raise_for_status()
    return [{
        "id": j["id"],
        "title": j["title"],
        "location": j.get("location", ""),
        "url": j.get("jobUrl") or f"https://jobs.ashbyhq.com/{slug}/{j['id']}",
        "posted": _ts(j.get("publishedAt")),
    } for j in r.json().get("jobs", []) if j.get("isListed", True)]


def fetch_workday(host, tenant, site, pages=3, **_):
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


def fetch_eightfold(host, domain, pages=6, **_):
    """Eightfold career sites (e.g. jobs.nvidia.com). Newest first, 10 per page."""
    jobs = {}
    for page in range(pages):
        r = requests.get(
            f"https://{host}/api/pcsx/search",
            params={"domain": domain, "query": "", "location": "", "start": page * 10, "sort_by": "timestamp"},
            headers={**HEADERS, "Accept": "application/json"}, timeout=TIMEOUT,
        )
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
                "posted": None,  # postedTs is only a date, so show it as text
                "posted_day": posted,
                "posted_text": posted.strftime("%b %d") if posted else "",
            }
        if len(positions) < 10:
            break
    return list(jobs.values())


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
            }
    return list(jobs.values())


def fetch_simplify(url, **_):
    r = requests.get(url, headers=HEADERS, timeout=60)
    r.raise_for_status()
    return [{
        "id": j["id"],
        "title": j["title"],
        "company": j.get("company_name", "?"),
        "location": ", ".join(j.get("locations") or []),
        "url": j["url"],
        "posted": _ts(j.get("date_posted")),
    } for j in r.json() if j.get("active") and j.get("is_visible", True)]


FETCHERS = {
    "greenhouse": fetch_greenhouse, "lever": fetch_lever, "ashby": fetch_ashby,
    "workday": fetch_workday, "eightfold": fetch_eightfold, "amazon": fetch_amazon, "simplify": fetch_simplify,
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
        "boston": rx(cfg.get("boston_locations", [])),
    }


def passes(job, flt):
    t, loc = job["title"], job.get("location") or ""
    if flt["include"] and not flt["include"].search(t):
        return False
    if flt["exclude"] and flt["exclude"].search(t):
        return False
    if flt["location"] and loc and not flt["location"].search(loc):
        return False
    return True


def age_hours(job):
    """How long ago the company posted this job, in hours (None if the source doesn't say)."""
    now = datetime.now(timezone.utc)
    if job.get("posted"):
        return max(0.0, (now - job["posted"]).total_seconds() / 3600)
    if job.get("posted_day"):  # date only: same day counts as 0 h, yesterday as 24 h, ...
        return max(0, (now.date() - job["posted_day"].date()).days) * 24.0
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


def discord_send(webhook, job, section):
    embed = {
        "title": job["title"][:250],
        "url": job["url"],
        "color": COLORS.get(section, 0x888888),
        "author": {"name": f"{job['company']}  •  {SECTION_NAMES.get(section, section)}"},
        "fields": [
            {"name": "📍 Location", "value": (job.get("location") or "—")[:1000], "inline": True},
            {"name": "🕒 Posted", "value": age_text(job), "inline": True},
            {"name": "🔗 Source", "value": job["source_label"], "inline": True},
        ],
        "footer": {"text": "Apply fast 🏃"},
    }
    for _ in range(3):
        r = requests.post(webhook, json={"embeds": [embed]}, timeout=TIMEOUT)
        if r.status_code == 429:  # Discord rate limit
            time.sleep(float(r.json().get("retry_after", 2)) + 0.25)
            continue
        r.raise_for_status()
        return


def telegram_send(token, chat_id, job, section):
    text = (f"<b>{SECTION_NAMES.get(section, section)}</b>\n"
            f"<b>{job['company']}</b>: {job['title']}\n"
            f"📍 {job.get('location') or '—'}   🕒 {age_text(job)}\n"
            f"<a href=\"{job['url']}\">Apply →</a>")
    requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                  json={"chat_id": chat_id, "text": text, "parse_mode": "HTML",
                        "disable_web_page_preview": True}, timeout=TIMEOUT).raise_for_status()


def notify(job, sections):
    tg_token, tg_chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    for section in sections:
        hook = os.getenv(f"DISCORD_WEBHOOK_{section.upper()}") or os.getenv("DISCORD_WEBHOOK_DEFAULT")
        try:
            if hook:
                discord_send(hook, job, section)
            if tg_token and tg_chat:
                telegram_send(tg_token, tg_chat, job, section)
        except Exception as e:  # noqa: BLE001
            print(f"  ! notify failed ({section}): {e}")
        time.sleep(0.4)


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
    max_age = cfg.get("max_age_hours", 48)
    state = json.load(open(STATE_PATH)) if os.path.exists(STATE_PATH) else {}

    sources = []
    for category, companies in cfg.get("companies", {}).items():
        for c in companies or []:
            sources.append({**c, "category": category})
    aggregators = [{**a, "category": "aggregator", "ats": "simplify"} for a in cfg.get("aggregators", [])]

    def run(src):
        try:
            jobs, ats = fetch_source(src, state)
            return src, jobs, ats, None
        except Exception as e:  # noqa: BLE001
            return src, [], None, e

    # 1) Official company sites first, in parallel
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(run, sources))
    # 2) Aggregators after, so they can be deduped against company hits
    results += [run(a) for a in aggregators]

    caught = set()  # norm(company)+norm(title) caught from official sites this run or earlier
    for key in state.get("_caught", []):
        caught.add(key)

    total_new, errors = 0, []
    for src, jobs, ats, err in results:
        name = src["name"]
        if err:
            errors.append(f"{name}: {err}")
            print(f"✗ {name:<22} ERROR {str(err)[:90]}")
            continue
        relevant = [j for j in jobs if passes(j, flt)]
        print(f"✓ {name:<22} {ats:<10} {len(jobs):>5} jobs, {len(relevant):>4} match filters")
        if mode == "--test":
            continue

        key = f"{src['category']}:{name}"
        first_run = key not in state
        seen = set(state.get(key, []))
        new = [j for j in relevant if j["id"] not in seen]

        alerts, stale = [], 0
        for j in new:
            if not is_fresh(j, max_age):
                stale += 1  # newly visible but posted long ago (repost, reshuffle, slow aggregator)
                continue
            j.setdefault("company", name)
            j["source_label"] = "Official site" if src["category"] != "aggregator" else name
            ck = norm(j["company"]) + norm(j["title"])
            if src["category"] == "aggregator" and ck in caught:
                continue  # already caught from the company itself - skip the slow copy
            if src["category"] != "aggregator":
                caught.add(ck)
            sections = [src["category"]]
            if src["category"] != "boston" and flt["boston"] and flt["boston"].search(j.get("location") or ""):
                sections.append("boston")
            alerts.append((j, sections))

        if stale and not first_run:
            print(f"   ↳ ignored {stale} job(s) that appeared now but were posted over {max_age} h ago")
        if first_run:
            print(f"   ↳ first run for {name}: remembered {len(relevant)} existing jobs silently")
        elif len(alerts) > MAX_ALERTS_PER_SOURCE:
            print(f"   ↳ {len(alerts)} new at once - probably a board reshuffle, sending top {MAX_ALERTS_PER_SOURCE}")
            alerts = alerts[:MAX_ALERTS_PER_SOURCE]

        if not first_run:
            for j, sections in alerts:
                total_new += 1
                print(f"   🆕 [{'/'.join(sections)}] {j['company']}: {j['title']} ({age_text(j)})")
                if mode != "--dry-run":
                    notify(j, sections)

        keep = relevant if src["category"] == "aggregator" else jobs  # keep the big feed's state small
        state[key] = sorted(seen | {j["id"] for j in keep})

    if mode == "--test":
        print(f"\n{len(errors)} source(s) failed." if errors else "\nAll sources OK.")
        return
    if mode != "--dry-run":
        state["_caught"] = sorted(caught)[-20000:]
        os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
        with open(STATE_PATH, "w") as f:
            json.dump(state, f, indent=0, sort_keys=True)
    print(f"\nDone: {total_new} new job(s), {len(errors)} source error(s).")


if __name__ == "__main__":
    main()
