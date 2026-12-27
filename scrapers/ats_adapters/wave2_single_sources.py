"""Wave 2 single-company and single-source pure-HTTP adapters.

Ported from kalil0321/ats-scrapers using only AsyncHTTPClient + stdlib (+ optional bs4).
Every adapter respects per-host concurrency caps, internal time budgets (returning
partial collected jobs rather than timing out to zero), robots.txt constraints, and
zero-fabrication rules.

Excluded intentionally (require stealth browsers / TLS impersonation / paid proxies):
meta, tesla, uber, wellfound.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlencode, urljoin, urlsplit, urlunsplit

from ._common import (
    HAS_BS4,
    bs4_text,
    clean_html,
    collapse,
    extract_jsonld_job_postings,
    is_us_job,
    make_job_record,
    norm_employment_type,
    norm_period,
    norm_work_mode,
    now_iso,
    parse_to_iso,
    parse_xml_safe,
)

if HAS_BS4:
    from bs4 import BeautifulSoup  # type: ignore[assignment]

MAX_DESC_CHARS = 25_000

_TAG_RE = re.compile(r"<[^>]+>")


async def _run_waves(
    items: Sequence[Any],
    worker: Callable[[Any], Any],
    *,
    wave_size: int,
    deadline: float,
    min_remaining: float = 1.0,
) -> None:
    """Run async worker over items in bounded waves, stopping before deadline."""
    for i in range(0, len(items), wave_size):
        if time.monotonic() >= deadline - min_remaining:
            break
        await asyncio.gather(*(worker(it) for it in items[i:i + wave_size]), return_exceptions=True)


def _epoch_to_iso(value: Any) -> str:
    if value in (None, "", 0):
        return ""
    try:
        num = float(value)
    except (TypeError, ValueError):
        return ""
    if num <= 0:
        return ""
    if num > 10_000_000_000:
        num /= 1000.0
    try:
        return datetime.fromtimestamp(num, tz=timezone.utc).isoformat()
    except (ValueError, OSError, OverflowError):
        return ""


def _pos_float(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if f <= 0 or f != f or f in (float("inf"), float("-inf")):
        return None
    return f


def _extract_js_string_literal(text: str, marker: str) -> Optional[str]:
    """Extract the JS double-quoted string literal right after marker, honoring escapes."""
    start = text.find(marker)
    if start < 0:
        return None
    i = start + len(marker)
    n = len(text)
    out: List[str] = []
    while i < n:
        ch = text[i]
        if ch == "\\":
            if i + 1 >= n:
                return None
            out.append(ch)
            out.append(text[i + 1])
            i += 2
            continue
        if ch == '"':
            return "".join(out)
        out.append(ch)
        i += 1
    return None


def _extract_balanced_array(text: str, marker: str) -> Optional[str]:
    """Extract a balanced JSON array starting after marker."""
    idx = text.find(marker)
    if idx < 0:
        return None
    bracket = text.find("[", idx + len(marker))
    if bracket < 0:
        return None
    depth = 0
    in_str = False
    escape = False
    for i in range(bracket, len(text)):
        c = text[i]
        if escape:
            escape = False
            continue
        if c == "\\" and in_str:
            escape = True
            continue
        if c == '"':
            in_str = not in_str
            continue
        if in_str:
            continue
        if c == "[":
            depth += 1
        elif c == "]":
            depth -= 1
            if depth == 0:
                return text[bracket:i + 1]
    return None


# ============================================================================
# 1. Amazon (amazon.jobs)
# ============================================================================
_AMAZON_FACET_URL = "https://www.amazon.jobs/api/jobs/search"
_AMAZON_SEARCH_URL = "https://www.amazon.jobs/en/search.json"
_AMAZON_PAGE_SIZE = 100
_AMAZON_CAP = 10_000
_AMAZON_CONCURRENCY = 4
_AMAZON_BUDGET_S = 540.0
_AMAZON_HEADERS = {
    "Accept": "application/json",
    "Accept-Encoding": "identity",
    "User-Agent": "Mozilla/5.0",
}


def _amazon_abs(path: Any) -> str:
    if not isinstance(path, str) or not path.strip():
        return ""
    p = path.strip()
    return p if p.startswith("http") else f"https://www.amazon.jobs{p}"


def _amazon_decode_locations(item: Dict[str, Any]) -> Tuple[List[str], Dict[str, str]]:
    """Return unique location labels and a mapping label -> country_code when present."""
    raw_list = item.get("locations")
    out: List[str] = []
    cc_map: Dict[str, str] = {}
    seen: set[str] = set()
    if isinstance(raw_list, list):
        for entry in raw_list:
            d: Optional[Dict[str, Any]] = None
            if isinstance(entry, dict):
                d = entry
            elif isinstance(entry, str):
                try:
                    parsed = json.loads(entry)
                except (TypeError, ValueError):
                    continue
                if isinstance(parsed, dict):
                    d = parsed
            if not d:
                continue
            label = collapse(d.get("normalizedLocation") or d.get("location"))
            if not label or label in seen:
                continue
            seen.add(label)
            out.append(label)
            cc = collapse(d.get("countryCode") or d.get("country_code") or d.get("country")).upper()
            if cc:
                cc_map[label] = cc
    return out, cc_map


def _amazon_parse_hit(hit: Dict[str, Any], full_content: bool, extracted_at: str) -> List[Dict[str, Any]]:
    fields = hit.get("fields") if isinstance(hit, dict) else None
    if isinstance(fields, dict):
        item = {k: (v[0] if isinstance(v, list) and v else v) for k, v in fields.items()}
    else:
        item = hit if isinstance(hit, dict) else {}
    req_id = collapse(
        item.get("icimsJobId") or item.get("id_icims") or item.get("jobCode") or item.get("id") or hit.get("id")
    )
    if not req_id:
        return []
    title = collapse(item.get("title") or item.get("jobTitle")) or "Untitled"
    next_step = _amazon_abs(item.get("urlNextStep") or item.get("url_next_step"))
    url = _amazon_abs(item.get("job_path") or item.get("jobUrl")) or next_step or f"https://www.amazon.jobs/en/jobs/{req_id}"
    schedule = collapse(item.get("job_schedule_type") or item.get("scheduleType") or item.get("schedule"))
    emp_type = "INTERN" if item.get("is_intern") else norm_employment_type(schedule)
    raw_date = item.get("posted_date") or item.get("postedDate") or item.get("createdDate") or item.get("created_date") or ""
    posted_iso = parse_to_iso(re.sub(r"\s+", " ", str(raw_date)).strip()) if raw_date else ""
    department = collapse(item.get("job_category") or item.get("jobCategory") or item.get("teamCategory"))
    desc_parts: List[str] = []
    if full_content:
        body = item.get("description") or item.get("description_short") or item.get("businessJobDescription") or ""
        if body:
            desc_parts.append(clean_html(body))
        for key, heading in (("basic_qualifications", "Basic qualifications"), ("preferred_qualifications", "Preferred qualifications")):
            val = item.get(key)
            if val:
                txt = clean_html(val)
                if txt and txt not in "\n".join(desc_parts):
                    desc_parts.append(f"{heading}\n{txt}")
    content = "\n\n".join(p for p in desc_parts if p)[:MAX_DESC_CHARS]

    locations, cc_map = _amazon_decode_locations(item)
    primary_loc = collapse(item.get("normalizedLocation") or item.get("normalized_location") or item.get("location"))
    top_cc = collapse(item.get("country_code") or item.get("countryCode")).upper()
    if primary_loc and primary_loc not in locations:
        locations = [primary_loc, *locations]
        if top_cc:
            cc_map.setdefault(primary_loc, top_cc)
    if not locations:
        locations = [primary_loc]

    rows: List[Dict[str, Any]] = []
    for idx, loc in enumerate(locations):
        jid = f"amazon_{req_id}" if (len(locations) == 1 or idx == 0) else f"amazon_{req_id}_loc{idx}"
        cc = cc_map.get(loc) or (top_cc if idx == 0 else "")
        rows.append(
            make_job_record(
                job_id=jid,
                platform="amazon",
                company_name="Amazon",
                company_slug="amazon",
                title=title,
                location=loc,
                country_code=cc if len(cc) in (2, 3) else "",
                apply_url=url,
                department=department,
                employment_type=emp_type,
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=str(raw_date),
                content=content,
                extracted_at=extracted_at,
            )
        )
    return rows


async def extract_amazon(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract Amazon careers via facet discovery + bucketed GET search.json pagination."""
    deadline = time.monotonic() + _AMAZON_BUDGET_S
    extracted_at = now_iso()
    first_status, facet_data = await http.post_json(
        _AMAZON_FACET_URL,
        {"searchType": "JOB_SEARCH", "start": 0, "size": 1, "filters": []},
        headers={**_AMAZON_HEADERS, "Content-Type": "application/json"},
    )
    categories: List[Tuple[str, int]] = []
    total = 0
    if first_status == 200 and isinstance(facet_data, dict):
        for facet in facet_data.get("facets") or []:
            if isinstance(facet, dict) and facet.get("name") == "businessCategory":
                categories = [
                    (str(v.get("name") or ""), int(v.get("count") or 0))
                    for v in (facet.get("values") or [])
                    if isinstance(v, dict) and v.get("name") and int(v.get("count") or 0) > 0
                ]
                break
        total = max(int(facet_data.get("found") or 0), sum(c for _, c in categories))

    seen: set[str] = set()
    jobs: List[Dict[str, Any]] = []
    sem = asyncio.Semaphore(_AMAZON_CONCURRENCY)
    any_ok = first_status == 200

    async def get_page(extra_params: Dict[str, str], offset: int) -> int:
        nonlocal any_ok
        if time.monotonic() >= deadline - 1.0:
            return 0
        qs = urlencode({**extra_params, "result_limit": _AMAZON_PAGE_SIZE, "offset": offset})
        async with sem:
            if time.monotonic() >= deadline - 1.0:
                return 0
            st, payload = await http.get_json(f"{_AMAZON_SEARCH_URL}?{qs}", headers=_AMAZON_HEADERS)
        if st == 200 and isinstance(payload, dict):
            any_ok = True
            for hit in payload.get("jobs") or []:
                for rec in _amazon_parse_hit(hit, full_content, extracted_at):
                    if rec["job_id"] in seen:
                        continue
                    seen.add(rec["job_id"])
                    jobs.append(rec)
            return int(payload.get("hits") or 0)
        return 0

    async def paginate(extra_params: Dict[str, str]) -> None:
        hits = await get_page(extra_params, 0)
        offsets = list(range(_AMAZON_PAGE_SIZE, min(hits, _AMAZON_CAP), _AMAZON_PAGE_SIZE))
        if offsets:
            await _run_waves(offsets, lambda o: get_page(extra_params, o), wave_size=8, deadline=deadline)

    if total == 0 and first_status != 200:
        # Fallback direct probe of GET endpoint if POST facet endpoint fails transiently.
        await paginate({})
        return (200 if jobs else first_status), jobs
    if total < _AMAZON_CAP or not categories:
        await paginate({})
    else:
        for name, _ in categories:
            if time.monotonic() >= deadline - 1.0:
                break
            await paginate({"business_category[]": name})
    return (200 if (jobs or any_ok) else first_status), jobs


# ============================================================================
# 2. Apple (jobs.apple.com)
# ============================================================================
_APPLE_BASE_URL = "https://jobs.apple.com"
_APPLE_CSRF_URL = f"{_APPLE_BASE_URL}/api/v1/CSRFToken"
_APPLE_SEARCH_URL = f"{_APPLE_BASE_URL}/api/v1/search"
_APPLE_PAGE_SIZE = 20
_APPLE_MAX_PAGES = 350
_APPLE_DETAIL_CONCURRENCY = 4
_APPLE_LIST_BUDGET_S = 260.0
_APPLE_TOTAL_BUDGET_S = 540.0
_APPLE_LOADER_PREFIX = 'JSON.parse("'


def _apple_extract_posting(page_html: str) -> Optional[Dict[str, Any]]:
    encoded = _extract_js_string_literal(page_html or "", _APPLE_LOADER_PREFIX)
    if encoded is None:
        return None
    try:
        raw_json = json.loads('"' + encoded + '"')
        data = json.loads(raw_json)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    jobs_data = ((data.get("loaderData") or {}).get("jobDetails") or {}).get("jobsData") or {}
    localizations = jobs_data.get("localizations") or {}
    for key in ("en_US", "en_UK"):
        loc = localizations.get(key)
        if isinstance(loc, dict) and isinstance(loc.get("posting"), dict) and loc["posting"]:
            return loc["posting"]
    for loc in localizations.values():
        if isinstance(loc, dict) and isinstance(loc.get("posting"), dict) and loc["posting"]:
            return loc["posting"]
    top = {k: jobs_data[k] for k in ("jobSummary", "description", "minimumQualifications", "preferredQualifications") if k in jobs_data}
    return top or None


def _apple_assemble_description(posting: Dict[str, Any]) -> str:
    parts: List[str] = []
    for key, heading in (
        ("jobSummary", ""),
        ("description", "Description"),
        ("minimumQualifications", "Minimum qualifications"),
        ("preferredQualifications", "Preferred qualifications"),
    ):
        val = str(posting.get(key) or "").strip()
        if not val:
            continue
        cleaned = clean_html(val)
        if cleaned:
            parts.append(f"{heading}\n{cleaned}" if heading else cleaned)
    return "\n\n".join(parts)[:MAX_DESC_CHARS]


def _apple_parse_item(item: Dict[str, Any], extracted_at: str) -> List[Dict[str, Any]]:
    req_id = collapse(item.get("reqId") or item.get("id"))
    pos_id = collapse(item.get("positionId") or item.get("id"))
    if not pos_id:
        return []
    slug_title = collapse(item.get("transformedPostingTitle") or item.get("titleSlug")) or "role"
    url = f"{_APPLE_BASE_URL}/en-us/details/{pos_id}/{slug_title}"
    title = collapse(item.get("postingTitle") or item.get("title")) or "Untitled"
    team = item.get("team")
    dept = collapse(team.get("teamName") or team.get("teamCode")) if isinstance(team, dict) else collapse(team)
    raw_date = item.get("postDateInGMT") or item.get("postedDate") or ""
    posted_iso = parse_to_iso(raw_date)
    hours = item.get("standardWeeklyHours")
    emp_type = ""
    if isinstance(hours, (int, float)) and hours > 0:
        emp_type = "FULL_TIME" if hours >= 30 else "PART_TIME"
    work_mode = "Remote" if item.get("homeOffice") is True else ""
    summary = clean_html(item.get("jobSummary") or "")[:MAX_DESC_CHARS]

    locs_out: List[Tuple[str, str]] = []
    seen_locs: set[str] = set()
    for entry in (item.get("locations") or item.get("locationsList") or []):
        label = ""
        cc = ""
        if isinstance(entry, dict):
            label = collapse(entry.get("name")) or ", ".join(
                p for p in (collapse(entry.get("city")), collapse(entry.get("stateProvince")), collapse(entry.get("countryName"))) if p
            )
            cc = collapse(entry.get("countryCode") or entry.get("countryName")).upper()
        elif isinstance(entry, str):
            label = collapse(entry)
        if label and label not in seen_locs:
            seen_locs.add(label)
            locs_out.append((label, "US" if cc in ("US", "USA", "UNITED STATES") else (cc if len(cc) == 2 else "")))
    if not locs_out:
        fallback_loc = collapse(item.get("location"))
        locs_out.append((fallback_loc, ""))

    rows: List[Dict[str, Any]] = []
    for idx, (loc, cc) in enumerate(locs_out):
        jid = f"apple_{pos_id}" if (len(locs_out) == 1 or idx == 0) else f"apple_{pos_id}_loc{idx}"
        rec = make_job_record(
            job_id=jid,
            platform="apple",
            company_name="Apple",
            company_slug="apple",
            title=title,
            location=loc,
            country_code=cc,
            apply_url=url,
            department=dept,
            employment_type=emp_type,
            work_mode=work_mode,
            posted_at=posted_iso,
            date_source="ats_api" if posted_iso else "",
            raw_timestamp=str(raw_date),
            content=summary,
            extracted_at=extracted_at,
        )
        rec["_apple_pos_id"] = pos_id
        rec["_apple_req_id"] = req_id or pos_id
        rows.append(rec)
    return rows


async def extract_apple(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract Apple careers via CSRF session bootstrap + search API + __loaderData__ detail."""
    t0 = time.monotonic()
    list_deadline = t0 + _APPLE_LIST_BUDGET_S
    total_deadline = t0 + _APPLE_TOTAL_BUDGET_S
    extracted_at = now_iso()
    base_hdrs = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
        "Origin": _APPLE_BASE_URL,
        "Referer": f"{_APPLE_BASE_URL}/en-us/search",
    }
    csrf_st, _, csrf_rh = await http.request_raw("GET", _APPLE_CSRF_URL, headers=base_hdrs)
    csrf_token = (csrf_rh or {}).get("x-apple-csrf-token") or ""
    if csrf_st != 200 or not csrf_token:
        return (csrf_st or 0), []

    search_hdrs = {**base_hdrs, "X-Apple-CSRF-Token": csrf_token}
    jobs: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    first_status = 0
    for page in range(1, _APPLE_MAX_PAGES + 1):
        if page > 1 and time.monotonic() >= list_deadline:
            break
        payload = {
            "query": "",
            "filters": {},
            "page": page,
            "locale": "en-us",
            "sort": "",
            "format": {"longDate": "MMMM D, YYYY", "mediumDate": "MMM D, YYYY"},
        }
        st, data = await http.post_json(_APPLE_SEARCH_URL, payload, headers=search_hdrs)
        if page == 1:
            first_status = st
        if st != 200 or not isinstance(data, dict):
            break
        res_obj = data.get("res") if isinstance(data.get("res"), dict) else {}
        postings = res_obj.get("searchResults") or []
        if not postings:
            break
        for p in postings:
            if not isinstance(p, dict):
                continue
            for rec in _apple_parse_item(p, extracted_at):
                if rec["job_id"] in seen_ids:
                    continue
                seen_ids.add(rec["job_id"])
                jobs.append(rec)
        total = int(res_obj.get("totalRecords") or 0)
        if (total and page * _APPLE_PAGE_SIZE >= total) or len(postings) < _APPLE_PAGE_SIZE:
            break

    if full_content and jobs and time.monotonic() < total_deadline - 2.0:
        by_pos: Dict[str, List[Dict[str, Any]]] = {}
        for rec in jobs:
            pid = rec.get("_apple_pos_id") or ""
            if pid:
                by_pos.setdefault(pid, []).append(rec)
        sem = asyncio.Semaphore(_APPLE_DETAIL_CONCURRENCY)
        detail_hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html"}

        async def hydrate_pos(pid: str) -> None:
            group = by_pos[pid]
            async with sem:
                if time.monotonic() >= total_deadline - 1.0:
                    return
                dst, body = await http.get_text(group[0]["apply_url"], headers=detail_hdrs, max_retries=1)
            if dst != 200 or not body:
                return
            posting = _apple_extract_posting(body)
            if not posting:
                return
            desc = _apple_assemble_description(posting)
            if desc:
                for row in group:
                    row["content"] = desc

        await _run_waves(list(by_pos.keys()), hydrate_pos, wave_size=8, deadline=total_deadline)

    for rec in jobs:
        rec.pop("_apple_pos_id", None)
        rec.pop("_apple_req_id", None)
    return (200 if jobs else first_status), jobs


# ============================================================================
# 3. Google (google.com/about/careers)
# ============================================================================
_GOOGLE_LISTING_URL = "https://www.google.com/about/careers/applications/jobs/results"
_GOOGLE_APP_BASE = "https://www.google.com/about/careers/applications/"
_GOOGLE_MAX_PAGES = 400
_GOOGLE_PAGES_WITHOUT_NEW = 3
_GOOGLE_DETAIL_CONCURRENCY = 4
_GOOGLE_LIST_BUDGET_S = 240.0
_GOOGLE_TOTAL_BUDGET_S = 540.0
_GOOGLE_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}
_GOOGLE_TOTAL_RE = re.compile(r"([\d,]+)(?:\s*</span>)?\s*jobs? matched", re.I)
_GOOGLE_CHIP_RE = re.compile(
    r"<i(?:\s[^>]*)?>(?P<icon>place|corporate_fare)</i>(?:<i[^>]*>[^<]*</i>)?<span[^>]*>(?P<value>[^<]{1,200})</span>",
    re.I,
)
_GOOGLE_SECTIONS = (
    "About the job",
    "Minimum qualifications",
    "Preferred qualifications",
    "Responsibilities",
    "Benefits",
)
_GOOGLE_ANCHOR_RE = re.compile(
    r'<a\b[^>]*aria-label="Learn more about ([^"]+)"[^>]*href="([^"]+)"[^>]*>', re.I
)
_GOOGLE_ANCHOR_REV_RE = re.compile(
    r'<a\b[^>]*href="([^"]+)"[^>]*aria-label="Learn more about ([^"]+)"[^>]*>', re.I
)


def _google_canonicalize(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def _google_extract_id(url: str) -> str:
    last = urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1]
    return last.split("-", 1)[0] if "-" in last else last


def _google_parse_listing(page_html: str, extracted_at: str) -> List[Dict[str, Any]]:
    pairs: List[Tuple[str, str]] = []
    if HAS_BS4:
        soup = BeautifulSoup(page_html, "html.parser")
        for a in soup.find_all("a", attrs={"aria-label": True, "href": True}):
            aria = str(a["aria-label"])
            if aria.startswith("Learn more about"):
                pairs.append((aria.removeprefix("Learn more about").strip(), str(a["href"])))
    else:
        for title, href in _GOOGLE_ANCHOR_RE.findall(page_html):
            pairs.append((html_lib.unescape(title).strip(), html_lib.unescape(href)))
        for href, title in _GOOGLE_ANCHOR_REV_RE.findall(page_html):
            pairs.append((html_lib.unescape(title).strip(), html_lib.unescape(href)))

    out: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for title, href in pairs:
        full_url = _google_canonicalize(urljoin(_GOOGLE_APP_BASE, href))
        jid = _google_extract_id(full_url)
        if not jid or jid in seen:
            continue
        seen.add(jid)
        out.append(
            make_job_record(
                job_id=f"google_{jid}",
                platform="google",
                company_name="Google",
                company_slug="google",
                title=collapse(title) or "Untitled",
                location="",
                apply_url=full_url,
                extracted_at=extracted_at,
            )
        )
    return out


def _google_meta_description(page_html: str) -> str:
    m = re.search(r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)', page_html, re.I)
    return html_lib.unescape(m.group(1)).strip() if m else ""


def _google_collect_section(heading_node: Any) -> str:
    node = heading_node
    for _ in range(4):
        node = node.find_parent()
        if node is None:
            break
        if node.find_all(["ul", "ol", "p"], recursive=True):
            other_h3 = [h for h in node.find_all("h3", recursive=True) if h is not heading_node]
            if not other_h3:
                txt = node.get_text(separator="\n", strip=True)
                htxt = heading_node.get_text(strip=True)
                if txt.startswith(htxt):
                    txt = txt[len(htxt):].lstrip(":\n ")
                return txt
    parts: List[str] = []
    for sib in heading_node.next_siblings:
        if getattr(sib, "name", None) == "h3":
            break
        if hasattr(sib, "get_text"):
            t = sib.get_text(separator="\n", strip=True)
            if t:
                parts.append(t)
    return "\n".join(parts).strip()


def _google_apply_detail(rec: Dict[str, Any], page_html: str) -> None:
    desc = ""
    if HAS_BS4:
        soup = BeautifulSoup(page_html, "html.parser")
        sections: List[str] = []
        for label in _GOOGLE_SECTIONS:
            h = soup.find("h3", string=lambda s, lbl=label: bool(s and s.strip().rstrip(":").lower() == lbl.lower()))
            if h is not None:
                body = _google_collect_section(h)
                if body:
                    sections.append(body if label == "About the job" else f"{label}\n{body}")
        if sections:
            desc = re.sub(r"\n{3,}", "\n\n", "\n\n".join(sections)).strip()
    if not desc:
        desc = _google_meta_description(page_html)
    if desc and not rec.get("content"):
        rec["content"] = desc[:MAX_DESC_CHARS]

    for m in _GOOGLE_CHIP_RE.finditer(page_html):
        icon = m.group("icon").lower()
        val = collapse(html_lib.unescape(m.group("value")))
        if not val:
            continue
        if icon == "place" and not rec.get("location"):
            rec["location"] = val
            rec["is_us"] = 1 if is_us_job(val, extra_text=rec.get("title", "")) else 0
        elif icon == "corporate_fare" and not rec.get("department"):
            rec["department"] = val


async def extract_google(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract Google careers listing pages + bounded detail enrichment."""
    t0 = time.monotonic()
    list_deadline = t0 + _GOOGLE_LIST_BUDGET_S
    total_deadline = t0 + _GOOGLE_TOTAL_BUDGET_S
    extracted_at = now_iso()
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    first_status = 0
    total: Optional[int] = None
    without_new = 0

    for page_num in range(1, _GOOGLE_MAX_PAGES + 1):
        if page_num > 1 and time.monotonic() >= list_deadline:
            break
        qs = urlencode({"hl": "en_US"} if page_num == 1 else {"hl": "en_US", "page": page_num})
        st, body = await http.get_text(f"{_GOOGLE_LISTING_URL}?{qs}", headers=_GOOGLE_HEADERS)
        if page_num == 1:
            first_status = st
        if st != 200 or not body:
            break
        if page_num == 1:
            mt = _GOOGLE_TOTAL_RE.search(body)
            if mt:
                digits = mt.group(1).replace(",", "")
                total = int(digits) if digits.isdigit() else None
        new_rows = [r for r in _google_parse_listing(body, extracted_at) if r["job_id"] not in seen]
        if not new_rows:
            without_new += 1
            short = total is not None and len(jobs) < total
            if not short or without_new >= _GOOGLE_PAGES_WITHOUT_NEW:
                break
            continue
        without_new = 0
        for r in new_rows:
            seen.add(r["job_id"])
        jobs.extend(new_rows)

    if full_content and jobs and time.monotonic() < total_deadline - 2.0:
        sem = asyncio.Semaphore(_GOOGLE_DETAIL_CONCURRENCY)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= total_deadline - 1.0:
                    return
                dst, body = await http.get_text(rec["apply_url"], headers=_GOOGLE_HEADERS, max_retries=1)
            if dst == 200 and body:
                _google_apply_detail(rec, body)

        await _run_waves(jobs, hydrate, wave_size=8, deadline=total_deadline)

    return (200 if jobs else first_status), jobs


# ============================================================================
# 4. Shopify (shopify.com/careers — robots.txt safe: no query search / .data)
# ============================================================================
_SHOPIFY_CAREERS_URL = "https://www.shopify.com/careers"
_SHOPIFY_DETAIL_CONCURRENCY = 3
_SHOPIFY_BUDGET_S = 260.0
_SHOPIFY_RMX_RE = re.compile(r"""<script\b(?=[^>]*\bid\s*=\s*['"]rmx-data['"])[^>]*>(.*?)</script>""", re.S | re.I)
_SHOPIFY_REMOTE_RE = re.compile(r"^remote\b[\s:,\-–]*", re.I)
_SHOPIFY_HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}


def _shopify_extract_roles(page_html: str) -> List[Dict[str, Any]]:
    m = _SHOPIFY_RMX_RE.search(page_html or "")
    if not m:
        return []
    try:
        data = json.loads(m.group(1))
    except ValueError:
        return []
    islands = data.get("h") if isinstance(data, dict) else None
    if isinstance(islands, dict):
        for island in islands.values():
            props = island.get("props") if isinstance(island, dict) else None
            roles = props.get("roles") if isinstance(props, dict) else None
            if isinstance(roles, list):
                return [r for r in roles if isinstance(r, dict)]
    return []


def _shopify_apply_microdata(rec: Dict[str, Any], page_html: str, expected_id: str) -> None:
    if HAS_BS4:
        soup = BeautifulSoup(page_html, "html.parser")
        posting = soup.find(attrs={"itemtype": "https://schema.org/JobPosting"})
        if posting is None:
            return
        pid = posting.get("data-component-extra-job-posting-id")
        if pid and str(pid) != expected_id:
            return
        desc_node = posting.find(attrs={"itemprop": "description"})
        if desc_node is not None:
            txt = desc_node.get_text(separator="\n", strip=True)
            if txt:
                rec["content"] = re.sub(r"\n{3,}", "\n\n", txt).strip()[:MAX_DESC_CHARS]
        dp = posting.find(attrs={"itemprop": "datePosted"})
        if dp is not None and dp.get("content"):
            iso = parse_to_iso(dp.get("content"))
            if iso:
                rec["posted_at"] = iso
                rec["raw_timestamp"] = str(dp.get("content"))
                rec["date_source"] = "ats_api"
        et = posting.find(attrs={"itemprop": "employmentType"})
        if et is not None and et.get("content"):
            rec["employment_type"] = norm_employment_type(et.get("content"))
        return
    # Fallback regex when bs4 is absent.
    m_dp = re.search(r'itemprop=["\']datePosted["\'][^>]*content=["\']([^"\']+)', page_html, re.I)
    if m_dp:
        iso = parse_to_iso(m_dp.group(1))
        if iso:
            rec["posted_at"] = iso
            rec["raw_timestamp"] = m_dp.group(1)
            rec["date_source"] = "ats_api"
    m_et = re.search(r'itemprop=["\']employmentType["\'][^>]*content=["\']([^"\']+)', page_html, re.I)
    if m_et:
        rec["employment_type"] = norm_employment_type(m_et.group(1))


async def extract_shopify(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract Shopify careers strictly from /careers and /careers/{slug}_{id}."""
    deadline = time.monotonic() + _SHOPIFY_BUDGET_S
    extracted_at = now_iso()
    st, body = await http.get_text(_SHOPIFY_CAREERS_URL, headers=_SHOPIFY_HEADERS)
    if st != 200 or not body:
        return st, []

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for role in _shopify_extract_roles(body):
        rid = collapse(role.get("id"))
        title = collapse(role.get("title"))
        path = collapse(role.get("href"))
        if not rid or not title or not path.startswith("/careers/") or rid in seen:
            continue
        seen.add(rid)
        raw_locs = role.get("locations") if isinstance(role.get("locations"), list) else []
        labels = list(dict.fromkeys(collapse(x) for x in raw_locs if collapse(x)))
        loc_str = "; ".join(labels) or collapse(role.get("location"))
        is_remote = [bool(_SHOPIFY_REMOTE_RE.match(lbl)) for lbl in labels]
        work_mode = "Remote" if (is_remote and all(is_remote)) else ("Hybrid" if any(is_remote) else "")
        discipline = collapse(role.get("discipline"))
        dept = discipline if (discipline and not discipline.startswith("<")) else ""
        rec = make_job_record(
            job_id=f"shopify_{rid}",
            platform="shopify",
            company_name="Shopify",
            company_slug="shopify",
            title=title,
            location=loc_str,
            apply_url=urljoin(_SHOPIFY_CAREERS_URL, path),
            department=dept,
            work_mode=work_mode,
            extracted_at=extracted_at,
        )
        # Re-evaluate US cleanly across all semicolon-joined labels (e.g. "Remote - Americas; Remote - United States").
        rec["is_us"] = 1 if any(is_us_job(_SHOPIFY_REMOTE_RE.sub("", lbl, count=1), extra_text="") for lbl in labels) else 0
        rec["_shopify_rid"] = rid
        jobs.append(rec)

    gone_ids: set[str] = set()
    if full_content and jobs:
        sem = asyncio.Semaphore(_SHOPIFY_DETAIL_CONCURRENCY)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, page_txt, _ = await http.request_raw("GET", rec["apply_url"], headers=_SHOPIFY_HEADERS)
            if dst in (404, 410):
                gone_ids.add(rec["job_id"])
                return
            if dst == 200 and page_txt:
                _shopify_apply_microdata(rec, page_txt, rec["_shopify_rid"])

        await _run_waves(jobs, hydrate, wave_size=6, deadline=deadline)

    out: List[Dict[str, Any]] = []
    for rec in jobs:
        rec.pop("_shopify_rid", None)
        if rec["job_id"] not in gone_ids:
            out.append(rec)
    return (200 if out or not jobs else st), out


# ============================================================================
# 5 & 6. TikTok & ByteDance (shared ATSx / Throne API)
# ============================================================================
_THRONE_PAGE_SIZE = 5000
_THRONE_BUDGET_S = 150.0


def _throne_label(value: Any) -> str:
    if not isinstance(value, dict):
        return ""
    for key in ("en_name", "i18n_name", "name"):
        val = collapse(value.get(key))
        if val:
            return val
    return ""


def _throne_location(item: Dict[str, Any]) -> str:
    city_info = item.get("city_info")
    if isinstance(city_info, dict):
        parts: List[str] = []
        node: Any = city_info
        while isinstance(node, dict):
            name = collapse(node.get("en_name") or node.get("name"))
            if name:
                parts.append(name)
            node = node.get("parent")
        if parts:
            return ", ".join(parts)
    locs = [_throne_label(e) for e in (item.get("city_list") or [])]
    return "; ".join(dict.fromkeys(x for x in locs if x))


async def _extract_throne(
    http: Any,
    *,
    platform: str,
    company_name: str,
    api_url: str,
    origin: str,
    website_path: str,
    full_content: bool,
) -> Tuple[int, List[Dict[str, Any]]]:
    deadline = time.monotonic() + _THRONE_BUDGET_S
    extracted_at = now_iso()
    headers = {
        "accept": "*/*",
        "accept-language": "en-US",
        "content-type": "application/json",
        "website-path": website_path,
        "origin": origin,
        "referer": f"{origin}/",
        "user-agent": "Mozilla/5.0",
    }
    first_status = 0
    for _attempt in range(2):
        jobs: List[Dict[str, Any]] = []
        seen: set[str] = set()
        reported_total: Optional[int] = None
        offset = 0
        incomplete = False
        while time.monotonic() < deadline - 1.0:
            payload = {
                "limit": _THRONE_PAGE_SIZE,
                "offset": offset,
                "keyword": "",
                "category_id_list": [],
                "subject_id_list": [],
                "location_code_list": [],
                "job_function_id_list": [],
            }
            st, body = await http.post_json(api_url, payload, headers=headers)
            if offset == 0 and first_status == 0:
                first_status = st
            if st != 200 or not isinstance(body, dict) or body.get("code"):
                incomplete = bool(jobs)
                break
            data = body.get("data")
            if not isinstance(data, dict) or not isinstance(data.get("job_post_list"), list):
                break
            total = data.get("count")
            if isinstance(total, int) and total >= 0:
                if reported_total is None:
                    reported_total = total
                elif total != reported_total:
                    incomplete = True
                    break
            rows = data["job_post_list"]
            if not rows:
                incomplete = reported_total is not None and offset < reported_total
                break
            for item in rows:
                if not isinstance(item, dict):
                    continue
                jid = collapse(item.get("id"))
                title = collapse(item.get("title") or item.get("name"))
                if not jid or not title or jid in seen:
                    continue
                seen.add(jid)
                post_info = item.get("job_post_info") if isinstance(item.get("job_post_info"), dict) else {}
                s_min = _pos_float(post_info.get("min_salary"))
                s_max = _pos_float(post_info.get("max_salary"))
                cur = collapse(post_info.get("currency")).upper() if (s_min or s_max) else ""
                period = "year" if (platform == "bytedance" and (s_min is not None or s_max is not None)) else ""
                desc = ""
                if full_content:
                    parts = [clean_html(item.get("description") or ""), clean_html(item.get("requirement") or "")]
                    desc = "\n\n".join(p for p in parts if p)[:MAX_DESC_CHARS]
                posted_iso = _epoch_to_iso(item.get("publish_time") or item.get("post_time"))
                jobs.append(
                    make_job_record(
                        job_id=f"{platform}_{jid}",
                        platform=platform,
                        company_name=company_name,
                        company_slug=platform,
                        title=title,
                        location=_throne_location(item),
                        apply_url=f"{origin}/search/{jid}",
                        department=_throne_label(item.get("job_category")),
                        employment_type=norm_employment_type(_throne_label(item.get("recruit_type"))),
                        posted_at=posted_iso,
                        date_source="ats_api" if posted_iso else "",
                        raw_timestamp=str(item.get("publish_time") or item.get("post_time") or ""),
                        content=desc,
                        salary_min=s_min,
                        salary_max=s_max,
                        salary_currency=cur,
                        salary_period=period,
                        extracted_at=extracted_at,
                    )
                )
            offset += len(rows)
            if reported_total is not None and offset >= reported_total:
                break
            if len(rows) < _THRONE_PAGE_SIZE:
                incomplete = reported_total is not None and offset < reported_total
                break
        if not incomplete:
            return (200 if jobs or first_status == 200 else first_status), jobs
        if _attempt == 1:
            return (200 if jobs else first_status), jobs
    return first_status, []


async def extract_tiktok(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    return await _extract_throne(
        http,
        platform="tiktok",
        company_name="TikTok",
        api_url="https://api.lifeattiktok.com/api/v1/public/supplier/search/job/posts",
        origin="https://lifeattiktok.com",
        website_path="tiktok",
        full_content=full_content,
    )


async def extract_bytedance(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    return await _extract_throne(
        http,
        platform="bytedance",
        company_name="ByteDance",
        api_url="https://jobs.bytedance.com/api/v1/public/supplier/search/job/posts",
        origin="https://joinbytedance.com",
        website_path="en",
        full_content=full_content,
    )


# ============================================================================
# 7. Bending Spoons (jobs.bendingspoons.com — single __NEXT_DATA__ request)
# ============================================================================
_BS_JOBS_URL = "https://jobs.bendingspoons.com/"
_BS_NEXT_DATA_RE = re.compile(r"""<script\b(?=[^>]*\bid\s*=\s*['"]__NEXT_DATA__['"])[^>]*>(.*?)</script>""", re.S | re.I)
_BS_AMOUNT = r"\d{1,3}(?:,\d{3})+|\d+"
_BS_MONEY_RE = re.compile(rf"(?P<pre>[€£$])\s*(?P<before>{_BS_AMOUNT})|(?P<after>{_BS_AMOUNT})\s*(?P<post>zł)")
_BS_PAY_WORDS_RE = re.compile(r"\b(?:salar(?:y|ies)|compensation|pay|offers?|wages?)\b", re.I)
_BS_EXTRAS_RE = re.compile(r"\b(?:relocat\w*|bonus\w*|equity|stipends?|allowances?|signing|sign-on|reimburs\w*|referrals?|budgets?|insurance)\b", re.I)
_BS_RANGE_JOIN_RE = re.compile(r"\s*(?:to|-|–)\s*", re.I)
_BS_UP_TO_RE = re.compile(r"\bup to\s*$", re.I)
_BS_FLOOR_RE = re.compile(r"\b(?:starting (?:at|from)|from|at least)\s*$", re.I)
_BS_ALT_RE = re.compile(r"\bor\s*$", re.I)
_BS_CURRENCIES = {"€": "EUR", "£": "GBP", "$": "USD", "zł": "PLN"}
_BS_SECTIONS = (
    ("responsibilities", "A few examples of your responsibilities"),
    ("requirements", "What we look for"),
    ("sellingPoints", "What we offer"),
)


def _bs_html_text(val: Any) -> str:
    if not isinstance(val, str) or not val.strip():
        return ""
    return bs4_text(val.replace("\n", "<br>")) if HAS_BS4 else clean_html(val.replace("\n", "<br>"))


def _bs_entry_text(entry: Any) -> str:
    if not isinstance(entry, dict):
        return _bs_html_text(entry)
    title = collapse(entry.get("title"))
    body = _bs_html_text(entry.get("description"))
    if title and body:
        return f"{title}{'' if title[-1] in '.!?:' else '.'} {body}"
    return title or body


def _bs_parse_salary(points: Any) -> Tuple[str, Optional[float], Optional[float], str, str]:
    perks = [p for p in (points or []) if isinstance(p, dict)] if isinstance(points, list) else []
    marked = [p for p in perks if p.get("isPay") is True]
    sentences: List[str] = []
    for perk in (marked or perks):
        txt = " ".join(_bs_html_text(perk.get("description")).split())
        sentences = [
            s for s in re.split(r"(?<=[.!?])\s+", txt)
            if _BS_MONEY_RE.search(s) and _BS_PAY_WORDS_RE.search(s) and not _BS_EXTRAS_RE.search(s)
        ]
        if sentences:
            break
    if not sentences:
        return "", None, None, "", ""
    summary = " ".join(sentences)
    period = "year" if re.search(r"\bannual(?:ly)?\b|\bper year\b", summary, re.I) else ""
    bounds: List[Tuple[str, float, str]] = []
    for sent in sentences:
        matches = list(_BS_MONEY_RE.finditer(sent))
        i = 0
        while i < len(matches):
            m = matches[i]
            val = float((m.group("before") or m.group("after")).replace(",", ""))
            sym = m.group("pre") or m.group("post")
            nxt = matches[i + 1] if i + 1 < len(matches) else None
            if nxt and _BS_RANGE_JOIN_RE.fullmatch(sent[m.end():nxt.start()]):
                hi = float((nxt.group("before") or nxt.group("after")).replace(",", ""))
                bounds.extend([("min", val, sym), ("max", hi, nxt.group("pre") or nxt.group("post"))])
                i += 2
                continue
            before = sent[matches[i - 1].end() if i else 0:m.start()]
            if i and bounds and _BS_ALT_RE.search(before):
                kind = bounds[-1][0]
            elif _BS_UP_TO_RE.search(before):
                kind = "max"
            elif _BS_FLOOR_RE.search(before):
                kind = "min"
            else:
                kind = "both"
            bounds.append((kind, val, sym))
            i += 1
    if len({sym for _, _, sym in bounds}) == 1 and bounds:
        floors = [v for k, v, _ in bounds if k != "max"]
        ceilings = [v for k, v, _ in bounds if k != "min"]
        return summary, (min(floors) if floors else None), (max(ceilings) if ceilings else None), _BS_CURRENCIES[bounds[0][2]], period
    return summary, None, None, "", period


async def extract_bending_spoons(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    extracted_at = now_iso()
    st, body = await http.get_text(_BS_JOBS_URL, headers={"User-Agent": "Mozilla/5.0", "Accept": "text/html"})
    if st != 200 or not body:
        return st, []
    m = _BS_NEXT_DATA_RE.search(body)
    if not m:
        return st, []
    try:
        data = json.loads(m.group(1))
    except ValueError:
        return st, []
    rows = (((data.get("props") or {}).get("pageProps") or {}).get("list")) if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return st, []

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("isEvent") is True or row.get("status", "active") != "active":
            continue
        pid = collapse(row.get("id"))
        title = collapse(row.get("jobTitle"))
        if not pid or not title or not re.fullmatch(r"[0-9A-Za-z_-]+", pid) or pid in seen:
            continue
        seen.add(pid)
        offices = [o for o in (row.get("officeLocations") or []) if isinstance(o, dict)]
        remote_countries = [c for c in (row.get("additionalRemoteWorkCountries") or []) if isinstance(c, dict)]
        loc_parts: List[str] = []
        has_us = False
        for o in offices:
            otitle = collapse(o.get("title"))
            iso = collapse((o.get("country") or {}).get("isoCode")).upper() if isinstance(o.get("country"), dict) else ""
            if otitle:
                loc_parts.append(otitle)
                if iso == "US" or is_us_job(otitle, country_code=iso):
                    has_us = True
        for rc in remote_countries:
            rname = collapse(rc.get("name")) or collapse(rc.get("isoCode"))
            iso = collapse(rc.get("isoCode")).upper()
            if rname:
                loc_parts.append(f"Remote - {rname}")
                if iso == "US" or is_us_job(rname, country_code=iso):
                    has_us = True
        is_remote = row.get("availableAsRemoteInDefaultCountries") is True or bool(remote_countries)
        work_mode = "Hybrid" if (is_remote and offices) else ("Remote" if is_remote else "")
        location = "; ".join(dict.fromkeys(loc_parts)) or ("Fully remote from eligible countries" if is_remote else "")
        contracts = [c for c in (row.get("typesOfContract") or []) if isinstance(c, str)]
        emp_type = "INTERN" if (contracts and all(c == "internship" for c in contracts)) else norm_employment_type(row.get("workSchedule") or "")
        teams = list(dict.fromkeys(collapse(t) for t in (row.get("typesOfWork") or []) if collapse(t)))
        salary_txt, s_min, s_max, s_cur, s_per = _bs_parse_salary(row.get("sellingPoints"))
        desc = ""
        if full_content:
            parts = [_bs_html_text(row.get("highLevelDescription"))]
            for key, heading in _BS_SECTIONS:
                entries = [t for t in (_bs_entry_text(e) for e in (row.get(key) or [])) if t]
                if entries:
                    parts.extend([heading, *entries])
            sel = row.get("selectionProcess")
            if isinstance(sel, dict) and _bs_html_text(sel.get("description")):
                parts.extend(["The selection process", _bs_html_text(sel.get("description"))])
            desc = "\n".join(p for p in parts if p)[:MAX_DESC_CHARS]
        rec = make_job_record(
            job_id=f"bending_spoons_{pid}",
            platform="bending_spoons",
            company_name="Bending Spoons",
            company_slug="bending_spoons",
            title=title,
            location=location,
            apply_url=f"https://jobs.bendingspoons.com/positions/{pid}",
            department=", ".join(teams),
            employment_type=emp_type,
            work_mode=work_mode,
            content=desc,
            salary=salary_txt,
            salary_min=s_min,
            salary_max=s_max,
            salary_currency=s_cur,
            salary_period=s_per,
            extracted_at=extracted_at,
        )
        rec["is_us"] = 1 if has_us else 0
        jobs.append(rec)
    return 200, jobs


# ============================================================================
# 8. Remote OK (remoteok.com/api)
# ============================================================================
_REMOTEOK_API_URL = "https://remoteok.com/api"
_REMOTEOK_ANTIBOT_RE = re.compile(
    r"Please mention the word \*\*[A-Z]+\*\* and tag [^\s]+ when applying.+?\(.+?\)\.\s*"
    r"(?:This is a beta feature.+?human\.)?",
    re.S,
)


async def extract_remoteok(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    extracted_at = now_iso()
    st, payload = await http.get_json(_REMOTEOK_API_URL, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    if st != 200 or not isinstance(payload, list):
        return st, []
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for item in payload:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        jid = collapse(item.get("id"))
        title = collapse(item.get("position") or item.get("title"))
        url = collapse(item.get("apply_url") or item.get("url"))
        if not jid or not title or not url or jid in seen:
            continue
        seen.add(jid)
        loc = collapse(item.get("location"))
        s_min = _pos_float(item.get("salary_min"))
        s_max = _pos_float(item.get("salary_max"))
        desc = ""
        if full_content and item.get("description"):
            raw = html_lib.unescape(str(item["description"]))
            raw = _REMOTEOK_ANTIBOT_RE.sub("", raw)
            desc = clean_html(raw)[:MAX_DESC_CHARS]
        posted_iso = _epoch_to_iso(item.get("epoch")) or parse_to_iso(item.get("date"))
        jobs.append(
            make_job_record(
                job_id=f"remoteok_{jid}",
                platform="remoteok",
                company_name=collapse(item.get("company")) or "Unknown",
                company_slug="remoteok",
                title=title,
                location=loc or "Remote",
                apply_url=url,
                work_mode="Remote",
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=str(item.get("epoch") or item.get("date") or ""),
                content=desc,
                salary_min=s_min,
                salary_max=s_max,
                salary_currency="USD" if (s_min or s_max) else "",
                salary_period="year" if (s_min or s_max) else "",
                extracted_at=extracted_at,
            )
        )
    return 200, jobs


# ============================================================================
# 9. We Work Remotely (10 category RSS feeds)
# ============================================================================
_WWR_CATEGORIES = (
    "all-other-remote-jobs",
    "remote-back-end-programming-jobs",
    "remote-customer-support-jobs",
    "remote-design-jobs",
    "remote-devops-sysadmin-jobs",
    "remote-front-end-programming-jobs",
    "remote-full-stack-programming-jobs",
    "remote-management-and-finance-jobs",
    "remote-product-jobs",
    "remote-sales-and-marketing-jobs",
)
_WWR_TITLE_RE = re.compile(r"^(?P<co>[^:]{1,80}):\s+(?P<rest>.{2,})$")


def _wwr_format_location(country: str, region: str, state: str) -> str:
    def is_anywhere(v: str) -> bool:
        return v.lower().startswith("anywhere")

    specific = [v for v in (state, country) if v and not is_anywhere(v)]
    if region and not is_anywhere(region):
        specific.append(region)
    if specific:
        return ", ".join(dict.fromkeys(specific))
    for v in (region, country, state):
        if v:
            return v
    return "Remote"


async def extract_weworkremotely(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    deadline = time.monotonic() + 75.0
    extracted_at = now_iso()
    sem = asyncio.Semaphore(5)
    feeds: List[Tuple[int, str]] = []

    async def fetch_cat(cat: str) -> None:
        async with sem:
            if time.monotonic() >= deadline - 1.0:
                return
            st, txt = await http.get_text(
                f"https://weworkremotely.com/categories/{cat}.rss",
                headers={"User-Agent": "Mozilla/5.0", "Accept": "application/rss+xml, application/xml, text/xml"},
            )
            feeds.append((st, txt or ""))

    await _run_waves(list(_WWR_CATEGORIES), fetch_cat, wave_size=5, deadline=deadline)
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    any_200 = False
    first_st = 0
    for st, xml_text in feeds:
        if first_st == 0:
            first_st = st
        if st != 200 or not xml_text:
            continue
        any_200 = True
        root = parse_xml_safe(xml_text)
        if root is None:
            continue
        for item in root.findall(".//item"):
            guid = collapse(item.findtext("guid"))
            link = collapse(item.findtext("link"))
            if not guid or not link or guid in seen:
                continue
            seen.add(guid)
            raw_title = collapse(item.findtext("title")) or "Untitled"
            m = _WWR_TITLE_RE.match(raw_title)
            company, title = (collapse(m.group("co")), collapse(m.group("rest"))) if m else ("Unknown", raw_title)
            loc = _wwr_format_location(
                collapse(item.findtext("country")),
                collapse(item.findtext("region")),
                collapse(item.findtext("state")),
            )
            pub_raw = collapse(item.findtext("pubDate"))
            posted_iso = parse_to_iso(pub_raw)
            desc = clean_html(item.findtext("description") or "")[:MAX_DESC_CHARS] if full_content else ""
            jobs.append(
                make_job_record(
                    job_id=f"weworkremotely_{guid}",
                    platform="weworkremotely",
                    company_name=company or "Unknown",
                    company_slug="weworkremotely",
                    title=title or "Untitled",
                    location=loc,
                    apply_url=link,
                    department=collapse(item.findtext("category")),
                    employment_type=norm_employment_type(item.findtext("type") or ""),
                    work_mode="Remote",
                    posted_at=posted_iso,
                    date_source="ats_api" if posted_iso else "",
                    raw_timestamp=pub_raw,
                    content=desc,
                    extracted_at=extracted_at,
                )
            )
    return (200 if any_200 else first_st), jobs


# ============================================================================
# 10. Y Combinator (api.ycombinator.com + ycombinator.com/companies/{slug})
# ============================================================================
_YC_COMPANIES_API = "https://api.ycombinator.com/v0.1/companies"
_YC_WEB_HOST = "https://www.ycombinator.com"
_YC_API_CONCURRENCY = 2
_YC_PAGE_CONCURRENCY = 4
_YC_MAX_COMPANY_PAGES = 1_000
_YC_API_BUDGET_S = 330.0
_YC_PAGES_BUDGET_S = 750.0
_YC_TOTAL_BUDGET_S = 1100.0
_YC_REL_AGE_RE = re.compile(
    r"^\s*(?:(?:about|over|almost|around|nearly|less\s+than)\s+)?(\d+|an?)\s*(minute|hour|day|week|month|year)s?(?:\s+ago)?\s*$",
    re.I,
)
_YC_REL_SECS = {"minute": 60, "hour": 3600, "day": 86400, "week": 604800, "month": 2592000, "year": 31536000}
_YC_SAL_RANGE_RE = re.compile(r"([$€£₹])\s*(\d+(?:\.\d+)?)\s*([KkMm])?\s*(?:-|–|to)\s*([$€£₹])?\s*(\d+(?:\.\d+)?)\s*([KkMm])?")
_YC_SAL_SINGLE_RE = re.compile(r"([$€£₹])\s*(\d+(?:\.\d+)?)\s*([KkMm])?")
_YC_SYM_CUR = {"$": "USD", "€": "EUR", "£": "GBP", "₹": "INR"}


def _yc_scale(num: str, suffix: Optional[str]) -> Optional[float]:
    try:
        v = float(num)
    except (TypeError, ValueError):
        return None
    if suffix and suffix.lower() == "k":
        v *= 1_000
    elif suffix and suffix.lower() == "m":
        v *= 1_000_000
    return v if v > 0 else None


def _yc_parse_salary(raw: Any) -> Tuple[Optional[float], Optional[float], str, str]:
    if not isinstance(raw, str) or not raw.strip():
        return None, None, "", ""
    amount, _, suffix = raw.strip().partition(" / ")
    period = norm_period(suffix) if suffix else ""
    m = _YC_SAL_RANGE_RE.search(amount)
    if m:
        s1, n1, k1, s2, n2, k2 = m.groups()
        if not s2 or s2 == s1:
            lo = _yc_scale(n1, k1)
            hi = _yc_scale(n2, k2 or k1)
            return lo, hi, _YC_SYM_CUR[s1], (period or "year")
    m2 = _YC_SAL_SINGLE_RE.search(amount)
    if m2:
        sym, n, k = m2.groups()
        amt = _yc_scale(n, k)
        return amt, amt, _YC_SYM_CUR[sym], (period or "year")
    return None, None, "", ""


def _yc_parse_relative_age(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        return ""
    m = _YC_REL_AGE_RE.match(raw)
    if not m:
        return parse_to_iso(raw) if re.search(r"\d{4}", raw) else ""
    qty_raw = m.group(1).lower()
    qty = 1 if qty_raw in ("a", "an") else int(qty_raw)
    secs = qty * _YC_REL_SECS.get(m.group(2).lower(), 0)
    if secs <= 0:
        return ""
    return (datetime.now(timezone.utc) - timedelta(seconds=secs)).isoformat()


def _yc_compose_description(item: Dict[str, Any]) -> str:
    parts: List[str] = []
    main = item.get("descriptionPlain") or item.get("description")
    for val in (main, item.get("aboutRole"), item.get("responsibilities"), item.get("requirements"), item.get("interview_process")):
        for piece in (val if isinstance(val, list) else [val]):
            if isinstance(piece, str) and piece.strip():
                txt = clean_html(html_lib.unescape(piece))
                if txt and txt not in parts:
                    parts.append(txt)
    return "\n\n".join(parts)[:MAX_DESC_CHARS]


def _yc_apply_detail(rec: Dict[str, Any], page_html: str, expected_id: str) -> None:
    props_job: Dict[str, Any] = {}
    if HAS_BS4:
        soup = BeautifulSoup(page_html, "html.parser")
        for node in soup.find_all(attrs={"data-page": True}):
            try:
                payload = json.loads(str(node["data-page"]))
            except ValueError:
                continue
            cand = ((payload.get("props") or {}).get("job")) if isinstance(payload, dict) else None
            if isinstance(cand, dict):
                if expected_id and str(cand.get("id")) != expected_id:
                    return
                props_job = cand
                break
    else:
        for raw in re.findall(r'data-page="([^"]+)"', page_html):
            try:
                payload = json.loads(html_lib.unescape(raw))
            except ValueError:
                continue
            cand = ((payload.get("props") or {}).get("job")) if isinstance(payload, dict) else None
            if isinstance(cand, dict):
                if expected_id and str(cand.get("id")) != expected_id:
                    return
                props_job = cand
                break

    postings = extract_jsonld_job_postings(page_html)
    jp = postings[0] if postings else {}
    desc = clean_html(str(jp.get("description") or "")) if jp.get("description") else ""
    if desc:
        interview = props_job.get("interview_process")
        if isinstance(interview, str) and interview.strip():
            sec = clean_html(html_lib.unescape(interview))
            if sec and sec not in desc:
                desc = f"{desc}\n\n{sec}"
        rec["content"] = desc[:MAX_DESC_CHARS]
    elif props_job:
        composed = _yc_compose_description(props_job)
        if composed:
            rec["content"] = composed

    if jp.get("datePosted"):
        iso = parse_to_iso(jp["datePosted"])
        if iso:
            rec["posted_at"] = iso
            rec["raw_timestamp"] = str(jp["datePosted"])
            rec["date_source"] = "json_ld"

    if rec.get("salary_min") is None and rec.get("salary_max") is None and props_job.get("salaryRange"):
        s_min, s_max, s_cur, s_per = _yc_parse_salary(props_job.get("salaryRange"))
        if s_min is not None or s_max is not None:
            rec["salary"] = str(props_job.get("salaryRange")).strip()
            rec["salary_min"] = s_min
            rec["salary_max"] = s_max
            rec["salary_currency"] = s_cur
            rec["salary_period"] = s_per


async def extract_ycombinator(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    """Extract hiring YC companies from public api.ycombinator.com + /companies/{slug}."""
    t0 = time.monotonic()
    api_deadline = t0 + _YC_API_BUDGET_S
    pages_deadline = t0 + _YC_PAGES_BUDGET_S
    total_deadline = t0 + _YC_TOTAL_BUDGET_S
    extracted_at = now_iso()

    hiring_slugs: List[str] = []
    seen_slugs: set[str] = set()
    api_sem = asyncio.Semaphore(_YC_API_CONCURRENCY)
    api_hdrs = {"Accept": "application/json", "User-Agent": "Mozilla/5.0"}

    def absorb_companies(payload: Any) -> int:
        if not isinstance(payload, dict):
            return 0
        added = 0
        for c in payload.get("companies") or []:
            if not isinstance(c, dict):
                continue
            cs = collapse(c.get("slug"))
            if not cs or cs in seen_slugs:
                continue
            seen_slugs.add(cs)
            added += 1
            if "isHiring" in (c.get("badges") or []):
                hiring_slugs.append(cs)
        return added

    async def fetch_api_page(page: int) -> Tuple[int, Any]:
        async with api_sem:
            if time.monotonic() >= api_deadline - 1.0:
                return 0, None
            return await http.get_json(f"{_YC_COMPANIES_API}?page={page}", headers=api_hdrs)

    first_st, first_data = await fetch_api_page(1)
    if first_st != 200 or not isinstance(first_data, dict):
        return first_st, []
    absorb_companies(first_data)
    total_pages = int(first_data.get("totalPages") or 0)
    if total_pages >= 1:
        cap = min(total_pages, _YC_MAX_COMPANY_PAGES)
        page_nums = list(range(2, cap + 1))

        async def _get_and_absorb(pn: int) -> None:
            st, d = await fetch_api_page(pn)
            if st == 200:
                absorb_companies(d)

        if page_nums:
            await _run_waves(page_nums, _get_and_absorb, wave_size=6, deadline=api_deadline)
    else:
        for pn in range(2, _YC_MAX_COMPANY_PAGES + 1):
            if time.monotonic() >= api_deadline - 1.0:
                break
            st, d = await fetch_api_page(pn)
            if st != 200 or not absorb_companies(d):
                break

    if not hiring_slugs:
        return 200, []

    jobs: List[Dict[str, Any]] = []
    seen_jobs: set[str] = set()
    page_sem = asyncio.Semaphore(_YC_PAGE_CONCURRENCY)
    html_hdrs = {"Accept": "text/html,*/*", "User-Agent": "Mozilla/5.0"}

    async def fetch_company(cslug: str) -> None:
        async with page_sem:
            if time.monotonic() >= pages_deadline - 1.0:
                return
            st, body = await http.get_text(f"{_YC_WEB_HOST}/companies/{cslug}", headers=html_hdrs, max_retries=2)
        if st != 200 or not body:
            return
        decoded = html_lib.unescape(body)
        arr_txt = _extract_balanced_array(decoded, '"jobPostings":')
        if not arr_txt:
            return
        try:
            postings = json.loads(arr_txt)
        except ValueError:
            return
        if not isinstance(postings, list):
            return
        for item in postings:
            if not isinstance(item, dict):
                continue
            aid = collapse(item.get("id"))
            title = collapse(item.get("title"))
            upath = collapse(item.get("url"))
            if not aid or not title or not upath or aid in seen_jobs:
                continue
            seen_jobs.add(aid)
            job_url = upath if upath.startswith("http") else f"{_YC_WEB_HOST}{upath}"
            apply_raw = collapse(item.get("applyUrl"))
            # Avoid YC's login wall URL when the public job page URL is readable directly.
            is_auth_wall = "account.ycombinator.com/authenticate" in apply_raw.lower()
            apply_url = apply_raw if (apply_raw.startswith(("http://", "https://")) and not is_auth_wall) else job_url
            raw_sal = collapse(item.get("salaryRange"))
            s_min, s_max, s_cur, s_per = _yc_parse_salary(raw_sal)
            raw_age = collapse(item.get("createdAt"))
            posted_iso = _yc_parse_relative_age(raw_age)
            desc = _yc_compose_description(item) if full_content else ""
            rec = make_job_record(
                job_id=f"ycombinator_{aid}",
                platform="ycombinator",
                company_name=collapse(item.get("companyName")) or cslug,
                company_slug=cslug,
                title=title,
                location=collapse(item.get("location")),
                apply_url=apply_url,
                department=collapse(item.get("prettyRole")),
                employment_type=norm_employment_type(item.get("type") or ""),
                work_mode=norm_work_mode(item.get("location") or ""),
                posted_at=posted_iso,
                date_source="yc_relative" if posted_iso else "",
                raw_timestamp=raw_age,
                content=desc,
                salary=raw_sal if (s_min is not None or s_max is not None) else "",
                salary_min=s_min,
                salary_max=s_max,
                salary_currency=s_cur,
                salary_period=s_per,
                extracted_at=extracted_at,
            )
            rec["_yc_id"] = aid
            rec["_yc_detail_url"] = job_url
            jobs.append(rec)

    await _run_waves(hiring_slugs, fetch_company, wave_size=12, deadline=pages_deadline)

    if full_content and jobs and time.monotonic() < total_deadline - 2.0:
        recent_cutoff = (datetime.now(timezone.utc) - timedelta(days=35)).isoformat()
        to_enrich = [
            r for r in jobs
            if not r.get("content")
            and "www.ycombinator.com" in (r.get("_yc_detail_url") or "")
            and (not r.get("posted_at") or r["posted_at"] >= recent_cutoff)
        ]
        # Enrich freshest jobs first (US roles ahead of non-US at equal age) so deadline trims oldest rows.
        to_enrich.sort(key=lambda r: (1 if r.get("is_us") else 0, r.get("posted_at") or ""), reverse=True)
        det_sem = asyncio.Semaphore(_YC_PAGE_CONCURRENCY)
        enrich_ok = 0
        enrich_fail = 0

        async def hydrate(rec: Dict[str, Any]) -> None:
            nonlocal enrich_ok, enrich_fail
            async with det_sem:
                if time.monotonic() >= total_deadline - 1.0:
                    return
                dst, body = await http.get_text(rec["_yc_detail_url"], headers=html_hdrs, max_retries=2)
            if dst == 200 and body:
                _yc_apply_detail(rec, body, rec["_yc_id"])
                if len(rec.get("content") or "") >= 50:
                    enrich_ok += 1
                else:
                    enrich_fail += 1
            else:
                enrich_fail += 1

        await _run_waves(to_enrich, hydrate, wave_size=12, deadline=total_deadline)
        print(
            f"[ycombinator] hiring={len(hiring_slugs)} listed={len(jobs)} to_enrich={len(to_enrich)} enrich_ok={enrich_ok} enrich_fail={enrich_fail}",
            flush=True,
        )

    for rec in jobs:
        rec.pop("_yc_id", None)
        rec.pop("_yc_detail_url", None)
    return 200, jobs
