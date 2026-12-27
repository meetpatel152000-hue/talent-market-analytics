"""Wave 2B pure-HTTP single-source US job feeds.

Ported from kalil0321/ats-scrapers using only AsyncHTTPClient + stdlib (+ optional bs4):
- mercor: single anonymous JSON explore feed (contract AI/tech roles)
- higherme: official twice-daily bulk XML feed (retail & hospitality)
- harri: public hospitality/retail search API + JSON-LD detail pages
- edjoin: California K-12 LoadJobs API + JSON-LD detail pages
- apploi: healthcare/senior living sitemap + range-split search API
- usajobs: US federal government API (env-gated on USAJOBS_API_KEY)
"""
from __future__ import annotations

import asyncio
import html as html_lib
import io
import json
import os
import re
import time
import xml.etree.ElementTree as ET
from collections import Counter, deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode, urlsplit

from ._common import (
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
from .wave2_single_sources import _pos_float, _run_waves

MAX_DESC_CHARS = 25_000


def _slugify(text: str) -> str:
    s = re.sub(r"[^\w\s-]", "", (text or "").lower())
    return re.sub(r"[-\s]+", "-", s).strip("-")


async def _fetch_large_text(http: Any, url: str, headers: Dict[str, str], max_bytes: int = 25_000_000) -> Tuple[int, str]:
    fn = getattr(http, "request_raw", None)
    if fn is not None:
        st, txt, _ = await fn("GET", url, headers=headers, max_bytes=max_bytes)
        return st, txt or ""
    st, txt = await http.get_text(url, headers=headers)
    return st, txt or ""


# ============================================================================
# 1. Mercor (aws.api.mercor.com — single anonymous explore JSON response)
# ============================================================================
_MERCOR_API_URL = "https://aws.api.mercor.com/work/listings-explore-page"
_MERCOR_WORK_BASE = "https://work.mercor.com"
_MERCOR_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    # Literal Bearer header with empty token enables Mercor's anonymous explore API.
    "Authorization": "Bearer",
    "Origin": "https://work.mercor.com",
    "Referer": "https://work.mercor.com/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
    ),
    "X-Client-Ip": "true",
}


async def extract_mercor(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    extracted_at = now_iso()
    st, payload = await http.get_json(_MERCOR_API_URL, headers=_MERCOR_HEADERS)
    if st != 200 or not isinstance(payload, dict):
        return st, []
    listings = payload.get("listings")
    if not isinstance(listings, list):
        return st, []

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for item in listings:
        if not isinstance(item, dict):
            continue
        lid = collapse(item.get("listingId"))
        title = collapse(item.get("title"))
        if not lid or not title or lid in seen:
            continue
        seen.add(lid)
        s_min = _pos_float(item.get("rateMin"))
        s_max = _pos_float(item.get("rateMax"))
        freq = collapse(item.get("payRateFrequency")).lower()
        period = norm_period(freq) if freq else ""
        wa = collapse(item.get("workArrangement"))
        work_mode = norm_work_mode(wa)
        loc = collapse(item.get("location"))
        raw_date = str(item.get("postedAt") or "")
        posted_iso = parse_to_iso(raw_date)
        desc = clean_html(str(item.get("description") or ""))[:MAX_DESC_CHARS] if full_content else ""
        jobs.append(
            make_job_record(
                job_id=f"mercor_{lid}",
                platform="mercor",
                company_name=collapse(item.get("companyName")) or "Mercor",
                company_slug="mercor",
                title=title,
                location=loc or ("Remote" if work_mode == "Remote" else ""),
                apply_url=f"{_MERCOR_WORK_BASE}/jobs/{lid}/{_slugify(title)}",
                employment_type="CONTRACT",
                work_mode=work_mode,
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=raw_date,
                content=desc,
                salary_min=s_min,
                salary_max=s_max,
                salary_currency="USD" if (s_min is not None or s_max is not None) else "",
                salary_period=period,
                extracted_at=extracted_at,
            )
        )
    return 200, jobs


# ============================================================================
# 2. HigherMe (official bulk XML feed — retail & hospitality)
# ============================================================================
_HIGHERME_FEED_URL = "https://api.higherme.com/classic/xml/indeed-ats"
_HIGHERME_JOB_ID_RE = re.compile(r"/jobs/([A-Za-z0-9_-]+)")
_HIGHERME_UNSAFE_RE = re.compile(rb"<!\s*(?:DOCTYPE|ENTITY)\b", re.I)


def _higherme_canonical(raw_url: str, ref_num: str) -> Tuple[str, str]:
    cleaned = raw_url.strip()
    m = _HIGHERME_JOB_ID_RE.search(cleaned)
    if m:
        jid = m.group(1)
        return jid, f"https://app.higherme.com/jobs/{jid}"
    if cleaned.startswith(("http://", "https://")):
        p = urlsplit(cleaned)
        return ref_num, f"{p.scheme}://{p.netloc}{p.path}"
    return ref_num, f"https://app.higherme.com/jobs/{ref_num}"


async def extract_higherme(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    extracted_at = now_iso()
    st, xml_text = await _fetch_large_text(
        http,
        _HIGHERME_FEED_URL,
        {"User-Agent": "Mozilla/5.0", "Accept": "application/xml, text/xml;q=0.9, */*;q=0.8"},
        max_bytes=40_000_000,
    )
    if st != 200 or not xml_text:
        return st, []
    raw_bytes = xml_text.encode("utf-8", errors="replace")
    head = raw_bytes[:4096].lstrip(b"\xef\xbb\xbf").lstrip()
    if _HIGHERME_UNSAFE_RE.search(head):
        return 422, []

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    try:
        ctx = ET.iterparse(io.BytesIO(raw_bytes), events=("start", "end"))
        root_ok = False
        for event, elem in ctx:
            tag = elem.tag.split("}", 1)[-1]
            if event == "start" and not root_ok:
                root_ok = True
                if tag != "source":
                    return 502, []
                continue
            if event != "end" or tag != "job":
                continue
            title = collapse(html_lib.unescape(elem.findtext("title") or ""))
            company = collapse(html_lib.unescape(elem.findtext("company") or ""))
            ref_num = collapse(elem.findtext("referencenumber"))
            raw_url = collapse(elem.findtext("url"))
            if not title or not company or (not raw_url and not ref_num):
                elem.clear()
                continue
            jid, canon_url = _higherme_canonical(raw_url, ref_num)
            if not jid or jid in seen:
                elem.clear()
                continue
            seen.add(jid)
            city = collapse(html_lib.unescape(elem.findtext("city") or ""))
            state = collapse(html_lib.unescape(elem.findtext("state") or ""))
            country = collapse(html_lib.unescape(elem.findtext("country") or ""))
            loc = ", ".join(dict.fromkeys(p for p in (city, state, country) if p))
            cc = country.upper() if (len(country) == 2 and country.isalpha()) else ""
            raw_date = collapse(elem.findtext("date"))
            posted_iso = parse_to_iso(raw_date)
            desc = clean_html(elem.findtext("description") or "")[:MAX_DESC_CHARS] if full_content else ""
            jobs.append(
                make_job_record(
                    job_id=f"higherme_{jid}",
                    platform="higherme",
                    company_name=company,
                    company_slug="higherme",
                    title=title,
                    location=loc,
                    country_code=cc,
                    apply_url=canon_url,
                    employment_type=norm_employment_type(elem.findtext("jobtype") or ""),
                    work_mode="Remote" if "remote" in loc.lower() else "",
                    posted_at=posted_iso,
                    date_source="ats_api" if posted_iso else "",
                    raw_timestamp=raw_date,
                    salary=collapse(html_lib.unescape(elem.findtext("salary") or "")),
                    content=desc,
                    extracted_at=extracted_at,
                )
            )
            elem.clear()
    except ET.ParseError:
        return (200 if jobs else 502), jobs
    return 200, jobs


# ============================================================================
# 3. Harri (gateway.harri.com search API + JSON-LD detail)
# ============================================================================
_HARRI_SEARCH_URL = "https://gateway.harri.com/core/api/v1/harri_search/search_jobs"
_HARRI_PAGE_SIZE = 500
_HARRI_MAX_PAGES = 20
_HARRI_DETAIL_CONCURRENCY = 4
_HARRI_LIST_BUDGET_S = 180.0
_HARRI_TOTAL_BUDGET_S = 540.0
_HARRI_CC_CURRENCY = {
    "US": "USD", "GB": "GBP", "UK": "GBP", "CA": "CAD", "AU": "AUD",
    "IE": "EUR", "DE": "EUR", "FR": "EUR", "ES": "EUR", "IT": "EUR", "NL": "EUR", "AE": "AED",
}


async def extract_harri(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    t0 = time.monotonic()
    list_deadline = t0 + _HARRI_LIST_BUDGET_S
    total_deadline = t0 + _HARRI_TOTAL_BUDGET_S
    extracted_at = now_iso()
    headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json", "Content-Type": "application/json"}
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    first_status = 0
    start = 0

    for page_idx in range(_HARRI_MAX_PAGES):
        if page_idx > 0 and time.monotonic() >= list_deadline:
            break
        size = min(_HARRI_PAGE_SIZE, 10_000 - start)
        if size <= 0:
            break
        st, payload = await http.post_json(_HARRI_SEARCH_URL, {"size": size, "start": start}, headers=headers)
        if page_idx == 0:
            first_status = st
        if st != 200 or not isinstance(payload, dict):
            break
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        results = data.get("results") if isinstance(data.get("results"), list) else []
        if not results:
            break
        for item in results:
            if not isinstance(item, dict):
                continue
            jid = collapse(item.get("id"))
            brand = item.get("brand") if isinstance(item.get("brand"), dict) else {}
            pos = item.get("position") if isinstance(item.get("position"), dict) else {}
            company = collapse(brand.get("external_business_name") or brand.get("name"))
            title = collapse(pos.get("name") or item.get("aliasPosition"))
            if not jid or not company or not title or jid in seen:
                continue
            seen.add(jid)
            brand_slug = collapse(brand.get("slug"))
            url = f"https://harri.com/{brand_slug}/job/{jid}" if brand_slug else f"https://harri.com/jobs/{jid}"
            locs = item.get("locations") if isinstance(item.get("locations"), list) else []
            loc_str = ""
            cc = ""
            if locs and isinstance(locs[0], dict):
                l0 = locs[0]
                loc_str = ", ".join(p for p in (collapse(l0.get("city")), collapse(l0.get("state")), collapse(l0.get("country"))) if p)
                raw_cc = collapse(l0.get("country_code")).upper()
                cc = raw_cc if len(raw_cc) == 2 else ""
            s_min = _pos_float(item.get("compensation_from"))
            s_max = _pos_float(item.get("compensation_to"))
            rate = item.get("rate") if isinstance(item.get("rate"), dict) else {}
            period = norm_period(collapse(rate.get("code")).replace("PER_", ""))
            cur = _HARRI_CC_CURRENCY.get(cc, "") if (s_min is not None or s_max is not None) else ""
            raw_date = str(item.get("posted_date") or item.get("created_at") or item.get("date_posted") or "")
            posted_iso = parse_to_iso(raw_date)
            emp_raw = item.get("employment_types") or item.get("employment_type") or ""
            if isinstance(emp_raw, list):
                emp_raw = emp_raw[0] if emp_raw else ""
            jobs.append(
                make_job_record(
                    job_id=f"harri_{jid}",
                    platform="harri",
                    company_name=company,
                    company_slug=brand_slug or "harri",
                    title=title,
                    location=loc_str,
                    country_code=cc,
                    apply_url=url,
                    employment_type=norm_employment_type(emp_raw),
                    posted_at=posted_iso,
                    date_source="ats_api" if posted_iso else "",
                    raw_timestamp=raw_date,
                    salary_min=s_min,
                    salary_max=s_max,
                    salary_currency=cur,
                    salary_period=period,
                    extracted_at=extracted_at,
                )
            )
        hits = int(data.get("hits") or 0)
        start += len(results)
        if (hits and start >= hits) or len(results) < size:
            break

    closed_ids: set[str] = set()
    if full_content and jobs and time.monotonic() < total_deadline - 2.0:
        # Prioritize US jobs first so bounded detail budget maximizes US JD coverage.
        targets = sorted(jobs, key=lambda r: (1 if r.get("is_us") else 0, r.get("posted_at") or ""), reverse=True)[:800]
        sem = asyncio.Semaphore(_HARRI_DETAIL_CONCURRENCY)
        html_hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html"}

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= total_deadline - 1.0:
                    return
                dst, body = await http.get_text(rec["apply_url"], headers=html_hdrs, max_retries=1)
            if dst in (404, 410):
                closed_ids.add(rec["job_id"])
                return
            if dst == 200 and body:
                postings = extract_jsonld_job_postings(body)
                if postings:
                    jp = postings[0]
                    if jp.get("description"):
                        rec["content"] = clean_html(str(jp["description"]))[:MAX_DESC_CHARS]
                    if not rec.get("posted_at") and jp.get("datePosted"):
                        iso = parse_to_iso(jp["datePosted"])
                        if iso:
                            rec["posted_at"] = iso
                            rec["raw_timestamp"] = str(jp["datePosted"])
                            rec["date_source"] = "json_ld"

        await _run_waves(targets, hydrate, wave_size=12, deadline=total_deadline)

    out = [r for r in jobs if r["job_id"] not in closed_ids]
    return (200 if out or first_status == 200 else first_status), out


# ============================================================================
# 4. EdJoin (edjoin.org/Home/LoadJobs + JSON-LD detail)
# ============================================================================
_EDJOIN_SITE = "https://www.edjoin.org"
_EDJOIN_LISTING = (
    f"{_EDJOIN_SITE}/Home/LoadJobs?rows={{rows}}&page={{page}}&sort=postingID&sortVal=0&order=desc"
    "&keywords=&location=&searchType=all&regions=&jobTypes=&days=0&empType=&catID=0&onlineApps="
    "&recruitmentCenterID=0&stateID=0&regionID=0&districtID=0&searchID=0"
)
_EDJOIN_DATE_RE = re.compile(r"/Date\((-?\d+)\)/")
_EDJOIN_ROWS = 1_000
_EDJOIN_MAX_PAGES = 30
_EDJOIN_DETAIL_CONCURRENCY = 4
_EDJOIN_TOTAL_BUDGET_S = 540.0


def _edjoin_ms_to_iso(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    m = _EDJOIN_DATE_RE.fullmatch(raw.strip())
    if not m or int(m.group(1)) <= 0:
        return ""
    return datetime.fromtimestamp(int(m.group(1)) / 1000.0, tz=timezone.utc).isoformat()


async def extract_edjoin(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    deadline = time.monotonic() + _EDJOIN_TOTAL_BUDGET_S
    extracted_at = now_iso()
    today_date = datetime.now(timezone.utc).date().isoformat()
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    first_status = 0
    headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/html"}

    for page in range(1, _EDJOIN_MAX_PAGES + 1):
        if page > 1 and time.monotonic() >= deadline - 120.0:
            break
        st, body = await http.get_json(_EDJOIN_LISTING.format(rows=_EDJOIN_ROWS, page=page), headers=headers)
        if page == 1:
            first_status = st
        if st != 200 or not isinstance(body, dict):
            break
        rows = body.get("data")
        if not isinstance(rows, list) or not rows:
            break
        for row in rows:
            if not isinstance(row, dict):
                continue
            pid = row.get("postingID")
            if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
                continue
            sid = str(pid)
            if sid in seen:
                continue
            seen.add(sid)
            until_iso = _edjoin_ms_to_iso(row.get("displayUntil"))
            if until_iso and until_iso[:10] < today_date:
                continue
            created_iso = _edjoin_ms_to_iso(row.get("CreationDate"))
            title = collapse(row.get("positionTitle")) or f"EdJoin Posting {sid}"
            district = collapse(row.get("districtName") or row.get("employerName")) or "California School District"
            city = collapse(row.get("city"))
            county = collapse(row.get("countyName"))
            loc = ", ".join(p for p in (city or county, "CA") if p)
            jobs.append(
                make_job_record(
                    job_id=f"edjoin_{sid}",
                    platform="edjoin",
                    company_name=district,
                    company_slug="edjoin",
                    title=title,
                    location=loc,
                    country_code="US",
                    apply_url=f"{_EDJOIN_SITE}/Home/JobPosting/{sid}",
                    posted_at=created_iso,
                    date_source="ats_api" if created_iso else "",
                    raw_timestamp=str(row.get("CreationDate") or ""),
                    extracted_at=extracted_at,
                )
            )
        total = int(body.get("totalRecords") or 0)
        if (total and page * _EDJOIN_ROWS >= total) or len(rows) < _EDJOIN_ROWS:
            break

    expired_ids: set[str] = set()
    if full_content and jobs and time.monotonic() < deadline - 2.0:
        targets = sorted(jobs, key=lambda r: r.get("posted_at") or "", reverse=True)[:500]
        sem = asyncio.Semaphore(_EDJOIN_DETAIL_CONCURRENCY)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, page_html = await http.get_text(rec["apply_url"], headers={"User-Agent": "Mozilla/5.0", "Accept": "text/html"}, max_retries=1)
            if dst in (404, 410):
                expired_ids.add(rec["job_id"])
                return
            if dst != 200 or not page_html:
                return
            postings = extract_jsonld_job_postings(page_html)
            if not postings:
                return
            jp = postings[0]
            vt = str(jp.get("validThrough") or "")
            if vt and re.match(r"^\d{4}-\d{2}-\d{2}", vt) and vt[:10] < today_date:
                expired_ids.add(rec["job_id"])
                return
            if jp.get("description"):
                rec["content"] = clean_html(str(jp["description"]))[:MAX_DESC_CHARS]
            org = jp.get("hiringOrganization")
            if isinstance(org, dict) and collapse(org.get("name")):
                rec["company_name"] = collapse(org["name"])
            if jp.get("datePosted"):
                iso = parse_to_iso(jp["datePosted"])
                if iso:
                    rec["posted_at"] = iso
                    rec["raw_timestamp"] = str(jp["datePosted"])
                    rec["date_source"] = "json_ld"
            if jp.get("employmentType"):
                et = jp["employmentType"]
                rec["employment_type"] = norm_employment_type(et[0] if isinstance(et, list) and et else et)

        await _run_waves(targets, hydrate, wave_size=12, deadline=deadline)

    out = [r for r in jobs if r["job_id"] not in expired_ids]
    return (200 if out or first_status == 200 else first_status), out


# ============================================================================
# 5. Apploi (sitemap.xml + ats-integrations.apploi.com/search/jobs/)
# ============================================================================
_APPLOI_SITE = "https://apply-jobs.apploi.com"
_APPLOI_INDEX = f"{_APPLOI_SITE}/sitemap.xml"
_APPLOI_SEARCH = "https://ats-integrations.apploi.com/search/jobs/"
_APPLOI_PAGE = 1000
_APPLOI_TEAM_BATCH = 400
_APPLOI_TEAM_TAIL = 63
_APPLOI_JOB_SITEMAP_RE = re.compile(rf"{re.escape(_APPLOI_SITE)}/sitemap/\d+\.xml")
_APPLOI_POSTING_RE = re.compile(rf"{re.escape(_APPLOI_SITE)}/job/(\d+)/?")
_APPLOI_US_STATES = frozenset({
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut", "delaware",
    "district of columbia", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan", "minnesota",
    "mississippi", "missouri", "montana", "nebraska", "nevada", "new hampshire", "new jersey",
    "new mexico", "new york", "north carolina", "north dakota", "ohio", "oklahoma", "oregon",
    "pennsylvania", "rhode island", "south carolina", "south dakota", "tennessee", "texas", "utah",
    "vermont", "virginia", "washington", "west virginia", "wisconsin", "wyoming",
})


async def _apploi_fetch_rows(http: Any, low: int, high: int, page: int) -> List[Dict[str, Any]]:
    qs = urlencode({"language": "en", "page": page, "size": _APPLOI_PAGE, "teams": ",".join(str(t) for t in range(low, high + 1))})
    st, body = await http.get_json(f"{_APPLOI_SEARCH}?{qs}", headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    if st != 200 or not isinstance(body, dict):
        return []
    data = body.get("data")
    return [r for r in data if isinstance(r, dict)] if isinstance(data, list) else []


async def extract_apploi(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    t0 = time.monotonic()
    deadline = t0 + 540.0
    extracted_at = now_iso()

    st_idx, idx_xml = await http.get_text(_APPLOI_INDEX, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/xml"})
    valid_ids: set[str] = set()
    if st_idx == 200 and idx_xml:
        root = parse_xml_safe(idx_xml)
        if root is not None:
            maps = [collapse(n.text) for n in root.findall(".//{*}loc") if _APPLOI_JOB_SITEMAP_RE.fullmatch(collapse(n.text))]
            for sm_url in maps[:30]:
                if time.monotonic() >= deadline - 240.0:
                    break
                st_sm, sm_xml = await http.get_text(sm_url, headers={"User-Agent": "Mozilla/5.0"})
                if st_sm == 200 and sm_xml:
                    sm_root = parse_xml_safe(sm_xml)
                    if sm_root is not None:
                        for loc in sm_root.findall(".//{*}loc"):
                            m = _APPLOI_POSTING_RE.fullmatch(collapse(loc.text))
                            if m:
                                valid_ids.add(m.group(1))

    found: Dict[str, Dict[str, Any]] = {}
    top = 0
    start = 1
    pending: deque[Tuple[int, int]] = deque()
    while (pending or start <= top + _APPLOI_TEAM_TAIL * _APPLOI_TEAM_BATCH) and time.monotonic() < deadline - 2.0:
        if not pending:
            pending.append((start, start + _APPLOI_TEAM_BATCH - 1))
            start += _APPLOI_TEAM_BATCH
        low, high = pending.popleft()
        rows = await _apploi_fetch_rows(http, low, high, 1)
        if len(rows) >= _APPLOI_PAGE and low < high:
            mid = (low + high) // 2
            pending.extendleft([(mid + 1, high), (low, mid)])
            continue
        for row in rows:
            tid = row.get("team_id")
            if isinstance(tid, int) and not isinstance(tid, bool):
                top = max(top, tid)
            pid = collapse(row.get("id"))
            if pid and row.get("published") is True and row.get("hidden") is False and collapse(row.get("name")):
                if not valid_ids or pid in valid_ids:
                    found[pid] = row

    jobs: List[Dict[str, Any]] = []
    for pid, row in found.items():
        brand = collapse(row.get("brand_name"))
        city = collapse(row.get("city"))
        state = collapse(row.get("state"))
        loc = ", ".join(p for p in (city, state) if p)
        cc = "US" if state.lower() in _APPLOI_US_STATES else ""
        s_min = _pos_float(row.get("salary_min") or row.get("min_salary"))
        s_max = _pos_float(row.get("salary_max") or row.get("max_salary"))
        period = norm_period(collapse(row.get("salary_type") or row.get("pay_period")).replace("PER_", ""))
        raw_date = str(row.get("published_date") or "")
        posted_iso = parse_to_iso(raw_date)
        desc = clean_html(row.get("description") or "")[:MAX_DESC_CHARS] if full_content else ""
        jobs.append(
            make_job_record(
                job_id=f"apploi_{pid}",
                platform="apploi",
                company_name=brand or "Apploi Employer",
                company_slug=str(row.get("team_id") or "apploi"),
                title=collapse(row.get("name")),
                location=loc,
                country_code=cc,
                apply_url=f"{_APPLOI_SITE}/job/{pid}",
                employment_type=norm_employment_type(row.get("job_type") or ""),
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=raw_date,
                salary_min=s_min,
                salary_max=s_max,
                salary_currency="USD" if (cc == "US" and (s_min is not None or s_max is not None)) else "",
                salary_period=period,
                content=desc,
                extracted_at=extracted_at,
            )
        )
    return (200 if jobs or st_idx == 200 else st_idx), jobs


# ============================================================================
# 6. USAJOBS (data.usajobs.gov — env-gated on USAJOBS_API_KEY)
# ============================================================================
_USAJOBS_API_URL = "https://data.usajobs.gov/api/Search"
_USAJOBS_PAGE_SIZE = 500
_USAJOBS_MAX_PAGES = 60


async def extract_usajobs(http: Any, slug: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    api_key = os.environ.get("USAJOBS_API_KEY", "").strip()
    if not api_key:
        print("[usajobs] Skipping: USAJOBS_API_KEY env var is not set (register free at developer.usajobs.gov).", flush=True)
        return 401, []
    ua = os.environ.get("USAJOBS_USER_AGENT", "talent-market-analytics (open jobs sync)").strip()
    headers = {
        "Host": "data.usajobs.gov",
        "User-Agent": ua,
        "Authorization-Key": api_key,
        "Accept": "application/json",
    }
    deadline = time.monotonic() + 270.0
    extracted_at = now_iso()
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    first_status = 0

    for page in range(1, _USAJOBS_MAX_PAGES + 1):
        if page > 1 and time.monotonic() >= deadline - 1.0:
            break
        qs = urlencode({"ResultsPerPage": _USAJOBS_PAGE_SIZE, "Page": page})
        st, payload = await http.get_json(f"{_USAJOBS_API_URL}?{qs}", headers=headers)
        if page == 1:
            first_status = st
        if st != 200 or not isinstance(payload, dict):
            break
        res = payload.get("SearchResult") if isinstance(payload.get("SearchResult"), dict) else {}
        items = res.get("SearchResultItems") or []
        if not items:
            break
        for item in items:
            desc_obj = item.get("MatchedObjectDescriptor") if isinstance(item, dict) else None
            if not isinstance(desc_obj, dict):
                continue
            pid = collapse(desc_obj.get("PositionID"))
            title = collapse(desc_obj.get("PositionTitle"))
            url = desc_obj.get("PositionURI") or desc_obj.get("ApplyURI") or ""
            if isinstance(url, list) and url:
                url = url[0]
            url = collapse(url)
            if not pid or not title or not url or pid in seen:
                continue
            seen.add(pid)
            org = collapse(desc_obj.get("OrganizationName") or desc_obj.get("DepartmentName")) or "U.S. Federal Government"
            locs = desc_obj.get("PositionLocation") or []
            loc_names = [collapse(l.get("LocationName")) for l in locs if isinstance(l, dict) and collapse(l.get("LocationName"))]
            loc = "; ".join(loc_names[:3]) + (f" (+{len(loc_names) - 3} more)" if len(loc_names) > 3 else "")
            sched = (desc_obj.get("PositionSchedule") or [{}])[0]
            emp_name = collapse(sched.get("Name")) if isinstance(sched, dict) else ""
            rem = (desc_obj.get("PositionRemuneration") or [{}])[0]
            s_min = _pos_float(rem.get("MinimumRange")) if isinstance(rem, dict) else None
            s_max = _pos_float(rem.get("MaximumRange")) if isinstance(rem, dict) else None
            s_per = norm_period(collapse(rem.get("RateIntervalCode")).replace("Per ", "")) if isinstance(rem, dict) else ""
            ud = ((desc_obj.get("UserArea") or {}).get("Details") or {}) if isinstance(desc_obj.get("UserArea"), dict) else {}
            desc_html = ud.get("JobSummary") if isinstance(ud, dict) else ""
            raw_date = str(desc_obj.get("PublicationStartDate") or "")
            posted_iso = parse_to_iso(raw_date)
            jobs.append(
                make_job_record(
                    job_id=f"usajobs_{pid}",
                    platform="usajobs",
                    company_name=org,
                    company_slug="usajobs",
                    title=title,
                    location=loc,
                    country_code="US",
                    apply_url=url,
                    department=collapse(desc_obj.get("DepartmentName")),
                    employment_type=norm_employment_type(emp_name),
                    posted_at=posted_iso,
                    date_source="ats_api" if posted_iso else "",
                    raw_timestamp=raw_date,
                    salary_min=s_min,
                    salary_max=s_max,
                    salary_currency="USD" if (s_min is not None or s_max is not None) else "",
                    salary_period=s_per,
                    content=clean_html(desc_html)[:MAX_DESC_CHARS] if (full_content and desc_html) else "",
                    extracted_at=extracted_at,
                )
            )
        ua_obj = res.get("UserArea") if isinstance(res.get("UserArea"), dict) else {}
        page_total = int(ua_obj.get("NumberOfPages") or 0)
        if (page_total and page >= page_total) or len(items) < _USAJOBS_PAGE_SIZE:
            break
    return (200 if jobs or first_status == 200 else first_status), jobs
