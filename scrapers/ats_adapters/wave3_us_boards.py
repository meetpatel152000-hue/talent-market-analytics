"""Wave 3 pure-HTTP US multi-tenant ATS adapters (+15,170 boards from Kalil CSVs).

- careerplug: SMB / auto / retail / franchise boards ({slug}.careerplug.com/jobs)
- hiringthing: payroll/HR partner SMB boards (custom domains supported)
- applitrack: Frontline K-12 portals (Output.asp?all=1 inert JS markup; skips PDFs)
- catsone: staffing & recruiting portals (React Router turbo-stream JSON)
- peopleadmin: US colleges & universities (postings + pools HTML pagination)
- applicantstack: SMB / local gov boards (HTML openings table + robots.txt check)
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

from ._common import (
    HAS_BS4,
    apply_jsonld_to_record,
    clean_html,
    collapse,
    extract_jsonld_job_postings,
    is_us_job,
    make_job_record,
    norm_employment_type,
    now_iso,
    parse_to_iso,
)
from .wave2_single_sources import _run_waves

if HAS_BS4:
    from bs4 import BeautifulSoup  # type: ignore[assignment]

MAX_DESC_CHARS = 25_000
_BOARD_BUDGET_S = 45.0
_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$", re.I)
_US_STATES = frozenset({
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN",
    "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH",
    "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT",
    "VT", "VA", "WA", "WV", "WI", "WY", "PR", "GU", "VI",
})


def _extract_host_label(slug_or_url: str, suffix: str) -> str:
    raw = (slug_or_url or "").strip()
    if "://" in raw:
        host = (urlparse(raw).hostname or "").lower().rstrip(".")
        if host.endswith(suffix):
            return host[:-len(suffix)]
        return ""
    low = raw.lower().rstrip(".")
    if low.endswith(suffix):
        low = low[:-len(suffix)]
    return low if _LABEL_RE.match(low) else ""


# ============================================================================
# 1. CareerPlug ({slug}.careerplug.com/jobs)
# ============================================================================
_CP_JOB_PATH_RE = re.compile(r"^/jobs/(\d+)$")
_CP_PLACE_RE = re.compile(r"^([A-Za-z]{2})-(.+?)(?:-(\d{5}(?:-\d{4})?|[A-Za-z]\d[A-Za-z] ?\d[A-Za-z]\d))?$")
_CP_DATE_RE = re.compile(r"^(\d{1,2})-(\d{1,2})-(\d{2})$")
_CP_PAGE_RE = re.compile(r"[?&]page=(\d+)")


def _cp_parse_place(raw: str) -> Tuple[str, str]:
    s = collapse(raw)
    m = _CP_PLACE_RE.match(s)
    if m:
        reg, city = m.group(1).upper(), m.group(2).replace("-", " ").strip()
        return f"{city}, {reg}", ("US" if reg in _US_STATES else "")
    return s, ""


def _cp_parse_short_date(raw: str) -> str:
    m = _CP_DATE_RE.match(collapse(raw))
    if not m:
        return parse_to_iso(raw)
    mm, dd, yy = int(m.group(1)), int(m.group(2)), 2000 + int(m.group(3))
    try:
        return datetime(yy, mm, dd, tzinfo=timezone.utc).isoformat()
    except ValueError:
        return ""


def _cp_parse_listing(page_html: str, slug: str, extracted_at: str) -> Tuple[List[Dict[str, Any]], int, bool, bool]:
    """Return (jobs, last_page, has_next, recognized)."""
    if not HAS_BS4:
        return [], 1, False, False
    soup = BeautifulSoup(page_html, "html.parser")
    table = soup.find(id="job_table")
    if table is None:
        return [], 1, False, (soup.find(id="job_filters") is not None)
    embedded: Dict[str, Dict[str, Any]] = {}
    for jp in extract_jsonld_job_postings(page_html):
        ident = jp.get("identifier")
        val = str(ident.get("value") if isinstance(ident, dict) else (ident or "")).strip()
        if not val and isinstance(jp.get("url"), str):
            mp = re.search(r"/jobs/(\d+)", jp["url"])
            val = mp.group(1) if mp else ""
        if val:
            embedded[val] = jp
    title_tag = soup.find("title")
    site_name = re.sub(r"\s+Careers$", "", collapse(title_tag.get_text() if title_tag else ""), flags=re.I) or slug.replace("-", " ").title()

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for a in table.find_all("a", href=True):
        href = str(a["href"]).split("?", 1)[0].rstrip("/")
        m = _CP_JOB_PATH_RE.match(href)
        if not m:
            continue
        jid = m.group(1)
        if jid in seen:
            continue
        name_el = a.find(class_="name")
        title = collapse(name_el.get_text() if name_el else a.get_text())
        if not title:
            continue
        seen.add(jid)
        row_el = a if a.find(class_="job-location") else (a.find_parent(class_="row") or a)
        loc_el = row_el.find(class_="job-location")
        loc_txt = collapse(loc_el.get_text() if loc_el else "")
        for lbl_el in (loc_el.find_all(class_="job-row-title") if loc_el else []):
            loc_txt = collapse(loc_txt.replace(collapse(lbl_el.get_text()), "", 1))
        loc, cc = _cp_parse_place(loc_txt)
        dt_el = row_el.find(class_="job-post-date")
        dt_txt = collapse(dt_el.get_text() if dt_el else "")
        for lbl_el in (dt_el.find_all(class_="job-row-title") if dt_el else []):
            dt_txt = collapse(dt_txt.replace(collapse(lbl_el.get_text()), "", 1))
        posted_iso = _cp_parse_short_date(dt_txt)
        url = f"https://{slug}.careerplug.com/jobs/{jid}"
        rec = make_job_record(
            job_id=f"careerplug_{slug}_{jid}",
            platform="careerplug",
            company_name=site_name,
            company_slug=slug,
            title=title,
            location=loc,
            country_code=cc,
            apply_url=url,
            posted_at=posted_iso,
            date_source="ats_api" if posted_iso else "",
            raw_timestamp=dt_txt,
            extracted_at=extracted_at,
        )
        jp = embedded.get(jid)
        if jp:
            if jp.get("description"):
                rec["content"] = clean_html(str(jp["description"]))[:MAX_DESC_CHARS]
            org = jp.get("hiringOrganization")
            if isinstance(org, dict) and collapse(org.get("name")):
                rec["company_name"] = collapse(org["name"])
            if jp.get("datePosted"):
                iso = parse_to_iso(jp["datePosted"])
                if iso:
                    rec["posted_at"] = iso
                    rec["date_source"] = "json_ld"
            if jp.get("employmentType"):
                rec["employment_type"] = norm_employment_type(jp["employmentType"])
        jobs.append(rec)

    last_page = 1
    has_next = False
    pager = soup.find(class_="pagination")
    if pager:
        for a in pager.find_all("a", href=True):
            mp = _CP_PAGE_RE.search(str(a["href"]))
            if mp:
                last_page = max(last_page, int(mp.group(1)))
            if "next_page" in (a.get("class") or []):
                has_next = True
    return jobs, last_page, has_next, True


async def extract_careerplug(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    slug = _extract_host_label(slug_or_url, ".careerplug.com")
    if not slug or slug in ("app", "www"):
        return 400, []
    deadline = time.monotonic() + _BOARD_BUDGET_S
    extracted_at = now_iso()
    base = f"https://{slug}.careerplug.com/jobs"
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}

    st, body, rh = await http.request_raw("GET", base, headers=hdrs, follow_redirects=False)
    if st in (301, 302, 303, 307, 308):
        loc = (rh or {}).get("location") or ""
        target = urljoin(base, loc)
        parsed = urlparse(target)
        m = _CP_JOB_PATH_RE.match(parsed.path.rstrip("/"))
        if (parsed.hostname or "").lower() == f"{slug}.careerplug.com" and m:
            jid = m.group(1)
            dst, dhtml = await http.get_text(target, headers=hdrs, max_retries=1)
            if dst != 200 or not dhtml:
                return dst, []
            rec = make_job_record(
                job_id=f"careerplug_{slug}_{jid}",
                platform="careerplug",
                company_name=slug.replace("-", " ").title(),
                company_slug=slug,
                title=f"Job {jid}",
                location="",
                apply_url=target,
                extracted_at=extracted_at,
            )
            postings = extract_jsonld_job_postings(dhtml)
            if postings:
                jp = postings[0]
                if collapse(jp.get("title")):
                    rec["title"] = collapse(jp["title"])
                org = jp.get("hiringOrganization")
                if isinstance(org, dict) and collapse(org.get("name")):
                    rec["company_name"] = collapse(org["name"])
                addr = ((jp.get("jobLocation") or {}).get("address") or {}) if isinstance(jp.get("jobLocation"), dict) else {}
                loc_str = ", ".join(p for p in (collapse(addr.get("addressLocality")), collapse(addr.get("addressRegion"))) if p)
                if loc_str:
                    rec["location"] = loc_str
                    rec["is_us"] = 1 if is_us_job(loc_str, country_code=collapse(addr.get("addressCountry"))) else 0
                apply_jsonld_to_record(rec, dhtml)
            return 200, [rec]
        return 404, []
    if st != 200 or not body:
        return st, []

    jobs, last_page, has_next, recognized = _cp_parse_listing(body, slug, extracted_at)
    if not recognized:
        return st, []
    seen = {j["job_id"] for j in jobs}
    page = 2
    while (page <= last_page or has_next) and page <= 25 and time.monotonic() < deadline - 15.0:
        pst, phtml = await http.get_text(f"{base}?page={page}", headers=hdrs, max_retries=1)
        if pst != 200 or not phtml:
            break
        pjobs, p_last, has_next, _ = _cp_parse_listing(phtml, slug, extracted_at)
        last_page = max(last_page, p_last)
        if not pjobs:
            break
        for j in pjobs:
            if j["job_id"] not in seen:
                seen.add(j["job_id"])
                jobs.append(j)
        page += 1

    if full_content and jobs and time.monotonic() < deadline - 2.0:
        missing = [j for j in jobs if not j.get("content")][:20]
        sem = asyncio.Semaphore(2)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, dhtml = await http.get_text(rec["apply_url"], headers=hdrs, max_retries=1)
            if dst == 200 and dhtml:
                apply_jsonld_to_record(rec, dhtml)

        await _run_waves(missing, hydrate, wave_size=4, deadline=deadline)

    return 200, jobs


# ============================================================================
# 2. HiringThing (custom partner domains supported)
# ============================================================================
_HT_JOB_PATH_RE = re.compile(r"^/jobs?/(\d+)(?:/|$)")


async def extract_hiringthing(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    raw = (slug_or_url or "").strip()
    if not raw:
        return 400, []
    if raw.startswith(("http://", "https://")):
        host = (urlparse(raw).hostname or "").lower()
    else:
        lbl = _extract_host_label(raw, ".hiringthing.com")
        if not lbl:
            return 400, []
        host = f"{lbl}.hiringthing.com"
    if not host or host.startswith("www."):
        return 400, []
    origin = f"https://{host}"
    deadline = time.monotonic() + _BOARD_BUDGET_S
    extracted_at = now_iso()
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}

    st, body, _ = await http.request_raw("GET", f"{origin}/", headers=hdrs, follow_redirects=False)
    if st in (301, 302, 303, 307, 308):
        return 404, []
    if st != 200 or not body or not HAS_BS4:
        return st, []

    soup = BeautifulSoup(body, "html.parser")
    filters_el = soup.find(attrs={"data-react-class": lambda v: v in ("JobBoardFilters", "HiringThing.Components.JobFiltersContainer")})
    if filters_el is None and not soup.find(class_="job-container"):
        return st, []
    remote_ids: set[str] = set()
    if filters_el is not None:
        try:
            props = json.loads(str(filters_el.get("data-react-props") or "{}"))
            remote_ids = {str(x) for x in (props.get("remotePositions") or [])}
        except ValueError:
            pass
    og = soup.find("meta", attrs={"property": "og:title"})
    company = collapse(og.get("content") if og else "") or re.sub(r"\s+[-|]\s+Jobs.*$", "", collapse(soup.title.get_text() if soup.title else ""), flags=re.I) or host

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for card in soup.find_all(class_="job-container"):
        jid = collapse(card.get("data-job-id"))
        if not jid or jid in seen:
            continue
        link = next((a for a in card.find_all("a", href=True) if _HT_JOB_PATH_RE.match(str(a["href"]).split("?", 1)[0])), None)
        h2 = card.find("h2")
        title = collapse(h2.get_text() if h2 else (link.get_text() if link else ""))
        if not link or not title:
            continue
        seen.add(jid)
        path = str(link["href"]).split("?", 1)[0]
        loc_el = card.find(class_="job-location")
        loc = collapse(loc_el.get_text() if loc_el else "")
        rec = make_job_record(
            job_id=f"hiringthing_{host}_{jid}",
            platform="hiringthing",
            company_name=company,
            company_slug=host,
            title=title,
            location=loc,
            apply_url=f"{origin}{path}",
            work_mode="Remote" if jid in remote_ids else "",
            extracted_at=extracted_at,
        )
        sal_el = card.find(attrs={"data-react-class": lambda v: v in ("JobSalary", "HiringThing.Components.JobSalary")})
        if sal_el is not None:
            try:
                sp = json.loads(str(sal_el.get("data-react-props") or "{}"))
                lo_raw = (sp.get("minSalary") or {}).get("amount") if isinstance(sp.get("minSalary"), dict) else None
                hi_raw = (sp.get("maxSalary") or {}).get("amount") if isinstance(sp.get("maxSalary"), dict) else None
                for fld, raw_v in (("salary_min", lo_raw), ("salary_max", hi_raw)):
                    try:
                        fv = float(raw_v) if raw_v not in (None, "") and not isinstance(raw_v, bool) else 0.0
                    except (TypeError, ValueError):
                        fv = 0.0
                    if fv > 0:
                        rec[fld] = fv
                cur = ((sp.get("minSalary") or {}).get("currency") or (sp.get("maxSalary") or {}).get("currency") or "")
                if cur and (rec.get("salary_min") or rec.get("salary_max")):
                    rec["salary_currency"] = str(cur).upper()
                per_raw = collapse(sp.get("payFrequency")).lower()
                per_map = {"hourly": "hour", "hour": "hour", "daily": "day", "day": "day", "weekly": "week", "week": "week", "monthly": "month", "month": "month", "yearly": "year", "annual": "year", "annually": "year", "year": "year"}
                if per_raw in per_map:
                    rec["salary_period"] = per_map[per_raw]
            except ValueError:
                pass
        jobs.append(rec)

    if full_content and jobs and time.monotonic() < deadline - 2.0:
        sem = asyncio.Semaphore(3)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, dhtml, _ = await http.request_raw("GET", rec["apply_url"], headers=hdrs, follow_redirects=False)
            if dst == 200 and dhtml:
                apply_jsonld_to_record(rec, dhtml)

        await _run_waves(jobs[:40], hydrate, wave_size=8, deadline=deadline)
    return 200, jobs


# ============================================================================
# 3. Frontline AppliTrack (Output.asp?all=1 inert JS markup; skips PDFs)
# ============================================================================
_AT_POSTING_RE = re.compile(r"""<ul class=\\?['"]postingsList\\?['"] id=\\?['"]p(?P<job>\d+)_(?P<district>[^\\'"\s>]*)""", re.I)
_AT_TITLE_RE = re.compile(r"""<td id=\\?['"]wrapword\\?['"][^>]*>(.*?)</td>""", re.I | re.S)
_AT_DOCWRITE_RE = re.compile(r"document\.write\('((?:[^'\\]|\\.)*)'\);", re.S)
_AT_DATE_RE = re.compile(r"Date Posted:\s*</span>\s*(?:<[^>]+>\s*)*(\d{1,2}/\d{1,2}/\d{4})", re.I)
_AT_LOC_RE = re.compile(r"Location:\s*</span>\s*(?:<[^>]+>\s*)*([^<\n]+)", re.I)
_AT_EMPTY_MARKERS = ("&nbsp;(no results)", "We currently do not have any vacant positions")


def _at_decode_js_str(raw: str) -> str:
    s = raw.replace("\\'", "'").replace('\\"', '"').replace("\\/", "/").replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t")
    s = re.sub(r"\\x([0-9a-fA-F]{2})", lambda m: chr(int(m.group(1), 16)), s)
    s = re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m.group(1), 16)), s)
    return s.replace("\\\\", "\\")


def _at_parse_tenant(slug_or_url: str) -> Tuple[str, str]:
    raw = (slug_or_url or "").strip()
    if "://" in raw:
        p = urlparse(raw)
        host = (p.hostname or "www.applitrack.com").lower()
        parts = [x for x in p.path.split("/") if x]
        tenant = parts[0] if parts else ""
        return host, tenant
    return "www.applitrack.com", raw.strip("/").lower()


async def extract_applitrack(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    host, tenant = _at_parse_tenant(slug_or_url)
    if not tenant or not _LABEL_RE.match(tenant):
        return 400, []
    base = f"https://{host}/{tenant}/onlineapp"
    listing_url = f"{base}/JobPostings/Output.asp?all=1"
    extracted_at = now_iso()
    st, payload = await http.get_text(listing_url, headers={"Accept": "text/javascript,text/html;q=0.9", "User-Agent": "Mozilla/5.0"})
    if st != 200 or not payload:
        return st, []
    if "AppliTrackOutput" not in payload:
        return st, []
    chunks = _AT_DOCWRITE_RE.findall(payload)
    markup = "".join(_at_decode_js_str(c) for c in chunks) if chunks else payload
    if any(mk in markup for mk in _AT_EMPTY_MARKERS) and not _AT_POSTING_RE.search(markup):
        return 200, []

    matches = list(_AT_POSTING_RE.finditer(markup))
    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for i, m in enumerate(matches):
        jid = m.group("job")
        district = m.group("district")
        key = f"{district or tenant}:{jid}"
        if key in seen:
            continue
        end = matches[i + 1].start() if i + 1 < len(matches) else len(markup)
        block = markup[m.start():end]
        tm = _AT_TITLE_RE.search(block)
        title = collapse(clean_html(tm.group(1))) if tm else ""
        if not title:
            continue
        seen.add(key)
        lm = _AT_LOC_RE.search(block)
        loc = collapse(html_lib.unescape(lm.group(1))) if lm else ""
        dm = _AT_DATE_RE.search(block)
        raw_dt = dm.group(1) if dm else ""
        posted_iso = parse_to_iso(raw_dt)
        suffix = f"_{district}" if district else ""
        url = f"{base}/JobPostings/view.asp?AppliTrackJobId={jid}{suffix}&AppliTrackLayoutMode=detail&AppliTrackViewPosting=1"
        desc = clean_html(block)[:MAX_DESC_CHARS] if full_content else ""
        jobs.append(
            make_job_record(
                job_id=f"applitrack_{key}",
                platform="applitrack",
                company_name=tenant.replace("-", " ").title(),
                company_slug=base,
                title=title,
                location=loc or "United States",
                country_code="US",
                apply_url=url,
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=raw_dt,
                content=desc,
                extracted_at=extracted_at,
            )
        )
    return 200, jobs


# ============================================================================
# 4. CATSOne (React Router turbo-stream JSON decoder)
# ============================================================================
_CATS_ENQUEUE = "streamController.enqueue("
_CATS_PORTAL_RE = re.compile(r"^/careers/(\d{1,12})(?:[-/]|$)")


def _cats_decode_turbo(flat: Any) -> Any:
    if not isinstance(flat, list) or not flat:
        raise ValueError("not a turbo-stream list")
    shells: Dict[int, Any] = {}
    for idx, val in enumerate(flat):
        if isinstance(val, dict):
            shells[idx] = {}
        elif isinstance(val, list) and not (val and isinstance(val[0], str)):
            shells[idx] = []

    def at(index: Any) -> Any:
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError("invalid turbo index")
        if index < 0:
            return None
        if index >= len(flat):
            raise ValueError("turbo index out of bounds")
        if index in shells:
            return shells[index]
        val = flat[index]
        if isinstance(val, list) and len(val) == 2 and val[0] == "D" and isinstance(val[1], (int, float)):
            try:
                return datetime.fromtimestamp(val[1] / 1000.0, tz=timezone.utc).isoformat()
            except (ValueError, OSError, OverflowError):
                return None
        return None if isinstance(val, list) else val

    for idx, shell in shells.items():
        val = flat[idx]
        if isinstance(shell, dict):
            for k, target in val.items():
                name = at(int(k[1:])) if re.fullmatch(r"_\d+", k) else None
                if not isinstance(name, str):
                    raise ValueError("invalid turbo key")
                shell[name] = at(target)
        else:
            shell.extend(at(item) for item in val)
    return at(0)


def _cats_loader_data(page_html: str) -> Dict[str, Any]:
    dec = json.JSONDecoder()
    chunks: List[str] = []
    start = page_html.find(_CATS_ENQUEUE)
    while start != -1:
        try:
            chunk, _ = dec.raw_decode(page_html, start + len(_CATS_ENQUEUE))
        except ValueError:
            chunk = None
        if isinstance(chunk, str):
            chunks.append(chunk)
        start = page_html.find(_CATS_ENQUEUE, start + len(_CATS_ENQUEUE))
    if not chunks:
        raise ValueError("missing streamController.enqueue")
    first_line = "".join(chunks).split("\n", 1)[0]
    root = _cats_decode_turbo(json.loads(first_line))
    data = root.get("loaderData") if isinstance(root, dict) else None
    if not isinstance(data, dict):
        raise ValueError("missing loaderData")
    return data


def _cats_parse_slug(slug_or_url: str) -> Tuple[str, str]:
    raw = (slug_or_url or "").strip()
    if "://" in raw:
        p = urlparse(raw)
        host = (p.hostname or "").lower()
        if not host.endswith(".catsone.com"):
            return "", ""
        tenant = host[:-len(".catsone.com")]
        m = _CATS_PORTAL_RE.match(p.path)
        return tenant, (m.group(1) if m else "")
    tenant, _, portal = raw.lower().partition("/")
    return (tenant if _LABEL_RE.match(tenant) else ""), (portal if portal.isdigit() else "")


async def extract_catsone(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    tenant, portal_arg = _cats_parse_slug(slug_or_url)
    if not tenant:
        return 400, []
    base = f"https://{tenant}.catsone.com"
    path = f"/careers/{portal_arg}" if portal_arg else "/careers/"
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}
    deadline = time.monotonic() + _BOARD_BUDGET_S
    extracted_at = now_iso()

    st, body = await http.get_text(f"{base}{path}", headers=hdrs)
    if st != 200 or not body:
        return st, []
    try:
        data = _cats_loader_data(body)
        portal = ((data.get("portals/cats-careers/portal") or {}).get("portal")) or {}
        rows = ((data.get("portals/cats-careers/jobs") or {}).get("jobs")) or []
    except ValueError:
        return st, []
    if portal.get("active") is False:
        return 404, []
    portal_id = collapse(portal.get("portalId")) or portal_arg
    company = collapse(portal.get("name")) or tenant.replace("-", " ").title()

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        jid = collapse(row.get("jobId"))
        title = collapse(row.get("positionTitle"))
        if not jid or not jid.isdigit() or not title or jid in seen:
            continue
        seen.add(jid)
        fields = row.get("fields") if isinstance(row.get("fields"), dict) else {}
        loc = ", ".join(p for p in (collapse(row.get("city")), collapse(row.get("state")), collapse(fields.get("country"))) if p) or collapse(fields.get("location"))
        raw_dt = str(row.get("datePosted") or "")
        posted_iso = parse_to_iso(raw_dt)
        remote_raw = collapse(fields.get("remoteType")).lower()
        work_mode = "Remote" if remote_raw == "fully remote" else ("Hybrid" if "hybrid" in remote_raw else "")
        jobs.append(
            make_job_record(
                job_id=f"catsone_{tenant}_{jid}",
                platform="catsone",
                company_name=company,
                company_slug=tenant,
                title=title,
                location=loc,
                apply_url=f"{base}/careers/{portal_id}/jobs/{jid}",
                department=collapse(fields.get("department")),
                employment_type=norm_employment_type(fields.get("jobType") or ""),
                work_mode=work_mode,
                posted_at=posted_iso,
                date_source="ats_api" if posted_iso else "",
                raw_timestamp=raw_dt,
                salary=collapse(fields.get("salary")),
                extracted_at=extracted_at,
            )
        )

    if full_content and jobs and time.monotonic() < deadline - 2.0:
        sem = asyncio.Semaphore(3)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, dhtml = await http.get_text(rec["apply_url"], headers=hdrs, max_retries=1)
            if dst != 200 or not dhtml:
                return
            try:
                detail = ((_cats_loader_data(dhtml).get("portals/cats-careers/job") or {}).get("job")) or {}
            except ValueError:
                return
            if not isinstance(detail, dict):
                return
            expected = rec["job_id"].rsplit("_", 1)[-1]
            if collapse(detail.get("jobId")) != expected:
                return
            if detail.get("descriptionHtml"):
                rec["content"] = clean_html(str(detail["descriptionHtml"]))[:MAX_DESC_CHARS]
            cc = collapse(detail.get("countryCode")).upper()
            if len(cc) == 2:
                rec["is_us"] = 1 if is_us_job(rec.get("location", ""), extra_text=rec.get("title", ""), country_code=cc) else 0
            if not rec.get("posted_at") and detail.get("datePosted"):
                iso = parse_to_iso(detail["datePosted"])
                if iso:
                    rec["posted_at"] = iso
                    rec["date_source"] = "ats_api"

        await _run_waves(jobs[:40], hydrate, wave_size=8, deadline=deadline)
    return 200, jobs


# ============================================================================
# 5. PeopleAdmin (US colleges & universities)
# ============================================================================
_PA_LINK_RE = re.compile(r"^/(postings|pools)/(\d+)$")


async def extract_peopleadmin(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    tenant = _extract_host_label(slug_or_url, ".peopleadmin.com")
    if not tenant:
        return 400, []
    base = f"https://{tenant}.peopleadmin.com"
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}
    deadline = time.monotonic() + _BOARD_BUDGET_S
    extracted_at = now_iso()

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    first_status = 0
    for page in range(1, 16):
        if page > 1 and time.monotonic() >= deadline - 15.0:
            break
        st, body = await http.get_text(f"{base}/postings/search?page={page}", headers=hdrs, max_retries=1)
        if page == 1:
            first_status = st
        if st != 200 or not body or not HAS_BS4:
            break
        soup = BeautifulSoup(body, "html.parser")
        if soup.find(id="search_results") is None:
            break
        company = re.sub(r"\s*[-|]\s*(?:Search|Jobs|Careers).*$", "", collapse(soup.title.get_text() if soup.title else ""), flags=re.I) or tenant.replace("-", " ").title()
        new_count = 0
        for item in soup.find_all("div", class_="job-item"):
            h3 = item.find("h3")
            a = h3.find("a", href=True) if h3 else None
            if not a:
                continue
            m = _PA_LINK_RE.match(str(a["href"]).split("?", 1)[0])
            if not m:
                continue
            kind, num = m.group(1), m.group(2)
            key = num if kind == "postings" else f"pool-{num}"
            if key in seen:
                continue
            seen.add(key)
            new_count += 1
            title = collapse(h3.get_text())
            desc_el = item.find(class_="job-description")
            summary = collapse(desc_el.get_text() if desc_el else "")
            jobs.append(
                make_job_record(
                    job_id=f"peopleadmin_{tenant}_{key}",
                    platform="peopleadmin",
                    company_name=company,
                    company_slug=tenant,
                    title=title,
                    location="United States",
                    country_code="US",
                    apply_url=f"{base}/{kind}/{num}",
                    content=summary if not full_content else "",
                    extracted_at=extracted_at,
                )
            )
        has_next = soup.find("a", class_="next_page", href=True) is not None
        if not new_count or not has_next:
            break

    if full_content and jobs and time.monotonic() < deadline - 2.0:
        sem = asyncio.Semaphore(3)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, dhtml = await http.get_text(rec["apply_url"], headers=hdrs, max_retries=1)
            if dst != 200 or not dhtml or not HAS_BS4:
                return
            dsoup = BeautifulSoup(dhtml, "html.parser")
            parts: List[str] = []
            for tr in dsoup.find_all("tr"):
                th, td = tr.find("th"), tr.find("td")
                if not th or not td:
                    continue
                k = collapse(th.get_text()).rstrip(":").lower()
                v = collapse(td.get_text(" ", strip=True))
                if not v:
                    continue
                if k in ("department", "department name") and not rec.get("department"):
                    rec["department"] = v
                elif k in ("open date", "posting date", "date posted", "job open date") and not rec.get("posted_at"):
                    iso = parse_to_iso(v)
                    if iso:
                        rec["posted_at"] = iso
                        rec["raw_timestamp"] = v
                        rec["date_source"] = "ats_api"
                elif k in ("city", "location", "campus", "work location") and rec.get("location") == "United States":
                    rec["location"] = v
                elif k in ("salary", "salary range", "pay rate", "pay range", "compensation") and not rec.get("salary"):
                    rec["salary"] = v
                elif len(v) >= 40:
                    parts.append(f"{collapse(th.get_text())}\n{v}")
            if parts:
                rec["content"] = "\n\n".join(parts)[:MAX_DESC_CHARS]

        await _run_waves(jobs[:30], hydrate, wave_size=6, deadline=deadline)

    return (200 if jobs or first_status == 200 else first_status), jobs


# ============================================================================
# 6. ApplicantStack ({slug}.applicantstack.com/x/openings)
# ============================================================================
_AS_JOB_PATH_RE = re.compile(r"/x/detail/([a-z0-9]+)", re.I)
_AS_TOTAL_RE = re.compile(r"Showing\s+[\d,]+\s*-\s*[\d,]+\s+of\s+([\d,]+)", re.I)


def _as_robots_allows_openings(robots_txt: str) -> bool:
    applies = False
    for raw_line in (robots_txt or "").splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or ":" not in line:
            continue
        k, v = [p.strip() for p in line.split(":", 1)]
        kl = k.lower()
        if kl == "user-agent":
            applies = v == "*"
        elif applies and kl == "disallow" and v in ("/", "/x", "/x/", "/x/openings"):
            return False
    return True


async def extract_applicantstack(http: Any, slug_or_url: str, full_content: bool) -> Tuple[int, List[Dict[str, Any]]]:
    slug = _extract_host_label(slug_or_url, ".applicantstack.com")
    if not slug or slug in ("www", "www2", "public"):
        return 400, []
    origin = f"https://{slug}.applicantstack.com"
    hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}
    deadline = time.monotonic() + _BOARD_BUDGET_S
    extracted_at = now_iso()

    r_st, r_txt = await http.get_text(f"{origin}/robots.txt", headers=hdrs, max_retries=1)
    if r_st == 200 and r_txt and not _as_robots_allows_openings(r_txt):
        return 403, []

    list_url = f"{origin}/x/openings"
    st, body, _ = await http.request_raw("GET", list_url, headers=hdrs, follow_redirects=False)
    if st in (301, 302, 303, 307, 308):
        return 404, []
    if st != 200 or not body or not HAS_BS4:
        return st, []

    jobs: List[Dict[str, Any]] = []
    seen: set[str] = set()
    page = 1
    total: Optional[int] = None
    company = slug.replace("-", " ").title()
    while page <= 10:
        if page > 1:
            if time.monotonic() >= deadline - 15.0:
                break
            st, body, _ = await http.request_raw("GET", f"{list_url}?pge={page}", headers=hdrs, follow_redirects=False)
            if st != 200 or not body:
                break
        soup = BeautifulSoup(body, "html.parser")
        table = soup.find("table", id="data-table")
        if table is None:
            break
        if page == 1:
            og = soup.find("meta", attrs={"property": "og:title"})
            title_txt = collapse(og.get("content") if og else "") or collapse(soup.title.get_text() if soup.title else "")
            if title_txt:
                company = re.sub(r"\s*[-|]\s*(?:Openings|Jobs|Careers).*$", "", title_txt, flags=re.I) or company
            mt = _AS_TOTAL_RE.search(soup.get_text(" ", strip=True))
            if mt:
                total = int(mt.group(1).replace(",", ""))
        headers = [collapse(th.get_text()).strip(" ▴▾").lower() for th in table.find_all("th")]
        before = len(jobs)
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if not tds:
                continue
            a = tds[0].find("a", href=True)
            if not a:
                continue
            href = urlparse(str(a["href"]))
            m = _AS_JOB_PATH_RE.fullmatch(href.path)
            if not m:
                continue
            jid = m.group(1)
            if jid in seen:
                continue
            title = collapse(a.get_text())
            if not title:
                continue
            seen.add(jid)
            fields = {h: collapse(td.get_text()) for h, td in zip(headers[1:], tds[1:]) if collapse(td.get_text())}
            loc = fields.get("location") or fields.get("locations") or fields.get("job location") or ", ".join(fields[k] for k in ("city", "state", "country") if k in fields)
            raw_dt = fields.get("posting") or fields.get("date posted") or fields.get("job posting start date") or ""
            posted_iso = parse_to_iso(raw_dt)
            jobs.append(
                make_job_record(
                    job_id=f"applicantstack_{slug}_{jid}",
                    platform="applicantstack",
                    company_name=company,
                    company_slug=slug,
                    title=title,
                    location=loc,
                    apply_url=f"{origin}{href.path}",
                    department=fields.get("department") or fields.get("division") or "",
                    employment_type=norm_employment_type(fields.get("type") or fields.get("job type") or ""),
                    posted_at=posted_iso,
                    date_source="ats_api" if posted_iso else "",
                    raw_timestamp=raw_dt,
                    salary=next((v for k, v in fields.items() if "salary" in k or "pay" in k), ""),
                    extracted_at=extracted_at,
                )
            )
        if total is None or len(jobs) >= total or len(jobs) == before:
            break
        page += 1

    if full_content and jobs and time.monotonic() < deadline - 2.0:
        sem = asyncio.Semaphore(2)

        async def hydrate(rec: Dict[str, Any]) -> None:
            async with sem:
                if time.monotonic() >= deadline - 1.0:
                    return
                dst, dhtml, _ = await http.request_raw("GET", rec["apply_url"], headers=hdrs, follow_redirects=False)
            if dst == 200 and dhtml:
                apply_jsonld_to_record(rec, dhtml)

        await _run_waves(jobs[:20], hydrate, wave_size=4, deadline=deadline)
    return 200, jobs
