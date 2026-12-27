"""Offline unit tests for Wave 2B single-source feeds and Wave 3 US ATS boards."""
from __future__ import annotations

import json
import os
import unittest
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest import mock

import extract_live_jobs as elj
from scrapers.ats_adapters import ADAPTER_HANDLERS, SINGLE_SOURCE_PLATFORMS, URL_ROUTED_PLATFORMS
from scrapers.ats_adapters import wave2b_single_sources as w2b
from scrapers.ats_adapters import wave3_us_boards as w3


class FakeHTTP:
    def __init__(self, handler: Callable[..., Any]) -> None:
        self.handler = handler
        self.calls: List[Tuple[str, str]] = []

    async def get_json(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("GET_JSON", url))
        return self.handler("GET_JSON", url, None, headers)

    async def post_json(self, url: str, json_data: Any, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("POST_JSON", url))
        return self.handler("POST_JSON", url, json_data, headers)

    async def get_text(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("GET_TEXT", url))
        return self.handler("GET_TEXT", url, None, headers)

    async def request_raw(self, method: str, url: str, *, headers: Optional[Dict[str, str]] = None, json_data: Any = None, **kwargs: Any):
        self.calls.append((method.upper(), url))
        return self.handler(method.upper(), url, json_data, headers)


class TestWave2BAndWave3(unittest.IsolatedAsyncioTestCase):
    def test_registry_exports_all_twelve_new_platforms(self):
        w2b_names = {"mercor", "higherme", "harri", "edjoin", "apploi", "usajobs"}
        w3_names = {"careerplug", "hiringthing", "applitrack", "catsone", "peopleadmin", "applicantstack"}
        self.assertTrue(w2b_names.issubset(SINGLE_SOURCE_PLATFORMS))
        self.assertTrue(w3_names.issubset(URL_ROUTED_PLATFORMS))
        self.assertTrue((w2b_names | w3_names).issubset(ADAPTER_HANDLERS.keys()))
        self.assertTrue((w2b_names | w3_names).issubset(elj.PLATFORM_HANDLERS.keys()))
        for name in w2b_names:
            self.assertIn(name, elj._SINGLE_SOURCE_TIMEOUTS)
        for name in w3_names:
            self.assertIn(name, elj._PAGED_BOARD_PLATFORMS)

    async def test_mercor_bearer_header_and_rate_parsing(self):
        def route(method, url, data, headers):
            assert headers.get("Authorization") == "Bearer"
            return 200, {"listings": [{
                "listingId": "list_1", "title": "AI Domain Expert", "companyName": "Acme AI",
                "location": "Remote", "workArrangement": "remote",
                "rateMin": 80, "rateMax": 120, "payRateFrequency": "hourly",
                "postedAt": "2026-12-25T10:00:00Z", "description": "<p>Evaluate models.</p>",
            }]}

        st, jobs = await w2b.extract_mercor(FakeHTTP(route), "mercor", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["employment_type"], "CONTRACT")
        self.assertEqual((jobs[0]["salary_min"], jobs[0]["salary_max"], jobs[0]["salary_period"]), (80.0, 120.0, "hour"))

    async def test_higherme_xml_parses_and_blocks_dtd(self):
        good_xml = (
            '<?xml version="1.0"?><source><job>'
            '<title>Store Crew</title><company>Taco Co</company>'
            '<referencenumber>99</referencenumber>'
            '<url>https://app.higherme.com/jobs/hm99</url>'
            '<city>Austin</city><state>TX</state><country>US</country>'
            '<jobtype>Full-time</jobtype><salary>$18/hr</salary>'
            '<date>Sun, 20 Dec 2026 12:00:00 +0000</date>'
            '<description>&lt;p&gt;Serve guests.&lt;/p&gt;</description>'
            '</job></source>'
        )
        st, jobs = await w2b.extract_higherme(FakeHTTP(lambda m, u, d, h: (200, good_xml, {})), "higherme", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "higherme_hm99")
        self.assertEqual(jobs[0]["is_us"], 1)

        bad_xml = '<!DOCTYPE foo [<!ENTITY xxe "bad">]><source></source>'
        st_bad, jobs_bad = await w2b.extract_higherme(FakeHTTP(lambda m, u, d, h: (200, bad_xml, {})), "higherme", True)
        self.assertEqual((st_bad, jobs_bad), (422, []))

    async def test_harri_drops_410_closed_and_reads_jsonld(self):
        def route(method, url, data, headers):
            if "search_jobs" in url:
                return 200, {"data": {"hits": 2, "results": [
                    {"id": 1, "brand": {"name": "Hotel A", "slug": "hotel-a"}, "position": {"name": "Server"},
                     "locations": [{"city": "NYC", "state": "NY", "country_code": "US"}],
                     "compensation_from": 20, "compensation_to": 25, "rate": {"code": "PER_HOUR"}},
                    {"id": 2, "brand": {"name": "Hotel B", "slug": "hotel-b"}, "position": {"name": "Host"},
                     "locations": [{"city": "LA", "state": "CA", "country_code": "US"}]},
                ]}}
            if url.endswith("/job/1"):
                return 200, '<script type="application/ld+json">{"@type":"JobPosting","description":"<p>Wait tables.</p>","datePosted":"2026-12-26"}</script>'
            if url.endswith("/job/2"):
                return 410, ""
            return 404, ""

        st, jobs = await w2b.extract_harri(FakeHTTP(route), "harri", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "harri_1")
        self.assertEqual(jobs[0]["salary_period"], "hour")
        self.assertIn("Wait tables.", jobs[0]["content"])

    async def test_edjoin_filters_expired_and_reads_jsonld(self):
        def route(method, url, data, headers):
            if "LoadJobs" in url:
                return 200, {"totalRecords": 2, "data": [
                    {"postingID": 10, "positionTitle": "Math Teacher", "districtName": "USD 1", "city": "Sacramento",
                     "CreationDate": "/Date(1798156800000)/", "displayUntil": "/Date(1893456000000)/"},
                    {"postingID": 11, "positionTitle": "Closed Role", "districtName": "USD 1",
                     "displayUntil": "/Date(1600000000000)/"},
                ]}
            if "/JobPosting/10" in url:
                return 200, '<script type="application/ld+json">{"@type":"JobPosting","description":"<p>Teach math.</p>","datePosted":"2026-12-25","validThrough":"2027-06-01"}</script>'
            return 404, ""

        st, jobs = await w2b.extract_edjoin(FakeHTTP(route), "edjoin", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "edjoin_10")
        self.assertIn("Teach math.", jobs[0]["content"])

    async def test_apploi_sitemap_and_search_api(self):
        def route(method, url, data, headers):
            if url.endswith("/sitemap.xml"):
                return 200, '<sitemapindex><sitemap><loc>https://apply-jobs.apploi.com/sitemap/1.xml</loc></sitemap></sitemapindex>'
            if url.endswith("/sitemap/1.xml"):
                return 200, '<urlset><url><loc>https://apply-jobs.apploi.com/job/501/</loc></url></urlset>'
            if "search/jobs/" in url and ("teams=1%2C" in url or "teams=1," in url):
                return 200, {"data": [
                    {"id": 501, "team_id": 2, "published": True, "hidden": False, "name": "RN Nurse",
                     "brand_name": "CareHome", "city": "Tampa", "state": "Florida", "job_type": "Full Time",
                     "description": "<p>Patient care.</p>", "published_date": "2026-12-24"},
                    {"id": 999, "team_id": 2, "published": True, "hidden": False, "name": "Not In Sitemap"},
                ]}
            return 200, {"data": []}

        st, jobs = await w2b.extract_apploi(FakeHTTP(route), "apploi", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "apploi_501")
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_usajobs_missing_key_skips_cleanly_and_parses_when_set(self):
        with mock.patch.dict(os.environ, {"USAJOBS_API_KEY": ""}, clear=False):
            st, jobs = await w2b.extract_usajobs(FakeHTTP(lambda *a: (500, None)), "usajobs", True)
        self.assertEqual((st, jobs), (401, []))

        def route(method, url, data, headers):
            assert headers["Authorization-Key"] == "test-key"
            return 200, {"SearchResult": {"UserArea": {"NumberOfPages": 1}, "SearchResultItems": [{
                "MatchedObjectDescriptor": {
                    "PositionID": "FED-1", "PositionTitle": "Data Analyst", "OrganizationName": "NASA",
                    "DepartmentName": "Space", "PositionURI": "https://www.usajobs.gov/job/1",
                    "PositionLocation": [{"LocationName": "Washington, DC"}],
                    "PositionSchedule": [{"Name": "Full-time"}],
                    "PositionRemuneration": [{"MinimumRange": "95000", "MaximumRange": "130000", "RateIntervalCode": "Per Year"}],
                    "PublicationStartDate": "2026-12-22",
                    "UserArea": {"Details": {"JobSummary": "<p>Analyze telemetry.</p>"}},
                }
            }]}}

        with mock.patch.dict(os.environ, {"USAJOBS_API_KEY": "test-key"}, clear=False):
            st, jobs = await w2b.extract_usajobs(FakeHTTP(route), "usajobs", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["company_name"], "NASA")
        self.assertEqual(jobs[0]["salary_period"], "year")

    async def test_careerplug_table_and_embedded_jsonld(self):
        page = (
            '<title>Acme Careers</title>'
            '<script type="application/ld+json">{"@type":"JobPosting","identifier":{"value":"42"},"hiringOrganization":{"name":"Acme Motors"},"description":"<p>Fix engines.</p>","datePosted":"2026-12-21","employmentType":"FULL_TIME"}</script>'
            '<div id="job_table"><div class="row"><a href="/jobs/42"><span class="name">Mechanic</span>'
            '<span class="job-location"><span class="job-row-title">Location:</span>TX-Houston-77070</span>'
            '<span class="job-post-date"><span class="job-row-title">Posted:</span>12-21-26</span></a></div></div>'
        )
        st, jobs = await w3.extract_careerplug(FakeHTTP(lambda m, u, d, h: (200, page, {})), "https://acme.careerplug.com/jobs", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual((jobs[0]["company_name"], jobs[0]["location"], jobs[0]["is_us"]), ("Acme Motors", "Houston, TX", 1))
        self.assertIn("Fix engines.", jobs[0]["content"])

    async def test_hiringthing_custom_domain_and_salary(self):
        board = (
            '<meta property="og:title" content="Johnny Markets">'
            '<div data-react-class="HiringThing.Components.JobFiltersContainer" data-react-props=\'{"remotePositions":["7"]}\'></div>'
            '<div class="job-container" data-job-id="7"><h2>Store Lead</h2>'
            '<div class="job-location">Grand Rapids, MI</div>'
            '<a href="/job/7/store-lead">Apply</a>'
            '<div data-react-class="HiringThing.Components.JobSalary" data-react-props=\'{"minSalary":{"amount":"22","currency":"USD"},"maxSalary":{"amount":"26","currency":"USD"},"payFrequency":"hourly"}\'></div></div>'
        )
        detail = '<script type="application/ld+json">{"@type":"JobPosting","description":"<p>Run store.</p>","datePosted":"2026-12-23"}</script>'

        def route(method, url, data, headers):
            if "/job/7/" in url:
                return 200, detail, {}
            return 200, board, {}

        st, jobs = await w3.extract_hiringthing(FakeHTTP(route), "https://johnnys.prismhr-hire.com", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertEqual((jobs[0]["salary_min"], jobs[0]["salary_max"], jobs[0]["salary_period"]), (22.0, 26.0, "hour"))
        self.assertIn("Run store.", jobs[0]["content"])

    async def test_applitrack_decodes_inert_document_write(self):
        js = (
            "var AppliTrackOutput = 1; "
            "document.write('<ul class=\"postingsList\" id=\"p123_dist1\">"
            "<td id=\"wrapword\">3rd Grade Teacher</td>"
            "<span>Location:</span><span>Albany, NY</span>"
            "<span>Date Posted:</span><span>12/20/2026</span>"
            "<div>Full teaching duties description here.</div></ul>');"
        )
        st, jobs = await w3.extract_applitrack(FakeHTTP(lambda m, u, d, h: (200, js)), "https://www.applitrack.com/albany/onlineapp", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "applitrack_dist1:123")
        self.assertEqual(jobs[0]["title"], "3rd Grade Teacher")
        self.assertEqual(jobs[0]["location"], "Albany, NY")

    async def test_catsone_turbo_stream_decoder(self):
        # Compact valid turbo-stream encoding of loaderData -> portal + jobs
        flat = [
            {"_1": 2}, "loaderData", {"_3": 4, "_5": 6},
            "portals/cats-careers/portal", {"_7": 8},
            "portals/cats-careers/jobs", {"_9": 10},
            "portal", {"_11": 12, "_13": 14, "_15": 16},
            "jobs", [17],
            "portalId", "7701", "name", "Staffing Co", "active", True,
            {"_18": 19, "_20": 21, "_22": 23, "_24": 25},
            "jobId", "9001", "positionTitle", "DevOps Engineer", "city", "Denver", "state", "CO",
        ]
        page = f'<script>window.__reactRouterContext.streamController.enqueue({json.dumps(json.dumps(flat))});</script>'
        st, jobs = await w3.extract_catsone(FakeHTTP(lambda m, u, d, h: (200, page)), "https://staffco.catsone.com/careers/", False)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual((jobs[0]["company_name"], jobs[0]["location"], jobs[0]["is_us"]), ("Staffing Co", "Denver, CO", 1))

    async def test_peopleadmin_and_applicantstack(self):
        pa_html = (
            '<title>App State - Jobs</title><div id="search_results">'
            '<div class="job-item"><h3><a href="/postings/55">Librarian</a></h3>'
            '<span class="job-description">Catalog books</span></div></div>'
        )
        pa_det = '<table><tr><th>Department</th><td>Library</td></tr><tr><th>Open Date</th><td>12/20/2026</td></tr><tr><th>Description</th><td>Manage university library collections and assist students.</td></tr></table>'
        st_pa, pa_jobs = await w3.extract_peopleadmin(
            FakeHTTP(lambda m, u, d, h: (200, pa_det if "/postings/55" in u else pa_html)),
            "https://appstate.peopleadmin.com", True,
        )
        self.assertEqual((st_pa, len(pa_jobs)), (200, 1))
        self.assertEqual(pa_jobs[0]["department"], "Library")
        self.assertIn("university library", pa_jobs[0]["content"])

        as_html = (
            '<meta property="og:title" content="City Corp - Openings">'
            '<table id="data-table"><tr><th>Title</th><th>Location</th><th>Posting</th></tr>'
            '<tr><td><a href="https://city.applicantstack.com/x/detail/abc123">Clerk</a></td>'
            '<td>Boston, MA</td><td>12/22/2026</td></tr></table>'
        )
        st_as, as_jobs = await w3.extract_applicantstack(
            FakeHTTP(lambda m, u, d, h: (200, "User-agent: *\nAllow: /") if "robots.txt" in u else (200, as_html, {})),
            "https://city.applicantstack.com/x/openings", False,
        )
        self.assertEqual((st_as, len(as_jobs)), (200, 1))
        self.assertEqual((as_jobs[0]["location"], as_jobs[0]["is_us"]), ("Boston, MA", 1))


if __name__ == "__main__":
    unittest.main()
