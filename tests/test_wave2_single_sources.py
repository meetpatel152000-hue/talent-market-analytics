"""Offline unit tests for Wave 2A single-company and single-source adapters."""
from __future__ import annotations

import html
import json
import unittest
from typing import Any, Callable, Dict, List, Optional, Tuple

import extract_live_jobs as elj
from scrapers.ats_adapters import ADAPTER_HANDLERS, SINGLE_SOURCE_PLATFORMS
from scrapers.ats_adapters import wave2_single_sources as w2


class FakeHTTP:
    def __init__(self, handler: Callable[..., Any]) -> None:
        self.handler = handler
        self.calls: List[Tuple[str, str, Any]] = []

    async def get_json(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("GET_JSON", url, headers))
        return self.handler("GET_JSON", url, None, headers)

    async def post_json(self, url: str, json_data: Any, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("POST_JSON", url, headers))
        return self.handler("POST_JSON", url, json_data, headers)

    async def get_text(self, url: str, headers: Optional[Dict[str, str]] = None, max_retries: int = 2):
        self.calls.append(("GET_TEXT", url, headers))
        return self.handler("GET_TEXT", url, None, headers)

    async def request_raw(self, method: str, url: str, *, headers: Optional[Dict[str, str]] = None, json_data: Any = None, **kwargs: Any):
        self.calls.append((method.upper(), url, headers))
        return self.handler(method.upper(), url, json_data, headers)


class TestWave2SingleSources(unittest.IsolatedAsyncioTestCase):
    def test_registry_exports_all_ten_single_sources(self):
        expected = {
            "amazon", "apple", "google", "shopify", "tiktok",
            "bytedance", "bending_spoons", "remoteok",
            "weworkremotely", "ycombinator",
        }
        self.assertTrue(expected.issubset(SINGLE_SOURCE_PLATFORMS))
        self.assertTrue(expected.issubset(ADAPTER_HANDLERS.keys()))
        self.assertTrue(expected.issubset(elj.PLATFORM_HANDLERS.keys()))
        for name in expected:
            self.assertIn(name, elj._SINGLE_SOURCE_TIMEOUTS)

    async def test_amazon_facet_bucketed_and_multi_location(self):
        def route(method, url, data, headers):
            if "api/jobs/search" in url:
                return 200, {"found": 10000, "facets": [{"name": "businessCategory", "values": [{"name": "aws", "count": 2}]}]}
            if "business_category%5B%5D=aws" in url:
                return 200, {"hits": 1, "jobs": [{
                    "id_icims": "999",
                    "title": "Cloud Engineer",
                    "job_path": "/en/jobs/999/cloud-engineer",
                    "normalized_location": "Seattle, WA, USA",
                    "country_code": "USA",
                    "locations": [json.dumps({"normalizedLocation": "Seattle, WA, USA", "countryCode": "USA"}),
                                  json.dumps({"normalizedLocation": "London, UK", "countryCode": "GBR"})],
                    "posted_date": "December  20, 2026",
                    "job_schedule_type": "Full-time",
                    "description": "<p>Build distributed systems.</p>",
                    "basic_qualifications": "<ul><li>Python</li></ul>",
                }]}
            return 404, None

        st, jobs = await w2.extract_amazon(FakeHTTP(route), "amazon", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        self.assertEqual(jobs[0]["job_id"], "amazon_999")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertEqual(jobs[1]["job_id"], "amazon_999_loc1")
        self.assertEqual(jobs[1]["is_us"], 0)
        self.assertIn("Build distributed systems.", jobs[0]["content"])
        self.assertIn("Basic qualifications", jobs[0]["content"])

    async def test_apple_csrf_and_loader_detail_broadcast(self):
        loader_json = json.dumps({
            "loaderData": {"jobDetails": {"jobsData": {"localizations": {"en_US": {"posting": {
                "jobSummary": "Short summary",
                "description": "Full Apple body",
                "minimumQualifications": "5 years",
                "preferredQualifications": "Rust",
            }}}}}}
        })
        detail_html = f'<script>window.__loaderData__ = JSON.parse({json.dumps(loader_json)});</script>'

        def route(method, url, data, headers):
            if "CSRFToken" in url:
                return 200, "", {"x-apple-csrf-token": "tok-123"}
            if "/api/v1/search" in url:
                assert headers["X-Apple-CSRF-Token"] == "tok-123"
                return 200, {"res": {"totalRecords": 1, "searchResults": [{
                    "positionId": "2001", "reqId": "2001",
                    "transformedPostingTitle": "ml-engineer",
                    "postingTitle": "ML Engineer",
                    "jobSummary": "Short summary",
                    "postDateInGMT": "2026-12-20T00:00:00Z",
                    "standardWeeklyHours": 40,
                    "homeOffice": True,
                    "locations": [
                        {"name": "Cupertino, California, United States", "countryName": "United States"},
                        {"name": "Cork, Ireland", "countryName": "Ireland"},
                    ],
                }]}}
            if "/en-us/details/2001/ml-engineer" in url:
                return 200, detail_html
            return 404, None

        st, jobs = await w2.extract_apple(FakeHTTP(route), "apple", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertEqual(jobs[1]["is_us"], 0)
        for j in jobs:
            self.assertIn("Full Apple body", j["content"])
            self.assertIn("Minimum qualifications", j["content"])
            self.assertEqual(j["work_mode"], "Remote")

    async def test_google_listing_and_detail_chips(self):
        listing = (
            '<a aria-label="Learn more about Staff SWE" href="jobs/results/12345-staff-swe?hl=en_US">x</a>'
            '<span>1 jobs matched</span>'
        )
        detail = (
            '<meta name="description" content="Fallback desc">'
            '<div><h3>About the job</h3><p>Design core systems.</p></div>'
            '<div><h3>Minimum qualifications</h3><ul><li>BS CS</li></ul></div>'
            '<i>place</i><span>Mountain View, CA, USA</span>'
            '<i>corporate_fare</i><span>Google Cloud</span>'
        )

        def route(method, url, data, headers):
            if "jobs/results?" in url:
                return 200, listing
            if "/12345-staff-swe" in url:
                return 200, detail
            return 404, ""

        st, jobs = await w2.extract_google(FakeHTTP(route), "google", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "google_12345")
        self.assertEqual(jobs[0]["location"], "Mountain View, CA, USA")
        self.assertEqual(jobs[0]["department"], "Google Cloud")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertIn("Design core systems.", jobs[0]["content"])

    async def test_shopify_rmx_and_robots_safe_urls(self):
        rmx = json.dumps({"h": {"roles": {"props": {"roles": [
            {"id": "r1", "title": "Staff Eng", "href": "/careers/staff-eng_r1", "locations": ["Remote - United States"], "discipline": "Engineering"},
            {"id": "r2", "title": "Closed Role", "href": "/careers/closed_r2", "locations": ["Canada"], "discipline": "<General>"},
        ]}}}})
        listing = f'<script id="rmx-data">{rmx}</script>'
        detail_r1 = (
            '<div itemtype="https://schema.org/JobPosting" data-component-extra-job-posting-id="r1">'
            '<meta itemprop="datePosted" content="2026-12-22">'
            '<meta itemprop="employmentType" content="FULL_TIME">'
            '<div itemprop="description"><p>Commerce at scale.</p></div></div>'
        )

        def route(method, url, data, headers):
            if url == "https://www.shopify.com/careers":
                return 200, listing
            if url.endswith("/staff-eng_r1"):
                return 200, detail_r1, {}
            if url.endswith("/closed_r2"):
                return 410, "", {}
            return 404, "", {}

        http = FakeHTTP(route)
        st, jobs = await w2.extract_shopify(http, "shopify", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "shopify_r1")
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertEqual(jobs[0]["work_mode"], "Remote")
        self.assertIn("Commerce at scale.", jobs[0]["content"])
        for _, url, _ in http.calls:
            self.assertNotIn("?", url)
            self.assertFalse(url.endswith(".data"))

    async def test_tiktok_and_bytedance_shared_throne_headers(self):
        def make_route(expected_path: str):
            def route(method, url, data, headers):
                assert headers["website-path"] == expected_path
                return 200, {"code": 0, "data": {"count": 1, "job_post_list": [{
                    "id": "7001", "title": "ML Ops",
                    "description": "<p>Operate pipelines.</p>",
                    "requirement": "<p>Go and Python.</p>",
                    "publish_time": 1700000000,
                    "job_category": {"en_name": "Engineering"},
                    "recruit_type": {"en_name": "Regular"},
                    "city_info": {"en_name": "San Jose", "parent": {"en_name": "United States"}},
                    "job_post_info": {"min_salary": 150000, "max_salary": 220000, "currency": "USD"},
                }]}}
            return route

        st1, tt = await w2.extract_tiktok(FakeHTTP(make_route("tiktok")), "tiktok", True)
        st2, bd = await w2.extract_bytedance(FakeHTTP(make_route("en")), "bytedance", True)
        self.assertEqual((st1, st2), (200, 200))
        self.assertEqual(tt[0]["company_name"], "TikTok")
        self.assertEqual(bd[0]["company_name"], "ByteDance")
        self.assertIn("Go and Python.", tt[0]["content"])
        self.assertEqual(tt[0]["is_us"], 1)
        self.assertEqual(bd[0]["salary_period"], "year")

    async def test_bending_spoons_next_data_and_salary(self):
        payload = {"props": {"pageProps": {"list": [
            {
                "id": "pos1", "jobTitle": "Software Engineer", "status": "active", "isEvent": False,
                "officeLocations": [{"title": "Atlanta (GA)", "country": {"isoCode": "US", "name": "United States"}}],
                "additionalRemoteWorkCountries": [],
                "workSchedule": "full_time", "typesOfWork": ["Engineering"],
                "highLevelDescription": "<p>Build products.</p>",
                "sellingPoints": [{"isPay": True, "description": "The annual salary offers $140,000 - $180,000."}],
            },
            {"id": "ev1", "jobTitle": "Open Day", "isEvent": True, "status": "active"},
        ]}}}
        page = f'<script id="__NEXT_DATA__">{json.dumps(payload)}</script>'
        st, jobs = await w2.extract_bending_spoons(FakeHTTP(lambda m, u, d, h: (200, page)), "bending_spoons", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["is_us"], 1)
        self.assertEqual((jobs[0]["salary_min"], jobs[0]["salary_max"], jobs[0]["salary_currency"]), (140000.0, 180000.0, "USD"))

    async def test_remoteok_skips_metadata_and_strips_antibot(self):
        data = [
            {"last_updated": 1700000000, "legal": "notice"},
            {
                "id": "555", "position": "Backend Dev", "company": "Acme",
                "url": "https://remoteok.com/remote-jobs/555",
                "location": "United States", "epoch": 1700000000,
                "salary_min": 120000, "salary_max": 160000,
                "description": "<p>Great role. Please mention the word **FOO** and tag #bar when applying (https://example.com).</p>",
            },
        ]
        st, jobs = await w2.extract_remoteok(FakeHTTP(lambda m, u, d, h: (200, data)), "remoteok", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 1)
        self.assertNotIn("Please mention the word", jobs[0]["content"])
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_weworkremotely_dedupes_across_10_feeds(self):
        xml = (
            "<rss><channel><item><guid>g1</guid><link>https://weworkremotely.com/jobs/1</link>"
            "<title>Acme Co: Senior Python Engineer</title><country>USA</country>"
            "<region>Anywhere in the World</region><pubDate>Sun, 20 Dec 2026 00:00:00 +0000</pubDate>"
            "<description>&lt;p&gt;Remote Python role.&lt;/p&gt;</description></item></channel></rss>"
        )
        http = FakeHTTP(lambda m, u, d, h: (200, xml))
        st, jobs = await w2.extract_weworkremotely(http, "weworkremotely", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(http.calls), 10)
        self.assertEqual(len(jobs), 1)
        self.assertEqual((jobs[0]["company_name"], jobs[0]["title"]), ("Acme Co", "Senior Python Engineer"))
        self.assertEqual(jobs[0]["is_us"], 1)

    async def test_ycombinator_hiring_filter_and_props_mismatch_guard(self):
        postings = [
            {
                "id": 77, "title": "Founding Engineer", "url": "/companies/acme/jobs/77-fe",
                "applyUrl": "https://account.ycombinator.com/authenticate?continue=foo",
                "location": "San Francisco, CA", "salaryRange": "$180K - $220K",
                "type": "Full-time", "createdAt": "2 days", "companyName": "Acme AI",
            },
            {
                "id": 78, "title": "Old Data Role", "url": "/companies/acme/jobs/78-old",
                "location": "New York, NY", "type": "Full-time", "createdAt": "about 2 months", "companyName": "Acme AI",
            },
        ]
        company_html = html.escape(json.dumps({"jobPostings": postings}))
        mismatch_detail = f'<div data-page="{html.escape(json.dumps({"props": {"job": {"id": 999, "description": "WRONG"}}}))}"></div>'

        def route(method, url, data, headers):
            if "api.ycombinator.com/v0.1/companies?page=1" in url:
                return 200, {"totalPages": 1, "companies": [
                    {"slug": "acme", "badges": ["isHiring"]},
                    {"slug": "quiet", "badges": []},
                ]}
            if url.endswith("/companies/acme"):
                return 200, company_html
            if "/jobs/77-fe" in url:
                return 200, mismatch_detail
            return 404, ""

        http = FakeHTTP(route)
        st, jobs = await w2.extract_ycombinator(http, "ycombinator", True)
        self.assertEqual(st, 200)
        self.assertEqual(len(jobs), 2)
        by_id = {j["job_id"]: j for j in jobs}
        self.assertEqual(by_id["ycombinator_77"]["company_name"], "Acme AI")
        self.assertEqual(by_id["ycombinator_77"]["content"], "")  # mismatched props.job rejected
        self.assertEqual(by_id["ycombinator_77"]["apply_url"], "https://www.ycombinator.com/companies/acme/jobs/77-fe")
        self.assertEqual(by_id["ycombinator_77"]["date_source"], "yc_relative")
        self.assertEqual((by_id["ycombinator_77"]["salary_min"], by_id["ycombinator_77"]["salary_max"]), (180000.0, 220000.0))
        self.assertEqual(by_id["ycombinator_78"]["date_source"], "yc_relative")
        self.assertTrue(by_id["ycombinator_78"]["posted_at"])
        # Old job (>35 days) skipped during detail enrichment.
        self.assertFalse(any("/jobs/78-old" in u for _, u, _ in http.calls))


if __name__ == "__main__":
    unittest.main()
