"""Modular ATS adapter registry merged into extract_live_jobs.PLATFORM_HANDLERS."""
from __future__ import annotations

from typing import Any, Callable, Dict, FrozenSet, List, Tuple

from .wave0_local import extract_join, extract_personio, extract_teamtailor
from .wave1_us_api import (
    extract_applicantpro,
    extract_clearcompany,
    extract_comeet,
    extract_crelate,
    extract_hireology,
    extract_isolved_hire,
    extract_jibe,
    extract_jobscore,
    extract_neogov,
    extract_paycor,
    extract_recruiterflow,
)
from .wave2_single_sources import (
    extract_amazon,
    extract_apple,
    extract_bending_spoons,
    extract_bytedance,
    extract_google,
    extract_remoteok,
    extract_shopify,
    extract_tiktok,
    extract_weworkremotely,
    extract_ycombinator,
)

HandlerFn = Callable[..., Any]

ADAPTER_HANDLERS: Dict[str, HandlerFn] = {
    # Wave 0 (existing exports in exports/us_*_companies.csv)
    "join": extract_join,
    "join_com": extract_join,
    "personio": extract_personio,
    "teamtailor": extract_teamtailor,
    # Wave 1 (pure-HTTP API / Atom / RSS / JSON feeds)
    "hireology": extract_hireology,
    "applicantpro": extract_applicantpro,
    "isolved_hire": extract_isolved_hire,
    "paycor": extract_paycor,
    "neogov": extract_neogov,
    "clearcompany": extract_clearcompany,
    "comeet": extract_comeet,
    "recruiterflow": extract_recruiterflow,
    "jibe": extract_jibe,
    "jobscore": extract_jobscore,
    "crelate": extract_crelate,
    # Wave 2A (pure-HTTP single-company & single-source feeds)
    "amazon": extract_amazon,
    "apple": extract_apple,
    "google": extract_google,
    "shopify": extract_shopify,
    "tiktok": extract_tiktok,
    "bytedance": extract_bytedance,
    "bending_spoons": extract_bending_spoons,
    "remoteok": extract_remoteok,
    "weworkremotely": extract_weworkremotely,
    "ycombinator": extract_ycombinator,
}

# Platforms where load_companies() should forward board_url rather than bare slug
# so custom domains, regional TLDs, and query-param clientIds survive intact.
URL_ROUTED_PLATFORMS: FrozenSet[str] = frozenset({
    "personio",
    "teamtailor",
    "paycor",
    "neogov",
    "clearcompany",
    "comeet",
    "jibe",
    "applicantpro",
    "isolved_hire",
})

# Single-company / single-source feeds (extended tiered timeouts, no CSV needed, self-enriching).
SINGLE_SOURCE_PLATFORMS: FrozenSet[str] = frozenset({
    "amazon",
    "apple",
    "google",
    "shopify",
    "tiktok",
    "bytedance",
    "bending_spoons",
    "remoteok",
    "weworkremotely",
    "ycombinator",
})

__all__ = [
    "ADAPTER_HANDLERS",
    "URL_ROUTED_PLATFORMS",
    "SINGLE_SOURCE_PLATFORMS",
]
