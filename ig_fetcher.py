# language: Python 3.10+
# No-login Instagram profile fetcher (from s.py)
# Strategy: intercept Instagram's web_profile_info XHR during page load.
# Falls back to og: meta tags if the XHR is gated.
# pip install playwright requests && playwright install chromium

from __future__ import annotations

import json
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

UAS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
]

CACHE_DIR = Path(".cache")
CACHE_DIR.mkdir(exist_ok=True)
CACHE_TTL = 300  # shorter for monitoring


def _safe_str(s: Any) -> str:
    if s is None:
        return ""
    s = str(s)
    try:
        s = s.encode("utf-8", "surrogatepass").decode("utf-8", "replace")
    except Exception:
        s = s.encode("utf-8", "replace").decode("utf-8", "replace")
    return "".join(ch for ch in s if ch == "\n" or ch >= " ")


def _unescape_json_str(s: str) -> str:
    if not s:
        return ""
    try:
        return _safe_str(json.loads('"' + s + '"'))
    except Exception:
        s2 = (
            s.replace('\\"', '"')
            .replace("\\/", "/")
            .replace("\\n", " ⏎ ")
            .replace("\\t", " ")
            .replace("\\\\", "\\")
        )

        def _u(m: re.Match) -> str:
            try:
                cp = int(m.group(1), 16)
                if 0xD800 <= cp <= 0xDFFF:
                    return ""
                return chr(cp)
            except Exception:
                return ""

        return _safe_str(re.sub(r"\\u([0-9a-fA-F]{4})", _u, s2))


def normalize_username(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    m = re.search(r"instagram\.com/([A-Za-z0-9_.]+)", s, re.I)
    if m:
        s = m.group(1)
    return s.lstrip("@").lower().strip("/")


class Cache:
    def __init__(self, ttl: int = CACHE_TTL):
        self.ttl = ttl

    def _path(self, key: str) -> Path:
        return CACHE_DIR / f"{re.sub(r'[^a-zA-Z0-9_.-]', '_', key)}.json"

    def get(self, key: str) -> dict | None:
        p = self._path(key)
        if not p.exists():
            return None
        try:
            if time.time() - p.stat().st_mtime > self.ttl:
                return None
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return None

    def set(self, key: str, data: dict) -> None:
        try:
            self._path(key).write_text(
                json.dumps(data, ensure_ascii=False), encoding="utf-8"
            )
        except Exception:
            pass

    def clear(self) -> None:
        for f in CACHE_DIR.glob("*.json"):
            try:
                f.unlink()
            except Exception:
                pass


def parse_api(blob: dict, username: str) -> dict | None:
    """Parse a web_profile_info response payload into a flat dict."""
    user = (blob.get("data") or {}).get("user") if isinstance(blob, dict) else None
    if not user:
        return None

    out: dict[str, Any] = {
        "username": user.get("username") or username,
        "fetched_at": int(time.time()),
    }

    for src, dst in (
        ("full_name", "full_name"),
        ("biography", "bio"),
        ("category_name", "category"),
        ("external_url", "external_url"),
        ("profile_pic_url_hd", "profile_pic"),
        ("profile_pic_url", "profile_pic"),
    ):
        v = user.get(src)
        if v:
            out.setdefault(dst, v)

    uid = user.get("id") or user.get("pk")
    if uid:
        out["user_id"] = str(uid)

    for src, dst in (
        ("is_private", "private"),
        ("is_verified", "verified"),
        ("is_business_account", "business"),
        ("is_professional_account", "professional"),
    ):
        v = user.get(src)
        if v is not None:
            out.setdefault(dst, v)

    for src, dst in (
        ("edge_followed_by", "followers"),
        ("edge_follow", "following"),
        ("edge_owner_to_timeline_media", "posts"),
    ):
        v = user.get(src)
        if isinstance(v, dict):
            out.setdefault(dst, v.get("count", 0))

    return out


def _meta(html: str, prop: str) -> str | None:
    for pat in (
        rf'<meta[^>]+property="{prop}"[^>]+content="([^"]*)"',
        rf'<meta[^>]+content="([^"]*)"[^>]+property="{prop}"',
        rf'<meta[^>]+name="{prop}"[^>]+content="([^"]*)"',
    ):
        m = re.search(pat, html)
        if m:
            return _unescape_json_str(m.group(1))
    return None


def _gs(html: str, key: str, maxlen: int = 400) -> str | None:
    m = re.search(rf'"{key}":"((?:[^"\\]|\\.){{0,{maxlen}}})"', html)
    return _unescape_json_str(m.group(1)) if m else None


def _gb(html: str, key: str) -> bool | None:
    m = re.search(rf'"{key}":(true|false)', html)
    return None if not m else (m.group(1) == "true")


def _gi(html: str, key: str) -> int | None:
    m = re.search(rf'"{key}":(\d+)', html)
    return None if not m else int(m.group(1))


def parse_html(html: str, username: str) -> dict | None:
    if not html or len(html) < 3000:
        return None
    out: dict[str, Any] = {"username": username, "fetched_at": int(time.time())}

    desc = _meta(html, "og:description") or ""
    for key, pat in (
        ("followers", r"([\d\.,KMBkmb]+)\s+Followers?"),
        ("following", r"([\d\.,KMBkmb]+)\s+Following"),
        ("posts", r"([\d\.,KMBkmb]+)\s+Posts?"),
    ):
        m = re.search(pat, desc)
        if m:
            out[key] = m.group(1)

    title = _meta(html, "og:title") or ""
    m = re.search(r"^(.*?)\s*\(@[^)]+\)", title)
    if m and m.group(1).strip() and m.group(1).strip().lower() != "instagram":
        out["full_name"] = m.group(1).strip()

    pic = _meta(html, "og:image")
    if pic:
        out["profile_pic"] = pic

    for key, maxlen in (
        ("bio", 600),
        ("full_name", 200),
        ("category", 80),
        ("external_url", 400),
    ):
        src = {"category": "category_name"}.get(key, key)
        v = _gs(html, src, maxlen)
        if v:
            out.setdefault(key, v)

    for key, src in (
        ("private", "is_private"),
        ("verified", "is_verified"),
        ("business", "is_business_account"),
        ("professional", "is_professional_account"),
    ):
        b = _gb(html, src)
        if b is not None:
            out.setdefault(key, b)

    uid = _gi(html, "id") or _gi(html, "pk")
    if uid:
        out["user_id"] = str(uid)

    # Detect "page not found" / unavailable
    lower = html.lower()
    if any(
        x in lower
        for x in (
            "sorry, this page isn't available",
            "the link you followed may be broken",
            "page not found",
            "user not found",
        )
    ):
        return None

    # Must have at least some identity signal
    if not (out.get("full_name") or out.get("followers") or out.get("profile_pic") or out.get("user_id")):
        return None

    return out


def parse_count(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, int):
        return value
    s = str(value).replace(",", "").replace(" ", "").upper().strip()
    try:
        if s.endswith("K"):
            return int(float(s[:-1]) * 1_000)
        if s.endswith("M"):
            return int(float(s[:-1]) * 1_000_000)
        if s.endswith("B"):
            return int(float(s[:-1]) * 1_000_000_000)
        return int(float(s))
    except Exception:
        return 0


class Engine:
    """Shared Chromium for public (no-cookie) Instagram profile fetches."""

    def __init__(self, headless: bool = True):
        self.headless = headless
        self._pw = None
        self._browser = None

    def _ensure(self):
        if self._browser is not None:
            return
        from playwright.sync_api import sync_playwright

        self._pw = sync_playwright().start()
        self._browser = self._pw.chromium.launch(
            headless=self.headless,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-dev-shm-usage",
            ],
        )

    def close(self):
        try:
            if self._browser:
                self._browser.close()
        except Exception:
            pass
        try:
            if self._pw:
                self._pw.stop()
        except Exception:
            pass
        self._browser = None
        self._pw = None

    def fetch_data(self, username: str, timeout_ms: int = 30000) -> dict | None:
        """Load page, intercept web_profile_info XHR, parse; fallback to og: meta."""
        self._ensure()
        username = normalize_username(username)
        if not username:
            return None

        kwargs: dict[str, Any] = {
            "user_agent": random.choice(UAS),
            "viewport": {"width": 1366, "height": 768},
            "locale": "en-US",
            "extra_http_headers": {
                "Accept-Language": "en-US,en;q=0.9",
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
            },
        }

        ctx = self._browser.new_context(**kwargs)
        page = ctx.new_page()
        captured: list[dict] = []

        def _capture(resp):
            try:
                if "web_profile_info" in resp.url or "/graphql/query" in resp.url:
                    if resp.status == 200:
                        captured.append(resp.json())
            except Exception:
                pass

        page.on("response", _capture)
        html = None
        try:
            page.goto(
                f"https://www.instagram.com/{username}/",
                wait_until="domcontentloaded",
                timeout=timeout_ms,
            )
            try:
                page.wait_for_load_state("networkidle", timeout=12000)
            except Exception:
                pass
            page.wait_for_timeout(1500)
            html = page.content()
        except Exception as e:
            print(f"[ig_fetcher] load error for @{username}: {e}")
        finally:
            try:
                ctx.close()
            except Exception:
                pass

        # Primary: XHR payload
        for blob in captured:
            d = parse_api(blob, username)
            if d:
                if html:
                    hd = parse_html(html, username)
                    if hd:
                        for k, v in hd.items():
                            d.setdefault(k, v)
                return d

        # Fallback: HTML only
        if html:
            return parse_html(html, username)
        return None


# Global shared engine + cache for the bot
_cache = Cache(ttl=60)  # short TTL so monitoring stays fresh
_engine: Engine | None = None


def get_engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = Engine(headless=True)
    return _engine


def close_engine():
    global _engine
    if _engine is not None:
        _engine.close()
        _engine = None


def fetch_profile(username: str, use_cache: bool = True) -> dict | None:
    """
    Public API: return normalized profile dict or None if unavailable.
    """
    username = normalize_username(username)
    if not username:
        return None

    key = f"profile_{username}"
    if use_cache:
        hit = _cache.get(key)
        if hit is not None:
            return hit

    engine = get_engine()
    raw = engine.fetch_data(username)
    if not raw:
        return None

    # Normalize to the shape the bot/card generator expects
    profile = {
        "username": raw.get("username") or username,
        "display_name": raw.get("full_name") or raw.get("username") or username,
        "biography": _safe_str(raw.get("bio") or ""),
        "followers": parse_count(raw.get("followers")),
        "following": parse_count(raw.get("following")),
        "posts": parse_count(raw.get("posts")),
        "verified": bool(raw.get("verified")),
        "private": bool(raw.get("private")),
        "profile_picture_url": raw.get("profile_pic") or "",
        "user_id": raw.get("user_id"),
        "fetched_at": raw.get("fetched_at"),
        # keep raw fields too
        "full_name": raw.get("full_name"),
        "bio": raw.get("bio"),
        "profile_pic": raw.get("profile_pic"),
    }

    _cache.set(key, profile)
    return profile
