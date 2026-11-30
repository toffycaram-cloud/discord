#!/usr/bin/env python3
"""
Instagram Account Monitor Discord Bot
======================================
Public no-cookie Instagram profile monitoring (s.py / ig_fetcher strategy),
PostgreSQL persistence, and Discord prefix + native slash commands.

Uses Playwright to intercept Instagram's web_profile_info XHR (or og: meta fallback).
No Instagram login or sessionid is required.

Railway environment variables:
  DISCORD_TOKEN=...       Discord bot token (NOT the client secret)
  DATABASE_URL=...        Railway PostgreSQL connection URL
  CHECK_INTERVAL=60       Optional monitoring interval in seconds
  STATE_CONFIRMATION_COUNT=2

Install: pip install discord.py psycopg2-binary python-dotenv playwright requests pillow
         playwright install chromium
Run: python bot.py
"""

from __future__ import annotations


# ============================================================
# UNIFIED IMPORTS
# ============================================================
import asyncio
import html as html_lib
import json
import os
import re
import textwrap
import uuid
from datetime import datetime, timedelta
from io import BytesIO
from typing import Optional
from urllib.parse import urlparse

import psycopg2
from psycopg2.extras import RealDictCursor
import requests
from dotenv import load_dotenv
from PIL import (
    Image,
    ImageDraw,
    ImageFont,
    ImageFilter,
    ImageEnhance,
)
# playwright is used only inside ig_fetcher (sync API) — no async playwright needed here
import discord
from discord.ext import commands




# ============================================================
# SECTION: config.py
# ============================================================

# import os   # (moved to unified imports)

# from dotenv import load_dotenv   # (moved to unified imports)


load_dotenv()


DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "").strip()

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

# No cookies required. Uses public no-login fetcher (ig_fetcher / s.py strategy).
# Intercepts Instagram's own web_profile_info XHR or falls back to og: meta tags.

# This Discord build is open-access: no owner ID or allowlist is required.
ACCESS_DENIED_TEXT = "Access is currently unavailable. Please try again later."



def _positive_int(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default

    return value if value > 0 else default


# How often each monitoring task checks Instagram.
CHECK_INTERVAL = _positive_int(
    "CHECK_INTERVAL",
    60,
)


# Number of consecutive identical observations required
# before a state transition is considered confirmed.
STATE_CONFIRMATION_COUNT = _positive_int(
    "STATE_CONFIRMATION_COUNT",
    2,
)




# ============================================================
# SECTION: auth.py
# ============================================================

from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import RealDictCursor

# from config import DATABASE_URL   # (resolved in same namespace)


def get_connection():
    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL environment variable is not set."
        )

    return psycopg2.connect(DATABASE_URL)


def init_subscription_database():
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS subscriptions (
                    user_id BIGINT PRIMARY KEY,
                    plan TEXT NOT NULL,
                    added_at TIMESTAMP NOT NULL,
                    expires_at TIMESTAMP NULL,
                    allowed_by BIGINT NOT NULL
                )
                """
            )

        connection.commit()

    finally:
        connection.close()


def is_owner(user_id: int):
    # No owner-ID concept in the Discord edition.
    return False


def _calculate_expiry(duration: str):
    duration = str(duration).lower().strip()

    if duration == "lifetime":
        return None

    if not duration.endswith("d"):
        raise ValueError(
            "Invalid duration. Example: 30d"
        )

    try:
        days = int(duration[:-1])
    except ValueError:
        raise ValueError(
            "Invalid duration."
        )

    if days <= 0:
        raise ValueError(
            "Days must be greater than 0."
        )

    return datetime.now() + timedelta(days=days)


def allow_user(user_id: int, duration: str):
    user_id = int(user_id)
    duration = str(duration).lower().strip()

    expiry = _calculate_expiry(duration)

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO subscriptions (
                    user_id,
                    plan,
                    added_at,
                    expires_at,
                    allowed_by
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (user_id)
                DO UPDATE SET
                    plan = EXCLUDED.plan,
                    added_at = EXCLUDED.added_at,
                    expires_at = EXCLUDED.expires_at,
                    allowed_by = EXCLUDED.allowed_by
                """,
                (
                    user_id,
                    duration,
                    datetime.now(),
                    expiry,
                    0,
                ),
            )

        connection.commit()

    finally:
        connection.close()


def extend_user(user_id: int, duration: str):
    user_id = int(user_id)
    duration = str(duration).lower().strip()

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                SELECT *
                FROM subscriptions
                WHERE user_id = %s
                """,
                (user_id,),
            )

            user = cursor.fetchone()

            if user is None:
                return False

            if duration == "lifetime":
                cursor.execute(
                    """
                    UPDATE subscriptions
                    SET plan = 'lifetime',
                        expires_at = NULL
                    WHERE user_id = %s
                    """,
                    (user_id,),
                )

                connection.commit()
                return True

            if not duration.endswith("d"):
                return False

            try:
                days = int(duration[:-1])
            except ValueError:
                return False

            if days <= 0:
                return False

            current_expiry = user["expires_at"]

            # A lifetime subscription cannot be extended with days.
            if current_expiry is None:
                return False

            now = datetime.now()

            if current_expiry < now:
                current_expiry = now

            new_expiry = (
                current_expiry
                + timedelta(days=days)
            )

            cursor.execute(
                """
                UPDATE subscriptions
                SET plan = %s,
                    expires_at = %s
                WHERE user_id = %s
                """,
                (
                    duration,
                    new_expiry,
                    user_id,
                ),
            )

        connection.commit()
        return True

    finally:
        connection.close()


def revoke_user(user_id: int):
    user_id = int(user_id)

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM subscriptions
                WHERE user_id = %s
                """,
                (user_id,),
            )

            deleted = cursor.rowcount > 0

        connection.commit()
        return deleted

    finally:
        connection.close()


def cleanup_expired():
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM subscriptions
                WHERE expires_at IS NOT NULL
                  AND expires_at <= %s
                """,
                (datetime.now(),),
            )

        connection.commit()

    finally:
        connection.close()


def is_allowed(user_id: int):
    # Access is open to any Discord user who can use the bot in an allowed channel.
    return True


def get_user(user_id: int):
    user_id = int(user_id)

    cleanup_expired()

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                SELECT
                    user_id,
                    plan,
                    added_at,
                    expires_at,
                    allowed_by
                FROM subscriptions
                WHERE user_id = %s
                """,
                (user_id,),
            )

            user = cursor.fetchone()

            if user is None:
                return None

            return {
                "user_id": user["user_id"],
                "plan": user["plan"],
                "added_at": user["added_at"].isoformat(),
                "expires_at": (
                    user["expires_at"].isoformat()
                    if user["expires_at"]
                    else None
                ),
                "allowed_by": user["allowed_by"],
            }

    finally:
        connection.close()


def get_users():
    cleanup_expired()

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                SELECT
                    user_id,
                    plan,
                    added_at,
                    expires_at,
                    allowed_by
                FROM subscriptions
                ORDER BY added_at
                """
            )

            rows = cursor.fetchall()

            users = {}

            for row in rows:
                users[str(row["user_id"])] = {
                    "plan": row["plan"],
                    "added_at": row["added_at"].isoformat(),
                    "expires_at": (
                        row["expires_at"].isoformat()
                        if row["expires_at"]
                        else None
                    ),
                    "allowed_by": row["allowed_by"],
                }

            return users

    finally:
        connection.close()


# ============================================================
# SECTION: database.py
# ============================================================

from datetime import datetime

import psycopg2
from psycopg2.extras import RealDictCursor

# from config import DATABASE_URL   # (resolved in same namespace)


def get_connection():
    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL environment variable is not set."
        )

    return psycopg2.connect(DATABASE_URL)


def _row_to_task(row):
    return dict(row) if row is not None else None


def _migrate_monitoring_tasks(cursor):
    """
    Upgrade an existing monitoring_tasks table without deleting
    existing monitoring records.
    """

    cursor.execute(
        """
        ALTER TABLE monitoring_tasks
            ADD COLUMN IF NOT EXISTS id BIGSERIAL,
            ADD COLUMN IF NOT EXISTS username TEXT,
            ADD COLUMN IF NOT EXISTS monitor_type TEXT,
            ADD COLUMN IF NOT EXISTS requester_user_id BIGINT,
            ADD COLUMN IF NOT EXISTS chat_id BIGINT,
            ADD COLUMN IF NOT EXISTS last_confirmed_state TEXT,
            ADD COLUMN IF NOT EXISTS last_observed_state TEXT,
            ADD COLUMN IF NOT EXISTS candidate_state TEXT,
            ADD COLUMN IF NOT EXISTS candidate_count INTEGER
                NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS checks BIGINT
                NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS active BOOLEAN
                NOT NULL DEFAULT TRUE,
            ADD COLUMN IF NOT EXISTS created_at TIMESTAMP
                NOT NULL DEFAULT CURRENT_TIMESTAMP,
            ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP
                NOT NULL DEFAULT CURRENT_TIMESTAMP,
            ADD COLUMN IF NOT EXISTS last_checked_at TIMESTAMP,
            ADD COLUMN IF NOT EXISTS completed_at TIMESTAMP
        """
    )

    # Legacy compatibility.
    cursor.execute(
        """
        ALTER TABLE monitoring_tasks
            ADD COLUMN IF NOT EXISTS task_type TEXT
        """
    )

    cursor.execute(
        """
        UPDATE monitoring_tasks
        SET task_type = monitor_type
        WHERE task_type IS NULL
        """
    )

    cursor.execute(
        """
        ALTER TABLE monitoring_tasks
            ALTER COLUMN task_type DROP NOT NULL
        """
    )

    # Backfill NULL values from partially migrated tables.
    cursor.execute(
        """
        UPDATE monitoring_tasks
        SET
            username = COALESCE(username, ''),
            monitor_type = COALESCE(monitor_type, 'ban'),
            requester_user_id = COALESCE(requester_user_id, 0),
            chat_id = COALESCE(chat_id, 0),
            last_confirmed_state =
                COALESCE(last_confirmed_state, 'unknown'),
            candidate_count = COALESCE(candidate_count, 0),
            checks = COALESCE(checks, 0),
            active = COALESCE(active, TRUE),
            created_at =
                COALESCE(created_at, CURRENT_TIMESTAMP),
            updated_at =
                COALESCE(updated_at, CURRENT_TIMESTAMP)
        WHERE
            username IS NULL
            OR monitor_type IS NULL
            OR requester_user_id IS NULL
            OR chat_id IS NULL
            OR last_confirmed_state IS NULL
            OR candidate_count IS NULL
            OR checks IS NULL
            OR active IS NULL
            OR created_at IS NULL
            OR updated_at IS NULL
        """
    )

    cursor.execute(
        """
        ALTER TABLE monitoring_tasks
            ALTER COLUMN username SET NOT NULL,
            ALTER COLUMN monitor_type SET NOT NULL,
            ALTER COLUMN requester_user_id SET NOT NULL,
            ALTER COLUMN chat_id SET NOT NULL,
            ALTER COLUMN last_confirmed_state SET NOT NULL,
            ALTER COLUMN candidate_count SET NOT NULL,
            ALTER COLUMN checks SET NOT NULL,
            ALTER COLUMN active SET NOT NULL,
            ALTER COLUMN created_at SET NOT NULL,
            ALTER COLUMN updated_at SET NOT NULL,
            ALTER COLUMN active SET DEFAULT TRUE,
            ALTER COLUMN candidate_count SET DEFAULT 0,
            ALTER COLUMN checks SET DEFAULT 0,
            ALTER COLUMN created_at
                SET DEFAULT CURRENT_TIMESTAMP,
            ALTER COLUMN updated_at
                SET DEFAULT CURRENT_TIMESTAMP
        """
    )

    # Keep the newest active task when legacy databases contain
    # duplicate active rows for the same owner/username/type.
    cursor.execute(
        """
        WITH ranked AS (
            SELECT
                ctid,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        username,
                        monitor_type,
                        requester_user_id
                    ORDER BY
                        created_at DESC,
                        id DESC
                ) AS row_number
            FROM monitoring_tasks
            WHERE active = TRUE
        )
        UPDATE monitoring_tasks AS task
        SET
            active = FALSE,
            completed_at =
                COALESCE(
                    task.completed_at,
                    CURRENT_TIMESTAMP
                ),
            updated_at = CURRENT_TIMESTAMP
        FROM ranked
        WHERE
            task.ctid = ranked.ctid
            AND ranked.row_number > 1
        """
    )


def init_monitoring_database():
    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS monitoring_tasks (
                    id BIGSERIAL PRIMARY KEY,

                    username TEXT NOT NULL,

                    monitor_type TEXT NOT NULL
                        CHECK (
                            monitor_type IN ('ban', 'unban')
                        ),

                    requester_user_id BIGINT NOT NULL,
                    chat_id BIGINT NOT NULL,

                    last_confirmed_state TEXT NOT NULL,
                    last_observed_state TEXT NULL,

                    candidate_state TEXT NULL,
                    candidate_count INTEGER NOT NULL DEFAULT 0,

                    checks BIGINT NOT NULL DEFAULT 0,

                    active BOOLEAN NOT NULL DEFAULT TRUE,

                    created_at TIMESTAMP NOT NULL
                        DEFAULT CURRENT_TIMESTAMP,

                    updated_at TIMESTAMP NOT NULL
                        DEFAULT CURRENT_TIMESTAMP,

                    last_checked_at TIMESTAMP NULL,
                    completed_at TIMESTAMP NULL
                )
                """
            )

            _migrate_monitoring_tasks(cursor)

            cursor.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS
                    monitoring_tasks_active_owner_type_idx
                ON monitoring_tasks (
                    username,
                    monitor_type,
                    requester_user_id
                )
                WHERE active
                """
            )

            cursor.execute(
                """
                CREATE INDEX IF NOT EXISTS
                    monitoring_tasks_active_idx
                ON monitoring_tasks (
                    active,
                    requester_user_id,
                    created_at
                )
                """
            )

        connection.commit()

    finally:
        connection.close()


def create_monitor_task(
    username,
    monitor_type,
    requester_user_id,
    chat_id,
    initial_state,
):
    username = str(username).lower().lstrip("@").strip()
    monitor_type = str(monitor_type).lower().strip()

    if monitor_type not in {"ban", "unban"}:
        raise ValueError(
            "monitor_type must be 'ban' or 'unban'."
        )

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                INSERT INTO monitoring_tasks (
                    username,
                    monitor_type,
                    task_type,
                    requester_user_id,
                    chat_id,
                    last_confirmed_state,
                    last_observed_state
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s
                )
                ON CONFLICT (
                    username,
                    monitor_type,
                    requester_user_id
                )
                WHERE active
                DO NOTHING
                RETURNING *
                """,
                (
                    username,
                    monitor_type,
                    monitor_type,
                    int(requester_user_id),
                    int(chat_id),
                    initial_state,
                    initial_state,
                ),
            )

            task = _row_to_task(cursor.fetchone())

        connection.commit()
        return task

    finally:
        connection.close()


def get_active_tasks(
    requester_user_id=None,
    username=None,
):
    clauses = ["active = TRUE"]
    params = []

    if requester_user_id is not None:
        clauses.append(
            "requester_user_id = %s"
        )
        params.append(int(requester_user_id))

    if username is not None:
        clauses.append("username = %s")
        params.append(
            str(username).lower().lstrip("@").strip()
        )

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                SELECT *
                FROM monitoring_tasks
                WHERE
                """
                + " AND ".join(clauses)
                + """
                ORDER BY created_at
                """,
                params,
            )

            return [
                _row_to_task(row)
                for row in cursor.fetchall()
            ]

    finally:
        connection.close()


def record_check(
    task_id,
    observed_state,
    candidate_state,
    candidate_count,
    confirmed_state=None,
):
    now = datetime.now()

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                UPDATE monitoring_tasks
                SET
                    checks = checks + 1,
                    last_checked_at = %s,
                    updated_at = %s,
                    last_observed_state = %s,
                    candidate_state = %s,
                    candidate_count = %s,
                    last_confirmed_state =
                        COALESCE(
                            %s,
                            last_confirmed_state
                        )
                WHERE
                    id = %s
                    AND active = TRUE
                RETURNING *
                """,
                (
                    now,
                    now,
                    observed_state,
                    candidate_state,
                    int(candidate_count),
                    confirmed_state,
                    int(task_id),
                ),
            )

            task = _row_to_task(cursor.fetchone())

        connection.commit()
        return task

    finally:
        connection.close()


def complete_task(task_id):
    """
    Atomically claim an active task for completion.

    Returns the completed row only once. If another worker
    already completed it, returns None.
    """

    now = datetime.now()

    connection = get_connection()

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute(
                """
                UPDATE monitoring_tasks
                SET
                    active = FALSE,
                    completed_at = %s,
                    updated_at = %s,
                    candidate_state = NULL,
                    candidate_count = 0
                WHERE
                    id = %s
                    AND active = TRUE
                RETURNING *
                """,
                (
                    now,
                    now,
                    int(task_id),
                ),
            )

            task = _row_to_task(cursor.fetchone())

        connection.commit()
        return task

    finally:
        connection.close()


def stop_tasks(task_ids):
    if not task_ids:
        return 0

    normalized_ids = [
        int(task_id)
        for task_id in task_ids
    ]

    now = datetime.now()

    connection = get_connection()

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE monitoring_tasks
                SET
                    active = FALSE,
                    completed_at = %s,
                    updated_at = %s,
                    candidate_state = NULL,
                    candidate_count = 0
                WHERE
                    active = TRUE
                    AND id = ANY(%s)
                """,
                (
                    now,
                    now,
                    normalized_ids,
                ),
            )

            count = cursor.rowcount

        connection.commit()
        return count

    finally:
        connection.close()


# ============================================================
# SECTION: browser.py  (NO-COOKIE — uses public ig_fetcher / s.py Engine)
# ============================================================

import asyncio
from typing import Optional

# The real browser work lives in ig_fetcher.Engine (sync Playwright, no cookies).
# This thin adapter only exists so the rest of the bot can call start/stop cleanly.

class BrowserManager:
    """Compatibility shim. Real fetching is done by ig_fetcher (no login/cookies)."""

    def __init__(self):
        self._started = False

    async def start(self):
        if self._started:
            return
        # Warm up the sync Engine in a thread so first check is fast.
        from ig_fetcher import get_engine
        await asyncio.to_thread(get_engine)
        self._started = True
        print("Public no-cookie Instagram fetcher started (ig_fetcher / s.py strategy).")

    async def stop(self):
        from ig_fetcher import close_engine
        await asyncio.to_thread(close_engine)
        self._started = False
        print("Instagram fetcher stopped.")

    async def close(self):
        await self.stop()

    # Stubs kept so any leftover references do not crash.
    async def new_page(self):
        raise RuntimeError("new_page is not used in no-cookie mode")

    async def release_page(self, page):
        pass

    async def report_failed(self, page):
        pass

    async def check_cookie_status(self) -> str:
        return "N/A — this build uses public no-cookie fetcher (no sessionid required)."


browser = BrowserManager()


# ============================================================
# SECTION: card_generator.py
# ============================================================

from PIL import (
    Image,
    ImageDraw,
    ImageFont,
    ImageOps,
    ImageFilter,
)

import requests
import os
import uuid
import textwrap

from io import BytesIO


# ============================================================
# CANVAS / QUALITY
# ============================================================

WIDTH = 1600
HEIGHT = 700

# Render at 8x for maximum edge/text/PFP quality.
# This is intentionally higher than the previous 4x render.
SCALE = 8

RENDER_WIDTH = WIDTH * SCALE
RENDER_HEIGHT = HEIGHT * SCALE

PROFILE_SIZE = 300

OUTPUT_FOLDER = "generated"
ASSETS_FOLDER = "assets"
FONT_FOLDER = "assets/fonts"

os.makedirs(OUTPUT_FOLDER, exist_ok=True)


# ============================================================
# COLORS
# ============================================================

WHITE = (255, 255, 255, 255)
LIGHT = (215, 215, 225, 255)
GRAY = (160, 160, 170, 255)

# Glass
GLASS_FILL = (255, 255, 255, 25)
GLASS_BORDER = (255, 255, 255, 78)

# Shadows
SHADOW_COLOR = (0, 0, 0, 65)


# ============================================================
# QUALITY SETTINGS
# ============================================================

# Low blur = sharper glass.
GLASS_BACKGROUND_BLUR = 4

# Low shadow blur = cleaner card edges.
GLASS_SHADOW_BLUR = 8

# Avatar shadow blur.
AVATAR_SHADOW_BLUR = 9

# Strong but controlled sharpening.
FINAL_SHARPEN_RADIUS = 1.15
FINAL_SHARPEN_PERCENT = 145
FINAL_SHARPEN_THRESHOLD = 2

# Extra PFP sharpening.
PFP_SHARPEN_RADIUS = 1.35
PFP_SHARPEN_PERCENT = 180
PFP_SHARPEN_THRESHOLD = 2


# ============================================================
# SCALING HELPER
# ============================================================

def S(value):
    """Scale normal coordinates to the high-resolution canvas."""
    return int(round(value * SCALE))


# ============================================================
# FONTS
# ============================================================

def font(name, size):
    return ImageFont.truetype(
        os.path.join(FONT_FOLDER, name),
        S(size),
    )


NAME_FONT = font(
    "Satoshi-Bold.otf",
    58,
)

USERNAME_FONT = font(
    "Satoshi-Medium.otf",
    30,
)

BIO_FONT = font(
    "Satoshi-Medium.otf",
    24,
)

NUMBER_FONT = font(
    "Satoshi-Bold.otf",
    40,
)

LABEL_FONT = font(
    "Satoshi-Medium.otf",
    23,
)


# ============================================================
# BACKGROUND
# ============================================================

def create_background():
    """Create a solid-black card background without external image assets."""
    return Image.new(
        "RGBA",
        (RENDER_WIDTH, RENDER_HEIGHT),
        (0, 0, 0, 255),
    )


# ============================================================
# ASSETS
# ============================================================

def load_verified():
    badge = Image.open(
        os.path.join(
            ASSETS_FOLDER,
            "verified.png",
        )
    ).convert("RGBA")

    # Larger verified badge.
    badge.thumbnail(
        (
            S(52),
            S(52),
        ),
        Image.Resampling.LANCZOS,
    )

    return badge


def load_instagram():
    icon = Image.open(
        os.path.join(
            ASSETS_FOLDER,
            "instagram.png",
        )
    ).convert("RGBA")

    # Approximately 2x larger than previous version.
    icon.thumbnail(
        (
            S(260),
            S(260),
        ),
        Image.Resampling.LANCZOS,
    )

    return icon


# ============================================================
# NUMBER FORMATTING
# ============================================================

def format_number(value):
    try:
        value = int(value)
    except Exception:
        return str(value)

    units = [
        (1_000_000_000, "B"),
        (1_000_000, "M"),
        (1_000, "K"),
    ]

    for amount, suffix in units:
        if value >= amount:
            number = value / amount

            return (
                f"{number:.1f}"
                .rstrip("0")
                .rstrip(".")
                + suffix
            )

    return str(value)


# ============================================================
# AVATAR DOWNLOAD
# ============================================================

def download_avatar(url):
    if not url:
        print("❌ No avatar URL")
        return None

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 "
            "(KHTML, like Gecko) "
            "Chrome/137.0.0.0 Safari/537.36"
        ),
        "Referer": "https://www.instagram.com/",
        "Accept": (
            "image/avif,image/webp,image/apng,"
            "image/svg+xml,image/*,*/*;q=0.8"
        ),
    }

    try:
        r = requests.get(
            url,
            headers=headers,
            timeout=30,
        )

        print("Avatar status:", r.status_code)

        r.raise_for_status()

        avatar = Image.open(
            BytesIO(r.content)
        ).convert("RGBA")

        print(
            "✅ Avatar downloaded:",
            avatar.size,
        )

        return avatar

    except Exception as e:
        print("❌ Avatar download failed:")
        print(e)

        return None


# ============================================================
# AVATAR MASK
# ============================================================

def avatar_mask(size):
    """
    High-resolution antialiased rounded-square mask.
    """

    mask = Image.new(
        "L",
        (
            size,
            size,
        ),
        0,
    )

    d = ImageDraw.Draw(mask)

    d.rounded_rectangle(
        (
            0,
            0,
            size - 1,
            size - 1,
        ),
        radius=S(42),
        fill=255,
    )

    return mask


# ============================================================
# MAXIMUM PFP SHARPENING
# ============================================================

def sharpen_avatar(avatar):
    """
    Aggressively sharpen the PFP while trying to avoid
    ugly halos around the rounded edges.
    """

    # First controlled high-quality sharpening.
    avatar = avatar.filter(
        ImageFilter.UnsharpMask(
            radius=S(PFP_SHARPEN_RADIUS),
            percent=PFP_SHARPEN_PERCENT,
            threshold=PFP_SHARPEN_THRESHOLD,
        )
    )

    # Second subtle detail pass.
    avatar = avatar.filter(
        ImageFilter.UnsharpMask(
            radius=S(0.55),
            percent=95,
            threshold=2,
        )
    )

    return avatar


# ============================================================
# DRAW AVATAR
# ============================================================

def draw_avatar(
    image,
    avatar_url,
):
    print("AVATAR URL:")
    print(avatar_url)

    avatar = None

    # --------------------------------------------------------
    # Existing locally downloaded avatar
    # --------------------------------------------------------

    if (
        avatar_url
        and os.path.exists(avatar_url)
    ):
        try:
            avatar = Image.open(
                avatar_url
            ).convert("RGBA")

        except Exception as e:
            print(
                "⚠️ Local avatar could not be opened:",
                e,
            )

            avatar = None

    # --------------------------------------------------------
    # Remote avatar
    # --------------------------------------------------------

    elif avatar_url:
        avatar = download_avatar(
            avatar_url
        )

    # --------------------------------------------------------
    # Fallback
    # --------------------------------------------------------

    if avatar is None:
        avatar = Image.new(
            "RGBA",
            (
                S(PROFILE_SIZE),
                S(PROFILE_SIZE),
            ),
            (
                230,
                230,
                230,
                255,
            ),
        )

    # --------------------------------------------------------
    # Resize at 8x
    # --------------------------------------------------------

    avatar = ImageOps.fit(
        avatar,
        (
            S(PROFILE_SIZE),
            S(PROFILE_SIZE),
        ),
        Image.Resampling.LANCZOS,
    )

    # --------------------------------------------------------
    # Maximum PFP sharpening
    # --------------------------------------------------------

    avatar = sharpen_avatar(
        avatar
    )

    # --------------------------------------------------------
    # Rounded mask
    # --------------------------------------------------------

    mask = avatar_mask(
        S(PROFILE_SIZE)
    )

    avatar.putalpha(
        mask
    )

    # --------------------------------------------------------
    # Avatar shadow
    # --------------------------------------------------------

    shadow_size = S(
        PROFILE_SIZE + 55
    )

    shadow = Image.new(
        "RGBA",
        (
            shadow_size,
            shadow_size,
        ),
        (
            0,
            0,
            0,
            0,
        ),
    )

    s = ImageDraw.Draw(
        shadow
    )

    s.rounded_rectangle(
        (
            S(28),
            S(30),
            S(PROFILE_SIZE + 28),
            S(PROFILE_SIZE + 30),
        ),
        radius=S(42),
        fill=SHADOW_COLOR,
    )

    shadow = shadow.filter(
        ImageFilter.GaussianBlur(
            S(AVATAR_SHADOW_BLUR)
        )
    )

    # --------------------------------------------------------
    # Shadow
    # --------------------------------------------------------

    image.alpha_composite(
        shadow,
        (
            S(65),
            S(95),
        ),
    )

    # --------------------------------------------------------
    # PFP
    # --------------------------------------------------------

    image.alpha_composite(
        avatar,
        (
            S(90),
            S(95),
        ),
    )


# ============================================================
# NAME FONT FITTING
# ============================================================

def fit_name_font(
    name,
    max_width=600,
):
    size = 58

    while size >= 34:

        f = font(
            "Satoshi-Bold.otf",
            size,
        )

        left, top, right, bottom = (
            f.getbbox(name)
        )

        if (
            right - left
        ) <= S(max_width):
            return f

        size -= 2

    return font(
        "Satoshi-Bold.otf",
        34,
    )


# ============================================================
# VERIFIED BADGE
# ============================================================

def draw_verified(
    image,
    x,
    y,
):
    badge = load_verified()

    image.alpha_composite(
        badge,
        (
            S(x),
            S(y),
        ),
    )


# ============================================================
# INSTAGRAM LOGO
# ============================================================

def draw_instagram_logo(
    image,
):
    logo = load_instagram()

    logo_width = logo.width / SCALE
    logo_height = logo.height / SCALE

    # Keep it comfortably inside the top-right corner.
    x = WIDTH - logo_width - 42
    y = 30

    image.alpha_composite(
        logo,
        (
            S(x),
            S(y),
        ),
    )


# ============================================================
# GLASS PANEL
# ============================================================

def draw_glass_panel(
    image,
    x,
    y,
    width,
    height,
    radius=30,
    fill=GLASS_FILL,
):
    """
    Sharp glass panel.

    Compared with the old version:
    - background blur is much lower
    - shadow blur is much lower
    - border is slightly stronger
    - inner highlight is sharper
    """

    x = S(x)
    y = S(y)
    width = S(width)
    height = S(height)
    radius = S(radius)

    # --------------------------------------------------------
    # Shadow
    # --------------------------------------------------------

    shadow = Image.new(
        "RGBA",
        (
            width + S(30),
            height + S(30),
        ),
        (
            0,
            0,
            0,
            0,
        ),
    )

    sd = ImageDraw.Draw(
        shadow
    )

    sd.rounded_rectangle(
        (
            S(15),
            S(17),
            width + S(15),
            height + S(17),
        ),
        radius=radius,
        fill=(
            0,
            0,
            0,
            55,
        ),
    )

    shadow = shadow.filter(
        ImageFilter.GaussianBlur(
            S(GLASS_SHADOW_BLUR)
        )
    )

    image.alpha_composite(
        shadow,
        (
            x - S(15),
            y - S(8),
        ),
    )

    # --------------------------------------------------------
    # Background region
    # --------------------------------------------------------

    region = image.crop(
        (
            x,
            y,
            x + width,
            y + height,
        )
    )

    # Much lower blur than the original.
    region = region.filter(
        ImageFilter.GaussianBlur(
            S(GLASS_BACKGROUND_BLUR)
        )
    )

    # --------------------------------------------------------
    # Glass surface
    # --------------------------------------------------------

    glass = Image.new(
        "RGBA",
        (
            width,
            height,
        ),
        (
            0,
            0,
            0,
            0,
        ),
    )

    glass.alpha_composite(
        region,
        (
            0,
            0,
        ),
    )

    overlay = Image.new(
        "RGBA",
        (
            width,
            height,
        ),
        fill,
    )

    glass.alpha_composite(
        overlay,
        (
            0,
            0,
        ),
    )

    # --------------------------------------------------------
    # Borders
    # --------------------------------------------------------

    gd = ImageDraw.Draw(
        glass
    )

    # Main border.
    gd.rounded_rectangle(
        (
            S(1),
            S(1),
            width - S(2),
            height - S(2),
        ),
        radius=radius,
        outline=GLASS_BORDER,
        width=S(2),
    )

    # Very subtle bright inner edge.
    gd.rounded_rectangle(
        (
            S(4),
            S(4),
            width - S(5),
            height - S(5),
        ),
        radius=max(
            1,
            radius - S(3),
        ),
        outline=(
            255,
            255,
            255,
            25,
        ),
        width=S(1),
    )

    # --------------------------------------------------------
    # Rounded mask
    # --------------------------------------------------------

    mask = Image.new(
        "L",
        (
            width,
            height,
        ),
        0,
    )

    md = ImageDraw.Draw(
        mask
    )

    md.rounded_rectangle(
        (
            0,
            0,
            width - 1,
            height - 1,
        ),
        radius=radius,
        fill=255,
    )

    glass.putalpha(
        Image.composite(
            glass.getchannel("A"),
            Image.new(
                "L",
                (
                    width,
                    height,
                ),
                0,
            ),
            mask,
        )
    )

    image.alpha_composite(
        glass,
        (
            x,
            y,
        ),
    )


# ============================================================
# HEADER
# ============================================================

def draw_header(
    image,
    profile,
):
    """
    Header glass panel containing:
      display name
      username
      biography
      verified badge
      Instagram logo
    """

    header_x = 400
    header_y = 105

    header_w = 690
    header_h = 205

    draw_glass_panel(
        image,
        header_x,
        header_y,
        header_w,
        header_h,
        radius=32,
        fill=(
            255,
            255,
            255,
            24,
        ),
    )

    draw = ImageDraw.Draw(
        image
    )

    display_name = (
        profile.get(
            "display_name",
            "",
        )
        or profile.get(
            "username",
            "Instagram",
        )
    )

    username = profile.get(
        "username",
        "",
    )

    biography = profile.get(
        "biography",
        "",
    )

    verified = profile.get(
        "verified",
        False,
    )

    # --------------------------------------------------------
    # Name
    # --------------------------------------------------------

    NAME_X = 430
    NAME_Y = 128

    name_font = fit_name_font(
        display_name,
        max_width=530,
    )

    draw.text(
        (
            S(NAME_X),
            S(NAME_Y),
        ),
        display_name,
        fill=WHITE,
        font=name_font,
    )

    # --------------------------------------------------------
    # Verified badge
    # --------------------------------------------------------

    if verified:

        left, top, right, bottom = (
            draw.textbbox(
                (
                    0,
                    0,
                ),
                display_name,
                font=name_font,
            )
        )

        name_width = (
            right - left
        ) / SCALE

        name_height = (
            bottom - top
        ) / SCALE

        badge = load_verified()

        badge_width = (
            badge.width / SCALE
        )

        badge_height = (
            badge.height / SCALE
        )

        # Put the badge immediately after the name.
        badge_x = (
            NAME_X
            + name_width
            + 8
        )

        # Proper vertical centering against the actual text bbox.
        text_center_y = (
            NAME_Y
            + (
                name_height / 2
            )
        )

        badge_y = (
            text_center_y
            - (
                badge_height / 2
            )
            + 12
        )

        draw_verified(
            image,
            badge_x,
            badge_y,
        )

    # --------------------------------------------------------
    # Username
    # --------------------------------------------------------

    draw.text(
        (
            S(NAME_X),
            S(193),
        ),
        f"@{username}",
        fill=LIGHT,
        font=USERNAME_FONT,
    )

    # --------------------------------------------------------
    # Biography
    # --------------------------------------------------------

    if biography:

        biography = textwrap.fill(
            biography,
            width=45,
        )

        lines = biography.splitlines()

        biography = "\n".join(
            lines[:2]
        )

        draw.multiline_text(
            (
                S(NAME_X),
                S(238),
            ),
            biography,
            fill=GRAY,
            font=BIO_FONT,
            spacing=S(5),
        )

    # --------------------------------------------------------
    # Instagram logo
    # --------------------------------------------------------

    draw_instagram_logo(
        image
    )


# ============================================================
# STAT GLASS CARDS
# ============================================================

CARD_WIDTH = 205
CARD_HEIGHT = 105
CARD_RADIUS = 28
CARD_GAP = 22

CARD_Y = 450


def draw_single_card(
    image,
    draw,
    x,
    title,
    value,
):
    """
    Draw one small sharp glass statistics card.
    """

    draw_glass_panel(
        image,
        x,
        CARD_Y,
        CARD_WIDTH,
        CARD_HEIGHT,
        radius=CARD_RADIUS,
        fill=(
            255,
            255,
            255,
            30,
        ),
    )

    value = format_number(
        value
    )

    # --------------------------------------------------------
    # Value
    # --------------------------------------------------------

    left, top, right, bottom = (
        draw.textbbox(
            (
                0,
                0,
            ),
            value,
            font=NUMBER_FONT,
        )
    )

    value_width = (
        right - left
    ) / SCALE

    draw.text(
        (
            S(
                x
                + (
                    CARD_WIDTH
                    - value_width
                ) / 2
            ),
            S(
                CARD_Y + 17
            ),
        ),
        value,
        fill=WHITE,
        font=NUMBER_FONT,
    )

    # --------------------------------------------------------
    # Label
    # --------------------------------------------------------

    left, top, right, bottom = (
        draw.textbbox(
            (
                0,
                0,
            ),
            title,
            font=LABEL_FONT,
        )
    )

    label_width = (
        right - left
    ) / SCALE

    draw.text(
        (
            S(
                x
                + (
                    CARD_WIDTH
                    - label_width
                ) / 2
            ),
            S(
                CARD_Y + 68
            ),
        ),
        title,
        fill=LIGHT,
        font=LABEL_FONT,
    )


# ============================================================
# STATS
# ============================================================

def draw_stats(
    image,
    profile,
):
    draw = ImageDraw.Draw(
        image
    )

    START_X = 430

    draw_single_card(
        image,
        draw,
        START_X,
        "Followers",
        profile.get(
            "followers",
            0,
        ),
    )

    draw_single_card(
        image,
        draw,
        START_X
        + CARD_WIDTH
        + CARD_GAP,
        "Following",
        profile.get(
            "following",
            0,
        ),
    )

    draw_single_card(
        image,
        draw,
        START_X
        + (
            CARD_WIDTH
            + CARD_GAP
        ) * 2,
        "Posts",
        profile.get(
            "posts",
            0,
        ),
    )


# ============================================================
# FINAL IMAGE SHARPENING
# ============================================================

def final_sharpen(
    image,
):
    """
    Final maximum-detail pass.

    Applied after the 8x -> 1x downsample so that text,
    borders and PFP edges become crisp at the actual
    output resolution.
    """

    image = image.filter(
        ImageFilter.UnsharpMask(
            radius=FINAL_SHARPEN_RADIUS,
            percent=FINAL_SHARPEN_PERCENT,
            threshold=FINAL_SHARPEN_THRESHOLD,
        )
    )

    return image


# ============================================================
# GENERATION
# ============================================================

def generate(
    profile,
):

    # --------------------------------------------------------
    # High-resolution canvas
    # --------------------------------------------------------

    image = create_background()

    # --------------------------------------------------------
    # Avatar
    # --------------------------------------------------------

    draw_avatar(
        image,
        profile.get(
            "profile_picture_path",
            profile.get(
                "profile_picture_url",
                "",
            ),
        ),
    )

    # --------------------------------------------------------
    # Header
    # --------------------------------------------------------

    draw_header(
        image,
        profile,
    )

    # --------------------------------------------------------
    # Statistics
    # --------------------------------------------------------

    draw_stats(
        image,
        profile,
    )

    # --------------------------------------------------------
    # Downsample
    # --------------------------------------------------------

    print(
        "🔎 Downsampling high-resolution render..."
    )

    image = image.resize(
        (
            WIDTH,
            HEIGHT,
        ),
        Image.Resampling.LANCZOS,
    )

    # --------------------------------------------------------
    # Maximum final sharpening
    # --------------------------------------------------------

    print(
        "✨ Applying final maximum sharpening..."
    )

    image = final_sharpen(
        image
    )

    # --------------------------------------------------------
    # Output
    # --------------------------------------------------------

    username = profile.get(
        "username",
        "profile",
    )

    output = os.path.join(
        OUTPUT_FOLDER,
        f"{username}_{uuid.uuid4().hex}.jpg",
    )

    image = image.convert(
        "RGB"
    )

    # Maximum JPEG quality available.
    image.save(
        output,
        quality=100,
        optimize=True,
        progressive=False,
        subsampling=0,
    )

    print(
        "✅ Card generated:",
        output,
    )

    return output


# ============================================================
# GENERATE FROM PROFILE
# ============================================================

def generate_from_profile(
    profile,
):
    return generate(
        profile
    )


# ============================================================
# CLEANUP GENERATED CARD
# ============================================================

def cleanup_generated(
    path_or_username,
):
    try:

        path = str(
            path_or_username
        )

        if not os.path.dirname(path):

            path = os.path.join(
                OUTPUT_FOLDER,
                f"{path}.jpg",
            )

        if os.path.exists(path):
            os.remove(path)

    except Exception as e:
        print(
            "Cleanup error:",
            e,
        )


# ============================================================
# CLEANUP AVATAR
# ============================================================

def cleanup_avatar(
    path,
):
    """
    Remove only checker-created avatar files
    within the generated folder.
    """

    try:

        if not path:
            return

        generated_root = os.path.abspath(
            OUTPUT_FOLDER
        )

        candidate = os.path.abspath(
            path
        )

        if (
            os.path.commonpath(
                [
                    generated_root,
                    candidate,
                ]
            )
            != generated_root
        ):
            return

        if (
            candidate.endswith(
                "_avatar.jpg"
            )
            and os.path.exists(
                candidate
            )
        ):
            os.remove(
                candidate
            )

    except Exception as e:
        print(
            "Avatar cleanup error:",
            e,
        )


# ============================================================
# SECTION: checker_playwright.py
# ============================================================

import json
import os
import re
import uuid
import html as html_lib

from io import BytesIO
from urllib.parse import urlparse

from PIL import Image

# from browser import browser   # (resolved in same namespace)


# ============================================================
# CONSTANTS
# ============================================================

INSTAGRAM_BASE_URL = "https://www.instagram.com"

BLOCKED_ROUTES = {
    "accounts",
    "explore",
    "direct",
    "reels",
    "reel",
    "stories",
    "about",
    "developer",
    "legal",
    "privacy",
    "terms",
    "web",
    "emails",
    "press",
    "challenge",
    "api",
}

LOGIN_URL_MARKERS = (
    "/accounts/login",
    "/accounts/scraping_warning",
    "/challenge/",
)

HOME_URLS = {
    "https://www.instagram.com",
    "https://instagram.com",
}

MAX_RETRIES = 3
AVATAR_TIMEOUT = 20000
NAVIGATION_TIMEOUT = 30000

MIN_AVATAR_SIZE = 180


# ============================================================
# GENERAL HELPERS
# ============================================================

def clean_username(username):

    if username is None:
        return ""

    return (
        str(username)
        .strip()
        .strip("/")
        .lstrip("@")
        .lower()
    )


def parse_number(value):

    if value is None:
        return 0

    value = (
        str(value)
        .replace(",", "")
        .replace(" ", "")
        .upper()
        .strip()
    )

    try:

        if value.endswith("K"):
            return int(float(value[:-1]) * 1_000)

        if value.endswith("M"):
            return int(float(value[:-1]) * 1_000_000)

        if value.endswith("B"):
            return int(float(value[:-1]) * 1_000_000_000)

        return int(float(value))

    except Exception:
        return 0


def is_page_crash_error(error):

    if not error:
        return False

    message = str(error).lower()

    crash_markers = (

        "target crashed",
        "page crashed",
        "target closed",
        "browser has been closed",
        "connection closed",
        "execution context was destroyed",
        "cannot find context",
        "page.content: target",
        "locator.inner_text: target",
        "frame was detached",

    )

    return any(
        marker in message
        for marker in crash_markers
    )


async def is_page_alive(page):

    if not page:
        return False

    try:

        closed = page.is_closed()

        if closed:
            return False

        _ = page.url

        return True

    except Exception:
        return False


async def safe_wait(page, milliseconds):

    if not await is_page_alive(page):
        return False

    try:

        await page.wait_for_timeout(milliseconds)

        return True

    except Exception:
        return False


async def safe_get_body(page, timeout=3000):

    if not await is_page_alive(page):
        return None, "PAGE_CRASHED"

    try:

        body_locator = page.locator("body")

        count = await body_locator.count()

        if count == 0:
            return "", None

        text = await body_locator.inner_text(
            timeout=timeout
        )

        return text or "", None

    except Exception as error:

        if is_page_crash_error(error):
            return None, "PAGE_CRASHED"

        print(
            f"⚠️ Body extraction failed: {error}"
        )

        return "", None


async def safe_get_html(page):

    if not await is_page_alive(page):
        return None, "PAGE_CRASHED"

    try:

        html = await page.content()

        return html or "", None

    except Exception as error:

        if is_page_crash_error(error):

            print(
                "⚠️ Page crashed while reading HTML."
            )

            return None, "PAGE_CRASHED"

        print(
            f"⚠️ HTML extraction failed: {error}"
        )

        return None, "ERROR"


async def safe_page_title(page):

    if not await is_page_alive(page):
        return None

    try:
        return await page.title()

    except Exception:
        return None


async def get_meta(
    page,
    selector,
    timeout=3000,
):

    if not await is_page_alive(page):
        return None

    try:

        locator = page.locator(selector).first

        return await locator.get_attribute(
            "content",
            timeout=timeout,
        )

    except Exception:
        return None


async def get_attribute(
    page,
    selector,
    attribute,
    timeout=3000,
):

    if not await is_page_alive(page):
        return None

    try:

        locator = page.locator(selector).first

        return await locator.get_attribute(
            attribute,
            timeout=timeout,
        )

    except Exception:
        return None


# ============================================================
# URL HELPERS
# ============================================================

def normalize_profile_url(url):

    if not url:
        return None

    try:

        url = str(url).strip().lower()

        url = (
            url
            .split("?", 1)[0]
            .split("#", 1)[0]
            .rstrip("/")
        )

        return url

    except Exception:
        return None


def is_homepage_url(url):

    normalized = normalize_profile_url(url)

    return normalized in HOME_URLS


def extract_username_from_url(url):

    if not url:
        return None

    try:

        parsed = urlparse(str(url).strip())

        hostname = (
            parsed.netloc
            .lower()
            .replace("www.", "")
        )

        if hostname != "instagram.com":
            return None

        path_parts = [

            part

            for part in parsed.path.split("/")

            if part

        ]

        if not path_parts:
            return None

        username = (
            path_parts[0]
            .strip()
            .lstrip("@")
            .lower()
        )

        if username in BLOCKED_ROUTES:
            return None

        return username

    except Exception:
        return None


def is_exact_profile_url(
    url,
    requested,
):

    actual = extract_username_from_url(url)

    return (
        bool(actual)
        and actual == clean_username(requested)
    )


# ============================================================
# USERNAME EXTRACTION
# ============================================================

def extract_username_from_title(title):

    if not title:
        return None

    try:

        match = re.search(
            r"@([A-Za-z0-9._]+)",
            str(title),
            re.I,
        )

        if match:
            return match.group(1).lower()

    except Exception:
        pass

    return None


def extract_username_from_og_title(og_title):

    if not og_title:
        return None

    try:

        match = re.search(
            r"\(@([A-Za-z0-9._]+)\)",
            str(og_title),
            re.I,
        )

        if match:
            return match.group(1).lower()

    except Exception:
        pass

    return None


def extract_display_name_from_og_title(og_title):

    if not og_title:
        return ""

    try:

        match = re.search(
            r"^(.*?)\s+\(@[A-Za-z0-9._]+\)",
            str(og_title),
            re.I,
        )

        if match:
            return match.group(1).strip()

    except Exception:
        pass

    return ""


# ============================================================
# IMAGE URL CLEANING
# ============================================================

def clean_image_url(image_url):

    if not image_url:
        return None

    try:

        image_url = str(image_url)

        image_url = html_lib.unescape(
            image_url
        )

        image_url = image_url.replace(
            "\\u0026",
            "&",
        )

        image_url = image_url.replace(
            "\\/",
            "/",
        )

        image_url = image_url.replace(
            '\\"',
            '"',
        )

        image_url = (
            image_url
            .strip()
            .strip('"')
            .strip("'")
        )

        if not image_url.startswith("http"):
            return None

        return image_url

    except Exception:
        return None


# ============================================================
# IMAGE URL SCORING
# ============================================================

def is_explicit_profile_pic_url(url):

    if not url:
        return False

    value = url.lower()

    profile_markers = (
        "hd_profile_pic",
        "profile_pic_url_hd",
        "hd_profile_pic_url_info",
        "profile_picture_url_hd",
        "profile_picture",
        "profile_pic_url",
        "profile_pic",
        "profile_image",
        "avatar_url",
        "t51.2885-19",
    )

    return any(
        marker in value
        for marker in profile_markers
    )


def image_url_score(url, source=""):

    if not url:
        return -100000

    value = url.lower()
    src = str(source or "").lower()

    score = 0

    if src == "internal-api-hd":
        score += 1200

    elif src == "html-profile-pic":
        score += 1000

    elif src == "embedded-json-profile-pic":
        score += 950

    elif src == "dom-avatar":
        score += 850

    elif src == "json-ld":
        score += 650

    elif src == "og-image":
        score += 500

    if "hd_profile_pic" in value:
        score += 350

    if "profile_pic_url_hd" in value:
        score += 350

    if "hd_profile_pic_url_info" in value:
        score += 320

    if "profile_picture_url_hd" in value:
        score += 320

    if "profile_picture" in value:
        score += 150

    if "profile_pic_url" in value:
        score += 150

    if "profile_pic" in value:
        score += 120

    if "t51.2885-19" in value:
        score += 250

    if "scontent" in value:
        score += 30

    # Penalize feed/post media path markers when not a profile picture
    if not is_explicit_profile_pic_url(value) and src not in (
        "internal-api-hd",
        "html-profile-pic",
        "embedded-json-profile-pic",
        "dom-avatar",
        "json-ld",
        "og-image",
    ):
        score -= 800

    dimension_scores = {

        "1080": 150,
        "720": 120,
        "640": 110,
        "480": 90,
        "320": 60,
        "240": 30,
        "180": 15,
        "150": -40,
        "100": -80,

    }

    for dimension, points in dimension_scores.items():

        patterns = (

            f"s{dimension}x{dimension}",
            f"{dimension}x{dimension}",
            f"_{dimension}_",

        )

        if any(
            pattern in value
            for pattern in patterns
        ):
            score += points

    tiny_markers = (

        "s100x100",
        "s150x150",
        "dst-jpg_s100x100",
        "dst-jpg_s150x150",

    )

    if any(
        marker in value
        for marker in tiny_markers
    ):
        score -= 120

    return score


# ============================================================
# IMAGE EXTRACTION FROM HTML
# ============================================================

def extract_image_urls_from_html(html):

    if not html:
        return []

    found = []

    def add(url):

        url = clean_image_url(url)

        if (
            url
            and url not in found
        ):
            found.append(url)

    patterns = [

        r'"profile_pic_url_hd"\s*:\s*"([^"]+)"',

        r'"profile_picture_url_hd"\s*:\s*"([^"]+)"',

        r'"profile_pic_url"\s*:\s*"([^"]+)"',

        r'"profile_picture_url"\s*:\s*"([^"]+)"',

        (
            r'"hd_profile_pic_url_info"\s*:\s*'
            r'\{.*?"url"\s*:\s*"([^"]+)"'
        ),

    ]

    for pattern in patterns:

        try:

            matches = re.findall(
                pattern,
                html,
                re.I | re.S,
            )

            for match in matches:
                add(match)

        except Exception:
            continue

    found.sort(
        key=lambda u: image_url_score(u, "html-profile-pic"),
        reverse=True,
    )

    return found


# ============================================================
# RECURSIVE JSON IMAGE EXTRACTION
# ============================================================

IMAGE_KEY_PRIORITY = {

    "hd_profile_pic_url_info": 300,
    "profile_pic_url_hd": 290,
    "profile_picture_url_hd": 290,
    "profile_pic_url": 180,
    "profile_picture_url": 180,
    "profile_pic": 120,
    "profile_image": 100,
    "profile_image_url": 100,
    "avatar_url": 80,

}


def extract_image_urls_from_json_object(data):

    found = []

    def add(url):

        url = clean_image_url(url)

        if (
            url
            and url not in found
        ):
            found.append(url)

    def walk(value):

        if isinstance(value, dict):

            for key, item in value.items():

                key_lower = str(key).lower()

                if (
                    key_lower
                    == "hd_profile_pic_url_info"
                    and isinstance(item, dict)
                ):

                    add(
                        item.get("url")
                    )

                elif (
                    key_lower in IMAGE_KEY_PRIORITY
                    and isinstance(item, str)
                ):

                    add(item)

                elif (
                    key_lower == "avatar"
                    and isinstance(item, dict)
                ):

                    add(
                        item.get("url")
                    )

            for item in value.values():
                walk(item)

        elif isinstance(value, list):

            for item in value:
                walk(item)

    try:
        walk(data)
    except Exception:
        pass

    found.sort(
        key=lambda u: image_url_score(u, "embedded-json-profile-pic"),
        reverse=True,
    )

    return found


# ============================================================
# JSON IMAGE EXTRACTION
# ============================================================

def extract_json_image_urls_from_html(html):

    if not html:
        return []

    candidates = []

    def add(url):

        url = clean_image_url(url)

        if (
            url
            and url not in candidates
        ):
            candidates.append(url)

    patterns = [

        r'"profile_pic_url_hd"\s*:\s*"([^"]+)"',

        r'"profile_picture_url_hd"\s*:\s*"([^"]+)"',

        r'"profile_pic_url"\s*:\s*"([^"]+)"',

        r'"profile_picture_url"\s*:\s*"([^"]+)"',

    ]

    for pattern in patterns:

        try:

            matches = re.findall(
                pattern,
                html,
                re.I | re.S,
            )

            for match in matches:
                add(match)

        except Exception:
            continue

    script_pattern = (
        r'<script[^>]*type=["\']application/json["\'][^>]*>'
        r'(.*?)</script>'
    )

    try:

        scripts = re.findall(
            script_pattern,
            html,
            re.I | re.S,
        )

        for script in scripts:

            try:

                data = json.loads(
                    html_lib.unescape(script)
                )

                urls = (
                    extract_image_urls_from_json_object(
                        data
                    )
                )

                for url in urls:
                    add(url)

            except Exception:
                continue

    except Exception:
        pass

    candidates.sort(
        key=lambda u: image_url_score(u, "embedded-json-profile-pic"),
        reverse=True,
    )

    return candidates


# ============================================================
# USER ID EXTRACTION
# ============================================================

def extract_user_id_from_html(html):

    if not html:
        return None

    patterns = [

        r'"profilePage_(\d+)"',
        r'profilePage_(\d+)',

        r'"user_id"\s*:\s*"(\d+)"',
        r'"user_id"\s*:\s*(\d+)',

        r'"id"\s*:\s*"(\d+)"\s*,\s*"username"',
        r'"id"\s*:\s*(\d+)\s*,\s*"username"',

        r'logging_page_id"\s*:\s*"profilePage_(\d+)',

        r'"pk"\s*:\s*"(\d+)"',

    ]

    for pattern in patterns:

        try:

            match = re.search(
                pattern,
                html,
                re.I,
            )

            if match:
                return match.group(1)

        except Exception:
            continue

    return None


# ============================================================
# INTERNAL HD API
# ============================================================

async def fetch_hd_profile_pic_from_api(
    page,
    user_id,
):

    if not user_id:
        return None

    if not await is_page_alive(page):
        return None

    url = (
        f"https://i.instagram.com/api/v1/users/"
        f"{user_id}/info/"
    )

    headers = {

        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 "
            "(KHTML, like Gecko) "
            "Chrome/137.0.0.0 Safari/537.36"
        ),

        "X-IG-App-ID": "936619743392459",

        "Accept": "*/*",

        "Accept-Language": "en-US,en;q=0.9",

        "Origin": "https://www.instagram.com",

        "Referer": "https://www.instagram.com/",

    }

    try:

        response = await page.request.get(
            url,
            timeout=AVATAR_TIMEOUT,
            headers=headers,
        )

        if not response.ok:

            print(
                f"⚠️ HD API status: "
                f"{response.status}"
            )

            return None

        data = await response.json()

        user = (
            data.get("user")
            or {}
        )

        hd_info = (
            user.get(
                "hd_profile_pic_url_info"
            )
            or {}
        )

        hd_url = hd_info.get("url")

        if hd_url:

            hd_url = clean_image_url(
                hd_url
            )

            if hd_url:

                print(
                    "✅ HD API image found"
                )

                return hd_url

        for key in (

            "profile_pic_url_hd",
            "profile_picture_url_hd",
            "profile_pic_url",

        ):

            value = user.get(key)

            if value:

                value = clean_image_url(value)

                if value:

                    print(
                        f"✅ Avatar found via API: "
                        f"{key}"
                    )

                    return value

    except Exception as error:

        print(
            f"⚠️ HD API request failed: "
            f"{error}"
        )

    return None


# ============================================================
# JSON-LD
# ============================================================

async def extract_jsonld(page):

    username = None
    image = None
    display_name = ""
    biography = ""

    if not await is_page_alive(page):

        return (
            username,
            image,
            display_name,
            biography,
        )

    try:

        scripts = await page.locator(
            'script[type="application/ld+json"]'
        ).all_inner_texts()

    except Exception:

        return (
            username,
            image,
            display_name,
            biography,
        )

    for script_text in scripts:

        try:
            data = json.loads(script_text)
        except Exception:
            continue

        objects = (
            data
            if isinstance(data, list)
            else [data]
        )

        for item in objects:

            if not isinstance(item, dict):
                continue

            for candidate in (

                item.get("alternateName"),
                item.get("url"),

            ):

                if not isinstance(
                    candidate,
                    str,
                ):
                    continue

                match = re.search(
                    r"@([A-Za-z0-9._]+)",
                    candidate,
                    re.I,
                )

                if match:

                    username = (
                        match.group(1)
                        .lower()
                    )

                    break

            candidate_image = item.get("image")

            if isinstance(
                candidate_image,
                str,
            ):

                image = candidate_image

            elif isinstance(
                candidate_image,
                dict,
            ):

                image = candidate_image.get(
                    "url"
                )

            if item.get("name"):

                display_name = str(
                    item["name"]
                ).strip()

            if item.get("description"):

                biography = str(
                    item["description"]
                ).strip()

    return (
        username,
        image,
        display_name,
        biography,
    )


# ============================================================
# DOM IMAGE EXTRACTION
# ============================================================

async def extract_image_urls_from_dom(page):

    if not await is_page_alive(page):
        return []

    found = []

    def add(url):

        url = clean_image_url(url)

        if (
            url
            and url not in found
        ):
            found.append(url)

    # Strictly target profile picture elements in the DOM—never scan 'main img' or all 'img'
    # because those contain feed posts and grid thumbnails.
    selectors = [

        'header img[alt*="profile picture" i]',
        'header img[alt*="profile photo" i]',
        'img[alt*="profile picture" i]',
        'img[alt*="profile photo" i]',
        'header canvas + img',
        'header img',

    ]

    for selector in selectors:

        if not await is_page_alive(page):
            break

        try:

            locator = page.locator(selector)

            count = await locator.count()

            # Only inspect the first few header elements (avoids highlight covers/posts)
            count = min(count, 4)

            for index in range(count):

                try:

                    element = locator.nth(index)

                    alt_text = (
                        await element.get_attribute(
                            "alt",
                            timeout=1500,
                        )
                        or ""
                    ).lower()

                    if (
                        selector == "header img"
                        and "profile picture" not in alt_text
                        and "profile photo" not in alt_text
                    ):
                        continue

                    src = await element.get_attribute(
                        "src",
                        timeout=2000,
                    )

                    if src:
                        add(src)

                    srcset = await element.get_attribute(
                        "srcset",
                        timeout=2000,
                    )

                    if srcset:

                        for part in srcset.split(","):

                            url = (
                                part.strip()
                                .split(" ")[0]
                            )

                            add(url)

                except Exception:
                    continue

        except Exception:
            continue

    found.sort(
        key=lambda u: image_url_score(u, "dom-avatar"),
        reverse=True,
    )

    return found


# ============================================================
# PROFILE IMAGE DISCOVERY
# ============================================================

async def find_profile_image_candidates(
    page,
    html=None,
):

    candidates = []
    candidate_sources = {}

    def add(
        url,
        source="unknown",
    ):

        url = clean_image_url(url)

        if not url:
            return

        if url not in candidate_sources:

            candidates.append(url)
            candidate_sources[url] = source

            print(
                f"🖼️ Avatar candidate "
                f"[{source}] "
                f"score={image_url_score(url, source)}"
            )

        else:
            existing_src = candidate_sources[url]
            if image_url_score(url, source) > image_url_score(url, existing_src):
                candidate_sources[url] = source

    # --------------------------------------------------------
    # 1. Internal API
    # --------------------------------------------------------

    if html:

        user_id = (
            extract_user_id_from_html(html)
        )

        if user_id:

            print(
                f"🔍 User ID found: {user_id}"
            )

            hd_url = (
                await fetch_hd_profile_pic_from_api(
                    page,
                    user_id,
                )
            )

            if hd_url:
                add(
                    hd_url,
                    "internal-api-hd",
                )

    # --------------------------------------------------------
    # 2. HTML (explicit profile_pic keys only)
    # --------------------------------------------------------

    if html:

        for url in extract_image_urls_from_html(html):

            add(
                url,
                "html-profile-pic",
            )

    # --------------------------------------------------------
    # 3. JSON (explicit profile_pic keys only)
    # --------------------------------------------------------

    if html:

        for url in extract_json_image_urls_from_html(html):

            add(
                url,
                "embedded-json-profile-pic",
            )

    # --------------------------------------------------------
    # 4. DOM (explicit profile picture img in header)
    # --------------------------------------------------------

    try:

        dom_images = (
            await extract_image_urls_from_dom(page)
        )

        for url in dom_images:

            add(
                url,
                "dom-avatar",
            )

    except Exception:
        pass

    # --------------------------------------------------------
    # 5. JSON-LD (fallback only if no dedicated profile pic found)
    # --------------------------------------------------------

    if not candidates:

        try:

            (
                _,
                jsonld_image,
                _,
                _,
            ) = await extract_jsonld(page)

            if jsonld_image:

                add(
                    jsonld_image,
                    "json-ld",
                )

        except Exception:
            pass

    # --------------------------------------------------------
    # 6. OpenGraph (fallback only if no dedicated profile pic found)
    # --------------------------------------------------------

    if not candidates:

        try:

            og_image = await get_meta(
                page,
                'meta[property="og:image"]',
            )

            if og_image:

                add(
                    og_image,
                    "og-image",
                )

        except Exception:
            pass

    candidates.sort(
        key=lambda u: image_url_score(u, candidate_sources.get(u, "")),
        reverse=True,
    )

    print(
        f"🖼️ Total unique avatar candidates: "
        f"{len(candidates)}"
    )

    return candidates


# ============================================================
# AVATAR ANALYSIS
# ============================================================

def get_image_dimensions(image_bytes):

    try:

        image = Image.open(
            BytesIO(image_bytes)
        )

        image.load()

        return image.size

    except Exception:
        return None


def avatar_quality_score(
    image_bytes,
    url,
):

    dimensions = get_image_dimensions(
        image_bytes
    )

    if not dimensions:
        return -100000, None

    width, height = dimensions

    smallest_side = min(
        width,
        height,
    )

    score = smallest_side * 10

    score += image_url_score(url)

    aspect_difference = abs(
        width - height
    )

    # Strongly penalize non-square images (Instagram avatars are always 1:1 square)
    if aspect_difference > 10:
        score -= 100000
    else:
        score -= aspect_difference

    if smallest_side >= 1000:
        score += 5000

    elif smallest_side >= 720:
        score += 4000

    elif smallest_side >= 640:
        score += 3500

    elif smallest_side >= 480:
        score += 2500

    elif smallest_side >= 320:
        score += 2000

    elif smallest_side >= 150:
        score += 1000

    elif smallest_side < 100:
        score -= 5000

    return score, dimensions


# ============================================================
# SAVE AVATAR BYTES
# ============================================================

def _save_avatar_bytes(
    avatar_bytes,
    avatar_path,
):

    image = Image.open(
        BytesIO(avatar_bytes)
    )

    image.load()

    original_size = image.size

    if image.mode not in (
        "RGB",
        "RGBA",
    ):

        if "A" in image.getbands():

            image = image.convert(
                "RGBA"
            )

        else:

            image = image.convert(
                "RGB"
            )

    if image.mode == "RGBA":

        background = Image.new(
            "RGB",
            image.size,
            (255, 255, 255),
        )

        background.paste(
            image,
            mask=image.getchannel("A"),
        )

        image = background

    image.save(
        avatar_path,
        "JPEG",
        quality=100,
        subsampling=0,
        optimize=False,
        progressive=False,
    )

    return original_size


# ============================================================
# DOWNLOAD + SELECT BEST AVATAR
# ============================================================

async def save_avatar(
    page,
    username,
    image_urls,
):

    if not image_urls:
        return None

    if isinstance(image_urls, str):

        image_urls = [
            image_urls
        ]

    try:

        os.makedirs(
            "generated",
            exist_ok=True,
        )

        headers = {

            "User-Agent": (
                "Mozilla/5.0 "
                "(Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 "
                "(KHTML, like Gecko) "
                "Chrome/137.0.0.0 Safari/537.36"
            ),

            "Referer": (
                "https://www.instagram.com/"
            ),

            "Accept": (
                "image/avif,"
                "image/webp,"
                "image/apng,"
                "image/svg+xml,"
                "image/*,"
                "*/*;q=0.8"
            ),

        }

        best_bytes = None
        best_url = None
        best_score = -100000
        best_dimensions = None

        max_candidates = min(
            len(image_urls),
            20,
        )

        for index, image_url in enumerate(
            image_urls[:max_candidates]
        ):

            image_url = clean_image_url(
                image_url
            )

            if not image_url:
                continue

            print(
                f"🖼️ Downloading avatar "
                f"{index + 1}/{max_candidates}"
            )

            try:

                response = (
                    await page.request.get(
                        image_url,
                        timeout=AVATAR_TIMEOUT,
                        headers=headers,
                    )
                )

                if not response.ok:

                    print(
                        f"⚠️ Avatar HTTP status: "
                        f"{response.status}"
                    )

                    continue

                avatar_bytes = (
                    await response.body()
                )

                if not avatar_bytes:
                    continue

                quality_score, dimensions = (
                    avatar_quality_score(
                        avatar_bytes,
                        image_url,
                    )
                )

                if not dimensions:
                    continue

                width, height = dimensions

                print(
                    f"📐 Resolution: "
                    f"{width}x{height}"
                )

                if quality_score > best_score:

                    best_score = quality_score
                    best_bytes = avatar_bytes
                    best_url = image_url
                    best_dimensions = dimensions

                    print(
                        "🏆 New best avatar."
                    )

            except Exception as error:

                print(
                    f"⚠️ Avatar request failed: "
                    f"{error}"
                )

                continue

        if not best_bytes:

            print(
                "❌ No valid avatar downloaded."
            )

            return None

        width, height = best_dimensions

        print("=" * 60)
        print("🏆 BEST AVATAR SELECTED")
        print(f"Resolution: {width}x{height}")
        print(f"Score: {best_score}")
        print("=" * 60)

        avatar_path = (
            f"generated/"
            f"{username}_"
            f"{uuid.uuid4().hex}_"
            f"avatar.jpg"
        )

        original_size = _save_avatar_bytes(
            best_bytes,
            avatar_path,
        )

        print(
            f"✅ Avatar saved: {avatar_path}"
        )

        if min(original_size) < MIN_AVATAR_SIZE:

            print(
                f"⚠️ Avatar below "
                f"{MIN_AVATAR_SIZE}px"
            )

        return avatar_path

    except Exception as error:

        print(
            f"⚠️ Avatar save failed "
            f"for @{username}: {error}"
        )

        return None


# ============================================================
# STATS
# ============================================================

def extract_stats(description):

    if not description:
        return None

    patterns = [

        re.compile(
            r"([\d.,]+(?:[KMB])?)\s+Followers?,\s*"
            r"([\d.,]+(?:[KMB])?)\s+Following?,\s*"
            r"([\d.,]+(?:[KMB])?)\s+Posts?",
            re.I,
        ),

        re.compile(
            r"([\d.,]+(?:[KMB])?)\s+Followers?.*?"
            r"([\d.,]+(?:[KMB])?)\s+Following?.*?"
            r"([\d.,]+(?:[KMB])?)\s+Posts?",
            re.I,
        ),

    ]

    for pattern in patterns:

        try:

            match = pattern.search(
                description
            )

            if match:

                return {

                    "followers": parse_number(
                        match.group(1)
                    ),

                    "following": parse_number(
                        match.group(2)
                    ),

                    "posts": parse_number(
                        match.group(3)
                    ),

                }

        except Exception:
            continue

    return None


# ============================================================
# PAGE AVAILABILITY
# ============================================================

def is_unavailable_page(

    body="",
    title="",
    og_title="",
    og_description="",
    current_url="",
    status=None,

):

    combined = " ".join([

        (body or "").lower(),
        (title or "").lower(),
        (og_title or "").lower(),
        (og_description or "").lower(),

    ])

    strong_markers = [

        "profile isn't available",
        "profile is not available",
        "this profile isn't available",
        "sorry, this page isn't available",
        "this page isn't available",
        "the link you followed may be broken",
        "the link you followed may have been removed",
        "page isn't available",
        "page not found",
        "this page could not be found",
        "the page could not be found",
        "we couldn't find this page",
        "we couldn't find this user",
        "user not found",
        "profile not found",
        "account not found",
        "this account has been disabled",
        "account has been disabled",
        "account disabled",

    ]

    for marker in strong_markers:

        if marker in combined:

            print(
                f"🚫 Unavailable marker: {marker}"
            )

            return True

    if status in (
        404,
        410,
    ):

        print(
            f"🚫 HTTP {status}"
        )

        return True

    url_lower = (
        current_url or ""
    ).lower()

    for marker in (

        "/404",
        "/error",
        "/notfound",

    ):

        if marker in url_lower:

            return True

    return False


# ============================================================
# LOGIN DETECTION
# ============================================================

def is_login_or_challenge_url(url):

    if not url:
        return False

    url_lower = url.lower()

    return any(

        marker in url_lower

        for marker in LOGIN_URL_MARKERS

    )


async def detect_login_page(
    page,
    body,
    current_url,
):

    if is_login_or_challenge_url(
        current_url
    ):
        return True

    body_lower = (
        body or ""
    ).lower()

    markers = [

        "log in to instagram",
        "log into instagram",
        "you must log in",
        "please log in to continue",
        "log in to continue",
        "login to instagram",

    ]

    if any(
        marker in body_lower
        for marker in markers
    ):
        return True

    if not await is_page_alive(page):
        return False

    try:

        password_count = (
            await page.locator(
                'input[type="password"]'
            ).count()
        )

        username_count = (
            await page.locator(
                'input[name="username"]'
            ).count()
        )

        if (
            password_count > 0
            and username_count > 0
        ):
            return True

    except Exception:
        pass

    return False


# ============================================================
# PROFILE OBJECT
# ============================================================

def create_empty_profile():

    return {

        "display_name": "",
        "username": "",
        "biography": "",
        "followers": 0,
        "following": 0,
        "posts": 0,
        "verified": False,
        "profile_picture_url": "",
        "profile_picture_path": None,

    }


# ============================================================
# VERIFIED DETECTION
# ============================================================

async def detect_verified(page):

    if not await is_page_alive(page):
        return False

    selectors = [

        'svg[aria-label="Verified"]',
        'svg[aria-label="Verified account"]',
        'svg[aria-label="Verified badge"]',

    ]

    for selector in selectors:

        try:

            if (
                await page.locator(
                    selector
                ).count()
                > 0
            ):
                return True

        except Exception:
            continue

    return False


# ============================================================
# MAIN CHECKER
# ============================================================

async def _check_with_page(

    page,
    username,
    include_profile=True,

):

    requested = clean_username(
        username
    )

    if not requested:

        return {
            "state": "ERROR"
        }

    requested_url = (
        f"{INSTAGRAM_BASE_URL}/"
        f"{requested}/"
    )

    print("=" * 70)
    print(
        f"🌐 Opening Instagram profile: "
        f"@{requested}"
    )
    print("=" * 70)

    response = None

    # ========================================================
    # NAVIGATION
    # ========================================================

    try:

        response = await page.goto(

            requested_url,

            wait_until="commit",

            timeout=NAVIGATION_TIMEOUT,

        )

        print(
            "✅ Navigation committed."
        )

    except Exception as error:

        print(
            f"⚠️ Navigation error: {error}"
        )

        if is_page_crash_error(error):

            return {
                "state": "RETRY"
            }

    # ========================================================
    # WAIT ONLY IF PAGE STILL ALIVE
    # ========================================================

    if not await is_page_alive(page):

        print(
            "⚠️ Page died immediately "
            "after navigation."
        )

        return {
            "state": "RETRY"
        }

    await safe_wait(
        page,
        1200,
    )

    if not await is_page_alive(page):

        print(
            "⚠️ Page crashed during initial wait."
        )

        return {
            "state": "RETRY"
        }

    # ========================================================
    # STATUS
    # ========================================================

    status = None

    if response:

        try:

            status = response.status

            print(
                f"HTTP status: {status}"
            )

        except Exception:
            pass

    # ========================================================
    # CURRENT URL
    # ========================================================

    try:
        current_url = page.url or ""
    except Exception:

        return {
            "state": "RETRY"
        }

    current_url = current_url.lower()

    print(
        f"Current URL: {current_url}"
    )

    url_username = (
        extract_username_from_url(
            current_url
        )
    )

    print(
        f"URL username: "
        f"{url_username or ''}"
    )

    # ========================================================
    # BODY - SAFE VERSION
    # ========================================================

    body, body_state = await safe_get_body(
        page,
        timeout=3000,
    )

    if body_state == "PAGE_CRASHED":

        print(
            "⚠️ PAGE CRASHED while reading body."
        )

        return {
            "state": "RETRY"
        }

    body = body or ""

    # ========================================================
    # LOGIN CHECK
    # ========================================================

    if await detect_login_page(

        page,
        body,
        current_url,

    ):

        print(
            f"⚠️ LOGIN_REQUIRED: "
            f"@{requested}"
        )

        return {
            "state": "LOGIN_REQUIRED"
        }

    # ========================================================
    # HOMEPAGE CHECK
    # ========================================================

    if is_homepage_url(current_url):

        print(
            "⚠️ Instagram redirected "
            "to homepage."
        )

        return {
            "state": "RETRY"
        }

    # ========================================================
    # WRONG PROFILE
    # ========================================================

    if (
        url_username
        and url_username != requested
    ):

        print(
            f"⚠️ Wrong profile: "
            f"requested @{requested}, "
            f"got @{url_username}"
        )

        return {
            "state": "RETRY"
        }

    # ========================================================
    # SAFE METADATA
    # ========================================================

    if not await is_page_alive(page):

        return {
            "state": "RETRY"
        }

    og_title = await get_meta(

        page,
        'meta[property="og:title"]',

    )

    og_description = await get_meta(

        page,
        'meta[property="og:description"]',

    )

    og_image = await get_meta(

        page,
        'meta[property="og:image"]',

    )

    og_url = await get_meta(

        page,
        'meta[property="og:url"]',

    )

    canonical_url = await get_attribute(

        page,
        'link[rel="canonical"]',
        "href",

    )

    page_title = await safe_page_title(
        page
    )

    print(
        f"PAGE TITLE: {page_title}"
    )

    print(
        f"OG TITLE: {og_title}"
    )

    print(
        f"OG DESCRIPTION: {og_description}"
    )

    print(
        f"OG IMAGE: "
        f"{'FOUND' if og_image else 'NOT FOUND'}"
    )

    # ========================================================
    # UNAVAILABLE CHECK
    # ========================================================

    if is_unavailable_page(

        body=body,
        title=page_title,
        og_title=og_title,
        og_description=og_description,
        current_url=current_url,
        status=status,

    ):

        return {
            "state": "PAGE_NOT_AVAILABLE"
        }

    # ========================================================
    # HTML - SAFE VERSION
    # ========================================================

    html, html_state = await safe_get_html(
        page
    )

    if html_state == "PAGE_CRASHED":

        print(
            "⚠️ Page crashed while extracting HTML."
        )

        return {
            "state": "RETRY"
        }

    if html_state == "ERROR":

        return {
            "state": "RETRY"
        }

    if not html:

        print(
            "⚠️ Empty HTML received."
        )

        return {
            "state": "RETRY"
        }

    # ========================================================
    # JSON-LD
    # ========================================================

    (

        jsonld_username,
        jsonld_image,
        jsonld_display_name,
        jsonld_biography,

    ) = await extract_jsonld(
        page
    )

    # ========================================================
    # TITLE USERNAME
    # ========================================================

    title_username = (

        extract_username_from_og_title(
            og_title
        )

        or

        extract_username_from_title(
            og_title
        )

    )

    page_title_username = (
        extract_username_from_title(
            page_title
        )
    )

    # ========================================================
    # PROFILE OBJECT
    # ========================================================

    profile = create_empty_profile()

    og_display_name = (
        extract_display_name_from_og_title(
            og_title
        )
    )

    if og_display_name:

        profile[
            "display_name"
        ] = og_display_name

    if title_username:

        profile[
            "username"
        ] = title_username

    if jsonld_display_name:

        profile[
            "display_name"
        ] = jsonld_display_name

    if jsonld_username:

        profile[
            "username"
        ] = jsonld_username

    if jsonld_biography:

        profile[
            "biography"
        ] = jsonld_biography

    # ========================================================
    # STATS
    # ========================================================

    stats = extract_stats(
        og_description
    )

    if stats:

        profile[
            "followers"
        ] = stats["followers"]

        profile[
            "following"
        ] = stats["following"]

        profile[
            "posts"
        ] = stats["posts"]

        print(
            f"📊 Stats: "
            f"{stats['followers']} followers, "
            f"{stats['following']} following, "
            f"{stats['posts']} posts"
        )

    # ========================================================
    # BIOGRAPHY
    # ========================================================

    if og_description:

        generic_markers = [

            "see instagram photos and videos",
            "see instagram photos and videos from",
            "photos and videos from",

        ]

        clean_description = (
            og_description.strip()
        )

        if not any(

            marker in clean_description.lower()

            for marker in generic_markers

        ):

            profile[
                "biography"
            ] = clean_description

    # ========================================================
    # IDENTITY SIGNALS
    # ========================================================

    detected_username = clean_username(
        profile.get("username")
    )

    username_match = (
        detected_username == requested
    )

    title_match = (
        clean_username(title_username)
        == requested
    )

    page_title_match = (
        clean_username(page_title_username)
        == requested
    )

    jsonld_match = (
        clean_username(jsonld_username)
        == requested
    )

    url_identity_match = (
        url_username == requested
    )

    profile_url_match = False

    for candidate_url in (

        og_url,
        canonical_url,

    ):

        if is_exact_profile_url(

            candidate_url,
            requested,

        ):

            profile_url_match = True
            break

    identity_signals = [

        username_match,
        title_match,
        page_title_match,
        jsonld_match,
        profile_url_match,
        url_identity_match,

    ]

    identity_signal_count = sum(

        bool(signal)

        for signal in identity_signals

    )

    display_name_found = bool(
        profile.get("display_name")
    )

    stats_found = (
        stats is not None
    )

    biography_found = bool(
        profile.get("biography")
    )

    image_found = bool(
        og_image
        or jsonld_image
    )

    profile_data_signal_count = sum(

        bool(signal)

        for signal in [

            stats_found,
            display_name_found,
            biography_found,
            image_found,

        ]

    )

    print("-" * 70)

    print(
        f"Requested username : {requested}"
    )

    print(
        f"Detected username  : {detected_username}"
    )

    print(
        f"URL username       : "
        f"{url_username or ''}"
    )

    print(
        f"Identity signals   : "
        f"{identity_signal_count}"
    )

    print(
        f"Profile signals    : "
        f"{profile_data_signal_count}"
    )

    print("-" * 70)

    # ========================================================
    # PROFILE EXISTENCE DECISION
    # ========================================================

    profile_exists = False

    if (
        identity_signal_count >= 1
        and profile_data_signal_count >= 1
    ):

        profile_exists = True

    elif identity_signal_count >= 2:

        profile_exists = True

    elif (

        url_identity_match

        and (

            stats_found
            or display_name_found
            or biography_found
            or image_found

        )

    ):

        profile_exists = True

    # ========================================================
    # EXTRA FALLBACK
    #
    # If URL is exactly correct and Instagram loaded a real
    # HTML page, don't reject too aggressively.
    # ========================================================

    if (

        not profile_exists
        and url_identity_match
        and len(html) > 1000
        and status not in (404, 410)

    ):

        instagram_markers = (

            "instagram",
            "profile",
            "username",

        )

        html_lower = html.lower()

        if any(
            marker in html_lower
            for marker in instagram_markers
        ):

            print(
                "⚠️ Using URL + HTML fallback "
                "profile detection."
            )

            profile_exists = True

    # ========================================================
    # PROFILE FOUND
    # ========================================================

    if profile_exists:

        if not profile.get("username"):

            profile[
                "username"
            ] = requested

        # ----------------------------------------------------
        # PROFILE IMAGE
        # ----------------------------------------------------

        if include_profile:

            if await is_page_alive(page):

                print(
                    "🖼️ Searching for highest-quality "
                    "profile image..."
                )

                try:

                    image_candidates = (
                        await find_profile_image_candidates(
                            page,
                            html,
                        )
                    )

                except Exception as error:

                    print(
                        f"⚠️ Image discovery failed: "
                        f"{error}"
                    )

                    image_candidates = []

                if image_candidates:

                    image_url = (
                        image_candidates[0]
                    )

                    profile[
                        "profile_picture_url"
                    ] = image_url

                    avatar_path = (
                        await save_avatar(

                            page,
                            requested,
                            image_candidates,

                        )
                    )

                    profile[
                        "profile_picture_path"
                    ] = avatar_path

                elif og_image:

                    profile[
                        "profile_picture_url"
                    ] = og_image

        # ----------------------------------------------------
        # VERIFIED
        # ----------------------------------------------------

        profile[
            "verified"
        ] = await detect_verified(page)

        print(
            f"✅ PROFILE_EXISTS: "
            f"@{requested}"
        )

        return {

            "state": "PROFILE_EXISTS",

            "profile": profile,

        }

    # ========================================================
    # FINAL UNAVAILABLE CHECK
    # ========================================================

    if is_unavailable_page(

        body=body,
        title=page_title,
        og_title=og_title,
        og_description=og_description,
        current_url=current_url,
        status=status,

    ):

        print(
            f"❌ PAGE_NOT_AVAILABLE: "
            f"@{requested}"
        )

        return {

            "state": "PAGE_NOT_AVAILABLE"

        }

    # ========================================================
    # IMPORTANT
    #
    # Don't call unknown profiles "not available".
    # Browser/session failures should retry.
    # ========================================================

    print(
        f"⚠️ Could not confidently verify "
        f"@{requested}"
    )

    return {
        "state": "RETRY"
    }


# ============================================================
# PUBLIC CHECKER
# ============================================================


async def check_username(
    username: str,
    include_profile=True,
):
    """
    Public API used by commands/user.py and the monitor loop.

    Uses the public no-cookie fetcher (ig_fetcher / s.py strategy):
    intercepts Instagram web_profile_info XHR or falls back to og: meta tags.
    No login / sessionid required.
    """
    from ig_fetcher import fetch_profile, normalize_username

    username = normalize_username(username)
    if not username:
        return {"state": "ERROR"}

    try:
        # Run the sync Playwright engine off the event loop
        profile = await asyncio.to_thread(
            fetch_profile,
            username,
            False,  # no cache for monitoring — always fresh
        )
    except Exception as error:
        print(f"[check_username] exception for @{username}: {error}")
        return {"state": "ERROR"}

    if profile is None:
        # Account does not exist / page not available / gated
        print(f"❌ PAGE_NOT_AVAILABLE: @{username}")
        return {"state": "PAGE_NOT_AVAILABLE"}

    # Success — map to the shape the rest of the bot expects
    result_profile = {
        "username": profile.get("username") or username,
        "display_name": profile.get("display_name") or profile.get("full_name") or username,
        "biography": profile.get("biography") or profile.get("bio") or "",
        "followers": profile.get("followers", 0),
        "following": profile.get("following", 0),
        "posts": profile.get("posts", 0),
        "verified": bool(profile.get("verified")),
        "private": bool(profile.get("private")),
        "profile_picture_url": profile.get("profile_picture_url") or profile.get("profile_pic") or "",
        "profile_picture_path": None,  # card generator can download from URL
        "user_id": profile.get("user_id"),
    }

    print(f"✅ PROFILE_EXISTS: @{username}  followers={result_profile['followers']}")

    if not include_profile:
        return {"state": "PROFILE_EXISTS", "profile": None}

    return {
        "state": "PROFILE_EXISTS",
        "profile": result_profile,
    }


# Optional aliases kept for any internal references
check = check_username
check_profile = check_username


# SECTION: monitor.py
# ============================================================

import asyncio
import os
from datetime import datetime

# from card_generator import (   # (resolved in same namespace)
#     cleanup_avatar,   # (resolved in same namespace)
#     cleanup_generated,   # (resolved in same namespace)
#     format_number,   # (resolved in same namespace)
#     generate_from_profile,   # (resolved in same namespace)
# )   # (resolved in same namespace)
# from checker_playwright import check_username   # (resolved in same namespace)
# from config import CHECK_INTERVAL, STATE_CONFIRMATION_COUNT   # (resolved in same namespace)
# from database import (   # (resolved in same namespace)
#     complete_task,   # (resolved in same namespace)
#     get_active_tasks,   # (resolved in same namespace)
#     record_check,   # (resolved in same namespace)
# )   # (resolved in same namespace)


# ============================================================
# Runtime task state
# ============================================================

# Keys are persistent monitoring task IDs, not usernames.
# This allows different users to monitor the same username
# independently.
running_tasks = {}
monitor_stats = {}


# ============================================================
# Time helpers
# ============================================================

def format_elapsed(started_at, finished_at=None):
    if not started_at:
        return "0s"

    finished_at = finished_at or datetime.now()

    seconds = max(
        0,
        int(
            (
                finished_at - started_at
            ).total_seconds()
        ),
    )

    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)

    parts = []

    if days:
        parts.append(f"{days}d")

    if hours:
        parts.append(f"{hours}h")

    if minutes:
        parts.append(f"{minutes}m")

    if seconds or not parts:
        parts.append(f"{seconds}s")

    return " ".join(parts)


# ============================================================
# Task management
# ============================================================

def start_monitor_task(task_record, bot):
    task_id = task_record["id"]

    existing = running_tasks.get(task_id)

    if existing is not None and not existing.done():
        return existing

    task = asyncio.create_task(
        monitor_account(
            task_record,
            bot,
        ),
        name=f"monitor-{task_id}",
    )

    running_tasks[task_id] = task

    return task


async def resume_active_monitors(bot):
    records = await asyncio.to_thread(
        get_active_tasks,
    )

    for record in records:
        start_monitor_task(
            record,
            bot,
        )

    return len(records)


async def shutdown_monitors():
    tasks = [
        task
        for task in running_tasks.values()
        if task is not None and not task.done()
    ]

    for task in tasks:
        task.cancel()

    if tasks:
        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )


async def _restart_after_failure(
    task_id,
    bot,
):
    try:
        await asyncio.sleep(
            CHECK_INTERVAL,
        )

        records = await asyncio.to_thread(
            get_active_tasks,
        )

        for record in records:
            if record["id"] == task_id:
                start_monitor_task(
                    record,
                    bot,
                )
                return

    except asyncio.CancelledError:
        raise

    except Exception as error:
        print(
            f"Failed to restart monitor "
            f"task {task_id}: {error}"
        )


# ============================================================
# Ban alert
# ============================================================

async def _send_ban_alert(
    bot,
    task_record,
    elapsed,
):
    username = task_record["username"]

    ban_image = os.path.join(
        "assets",
        "ban.png",
    )

    caption = (
        f"🚨 @{username} has been banned/suspended.\n\n"
        f"⏱️ Monitoring time: {elapsed}\n\n"
        "🛑 Ban monitoring stopped."
    )

    try:
        if os.path.exists(ban_image):
            with open(
                ban_image,
                "rb",
            ) as photo:
                await bot.send_photo(
                    chat_id=task_record["chat_id"],
                    photo=photo,
                    caption=caption,
                )
        else:
            await bot.send_message(
                chat_id=task_record["chat_id"],
                text=caption,
            )

    except Exception as error:
        print(
            f"Failed to send ban alert "
            f"for @{username}: {error}"
        )

        try:
            await bot.send_message(
                chat_id=task_record["chat_id"],
                text=caption,
            )

        except Exception as fallback_error:
            print(
                f"Failed to send fallback ban alert "
                f"for @{username}: "
                f"{fallback_error}"
            )


# ============================================================
# Unban alert
# ============================================================

async def _send_unban_alert(
    bot,
    task_record,
    profile,
    elapsed,
):
    username = task_record["username"]

    profile = dict(profile or {})
    profile.setdefault("display_name", username)
    profile["username"] = username
    profile.setdefault("biography", "")
    profile.setdefault("followers", 0)
    profile.setdefault("following", 0)
    profile.setdefault("posts", 0)
    profile.setdefault("verified", False)
    profile.setdefault("profile_picture_path", None)

    # Convert the existing elapsed string (for example, "2h 4m 8s")
    # into HH:MM:SS. Hours are total hours, including durations over 24h.
    total_seconds = 0
    if isinstance(elapsed, (int, float)):
        total_seconds = max(0, int(elapsed))
    else:
        for amount, unit in re.findall(r"(\d+)\s*([dhms])", str(elapsed).lower()):
            total_seconds += int(amount) * {"d": 86400, "h": 3600, "m": 60, "s": 1}[unit]

    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    duration_text = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    profile_url = f"https://www.instagram.com/{username}/"

    followers = format_number(profile.get("followers", 0))
    following = format_number(profile.get("following", 0))

    # Discord embed styled like the supplied recovery-alert screenshot.
    embed = discord.Embed(
        title=f"Account Recovered | @{username} 🏆✅",
        description=(
            f"**Followers:** {followers} | **Following:** {following}\\n"
            f"⏱️ **Time taken:** {duration_text}\\n"
            f"[View Instagram Profile]({profile_url})"
        ),
        color=discord.Color.blurple(),
    )

    card_path = None
    try:
        card_path = await asyncio.to_thread(generate_from_profile, profile)
        embed.set_image(
            url=f"attachment://{os.path.basename(card_path)}"
        )
        with open(card_path, "rb") as photo:
            await bot.send_photo(
                chat_id=task_record["chat_id"],
                photo=photo,
                embed=embed,
            )

    except Exception as error:
        print(f"Card generation/send failed for @{username}: {error}")
        try:
            await bot.send_message(
                chat_id=task_record["chat_id"],
                text=(
                    f"**Account Recovered | @{username} 🏆✅**\\n"
                    f"**Followers:** {followers} | **Following:** {following}\\n"
                    f"⏱️ **Time taken:** {duration_text}\\n"
                    f"[View Instagram Profile]({profile_url})"
                ),
            )
        except Exception as fallback_error:
            print(
                f"Failed to send unban fallback for @{username}: "
                f"{fallback_error}"
            )

    finally:
        if card_path:
            cleanup_generated(card_path)


# ============================================================
# Main monitoring loop
# ============================================================

async def monitor_account(
    task_record,
    bot,
):
    task_id = task_record["id"]
    username = task_record["username"]
    monitor_type = task_record["monitor_type"]

    confirmed_state = (
        task_record["last_confirmed_state"]
    )

    candidate_state = (
        task_record.get("candidate_state")
    )

    candidate_count = int(
        task_record.get("candidate_count") or 0
    )

    started_at = (
        task_record.get("created_at")
        or datetime.now()
    )

    monitor_stats[task_id] = {
        "username": username,
        "started": started_at,
        "last_check": task_record.get(
            "last_checked_at"
        ),
        "checks": int(
            task_record.get("checks") or 0
        ),
        "state": (
            task_record.get("last_observed_state")
            or confirmed_state
        ),
        "monitor_type": monitor_type,
        "requester_user_id": task_record[
            "requester_user_id"
        ],
    }

    print(
        f"Started {monitor_type} monitoring "
        f"@{username} "
        f"(task {task_id})"
    )

    try:
        while True:

            # ------------------------------------------------
            # Check current Instagram state.
            #
            # Unban monitoring needs the profile because an
            # alert should contain the recovered profile card.
            #
            # Ban monitoring does not need the profile.
            # ------------------------------------------------

            result = await check_username(
                username,
                include_profile=(
                    monitor_type == "unban"
                ),
            )

            result = result or {}

            observed_state = result.get(
                "state",
                "ERROR",
            )

            profile = result.get(
                "profile"
            )

            # ------------------------------------------------
            # Candidate-state confirmation
            #
            # Only PROFILE_EXISTS and PAGE_NOT_AVAILABLE
            # are valid states for transition confirmation.
            #
            # LOGIN_REQUIRED / ERROR / other states are ignored
            # for transition purposes.
            # ------------------------------------------------

            if observed_state in {
                "PROFILE_EXISTS",
                "PAGE_NOT_AVAILABLE",
            }:

                if observed_state == candidate_state:
                    candidate_count += 1

                else:
                    candidate_state = (
                        observed_state
                    )
                    candidate_count = 1

            else:
                candidate_state = None
                candidate_count = 0

            # ------------------------------------------------
            # Confirm a state only after the configured number
            # of consecutive matching checks.
            # ------------------------------------------------

            newly_confirmed = None

            if (
                candidate_count
                >= STATE_CONFIRMATION_COUNT
                and observed_state in {
                    "PROFILE_EXISTS",
                    "PAGE_NOT_AVAILABLE",
                }
            ):
                newly_confirmed = observed_state

            # ------------------------------------------------
            # Persist check result.
            # ------------------------------------------------

            persisted = await asyncio.to_thread(
                record_check,
                task_id,
                observed_state,
                candidate_state,
                candidate_count,
                newly_confirmed,
            )

            # The task no longer exists / was stopped.
            if persisted is None:
                return

            # ------------------------------------------------
            # DiscordUpdate in-memory statistics.
            # ------------------------------------------------

            stats = monitor_stats.get(
                task_id
            )

            if stats is not None:
                stats["checks"] = persisted[
                    "checks"
                ]

                stats["last_check"] = persisted[
                    "last_checked_at"
                ]

                stats["state"] = observed_state

            # ------------------------------------------------
            # Handle confirmed state.
            # ------------------------------------------------

            if newly_confirmed is not None:

                previous_state = (
                    confirmed_state
                )

                confirmed_state = (
                    newly_confirmed
                )

                is_ban_completion = (
                    monitor_type == "ban"
                    and previous_state
                    == "PROFILE_EXISTS"
                    and confirmed_state
                    == "PAGE_NOT_AVAILABLE"
                )

                is_unban_completion = (
                    monitor_type == "unban"
                    and previous_state
                    == "PAGE_NOT_AVAILABLE"
                    and confirmed_state
                    == "PROFILE_EXISTS"
                )

                # ------------------------------------------------
                # A real monitoring transition occurred.
                # Complete the task exactly once.
                # ------------------------------------------------

                if (
                    is_ban_completion
                    or is_unban_completion
                ):
                    claimed = await asyncio.to_thread(
                        complete_task,
                        task_id,
                    )

                    # Another worker already completed it,
                    # or the task was stopped.
                    if claimed is None:
                        return

                    elapsed = format_elapsed(
                        started_at
                    )

                    if is_ban_completion:
                        await _send_ban_alert(
                            bot,
                            claimed,
                            elapsed,
                        )

                    else:
                        await _send_unban_alert(
                            bot,
                            claimed,
                            profile,
                            elapsed,
                        )

                    return

            # ------------------------------------------------
            # Wait before next check.
            # ------------------------------------------------

            await asyncio.sleep(
                CHECK_INTERVAL
            )

    except asyncio.CancelledError:
        # Explicit /stop and /reset mark the database row
        # inactive before cancelling this worker.
        #
        # During application shutdown, active rows remain
        # durable and can be resumed on the next startup.
        print(
            f"Monitoring cancelled for "
            f"@{username} "
            f"(task {task_id})"
        )
        raise

    except Exception as error:
        print(
            f"Monitor error for "
            f"@{username} "
            f"(task {task_id}): "
            f"{error}"
        )

        stats = monitor_stats.get(
            task_id
        )

        if stats is not None:
            stats["state"] = "ERROR"

        # Keep the durable task active and attempt to restart
        # the worker after the configured interval.
        asyncio.create_task(
            _restart_after_failure(
                task_id,
                bot,
            )
        )

    finally:
        current_task = asyncio.current_task()

        if (
            running_tasks.get(task_id)
            is current_task
        ):
            running_tasks.pop(
                task_id,
                None,
            )

        monitor_stats.pop(
            task_id,
            None,
        )


# ============================================================
# SECTION: commands/common.py
# ============================================================

# Discord command adapter types are defined in the entry-point section.



async def start(update: DiscordUpdate, context: DiscordContext):
    text = (
        "🤖 <b>Instagram Monitor Discord Bot</b>\n\n"

        "👤 <b>User Commands:</b>\n\n"

        "/unban <code>username1,username2</code>\n"
        "↳ Monitor suspended accounts until they come back\n\n"

        "/ban <code>username1,username2</code>\n"
        "↳ Monitor active accounts until they go down\n\n"

        "/stop <code>username1,username2</code>\n"
        "↳ Stop monitoring specific accounts\n\n"

        "/list\n"
        "↳ Show accounts you're monitoring\n\n"

        "/status <code>username1,username2</code>\n"
        "↳ Check monitoring status\n\n"

        "/reset\n"
        "↳ Stop ALL your monitoring tasks\n\n"

        "/cookies\n"
        "↳ Check public fetcher status (no cookies)\n\n"

        "💡 <b>Multiple usernames are supported:</b>\n"
        "<code>/ban username1,username2</code>\n"
        "<code>/stop username1,username2</code>\n\n"

    )

    if update.message:
        await update.message.reply_text(
            text,
            parse_mode="HTML",
        )


# ============================================================
# SECTION: commands/owner.py
# ============================================================

import asyncio
from datetime import datetime

# Discord command adapter types are defined in the entry-point section.


# from auth import allow_user, extend_user, get_user, get_users, is_owner, revoke_user   # (resolved in same namespace)
# from browser import browser   # (resolved in same namespace)
# from database import get_active_tasks   # (resolved in same namespace)
# from monitor import monitor_stats   # (resolved in same namespace)


def _owner(update):
    return is_owner(update.effective_user.id)


async def allow(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    if len(context.args) != 2:
        await update.message.reply_text("Usage:\n/allow <discord_user_id> <30d|90d|365d|lifetime>")
        return
    try:
        user_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Discord user ID must be a number.")
        return
    duration = context.args[1].lower()
    try:
        await asyncio.to_thread(allow_user, user_id, duration)
        user = await asyncio.to_thread(get_user, user_id)
    except Exception as error:
        print(f"ALLOW ERROR: {error}")
        await update.message.reply_text("Failed to create subscription. Use: 30d, 90d, 365d or lifetime.")
        return
    expiry = datetime.fromisoformat(user["expires_at"]).strftime("%d/%m/%Y %H:%M") if user and user["expires_at"] else "Lifetime"
    await update.message.reply_text(
        f"IG MONITOR PRO\n\nSUBSCRIPTION CREATED\n\nUser ID: {user_id}\nPlan: {duration.upper()}\nExpires: {expiry}"
    )


async def extend(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    if len(context.args) != 2:
        await update.message.reply_text("Usage:\n/extend <discord_user_id> <30d>")
        return
    try:
        user_id = int(context.args[0])
        days = int(context.args[1].lower().removesuffix("d"))
        if days <= 0 or not context.args[1].lower().endswith("d"):
            raise ValueError
    except ValueError:
        await update.message.reply_text("Invalid duration. Example: 30d")
        return
    if not await asyncio.to_thread(extend_user, user_id, context.args[1].lower()):
        await update.message.reply_text(f"User {user_id} does not have an active subscription.")
        return
    user = await asyncio.to_thread(get_user, user_id)
    expiry = datetime.fromisoformat(user["expires_at"]).strftime("%d/%m/%Y %H:%M") if user and user["expires_at"] else "Lifetime"
    await update.message.reply_text(f"IG MONITOR PRO\n\nSUBSCRIPTION EXTENDED\n\nUser ID: {user_id}\nNew Expiry: {expiry}")


async def revoke(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    if len(context.args) != 1:
        await update.message.reply_text("Usage:\n/revoke <discord_user_id>")
        return
    try:
        user_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Discord user ID must be a number.")
        return
    if not await asyncio.to_thread(revoke_user, user_id):
        await update.message.reply_text(f"User {user_id} is not subscribed.")
        return
    await update.message.reply_text(f"IG MONITOR PRO\n\nACCESS REVOKED\n\nUser ID: {user_id}")


async def users(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    data = await asyncio.to_thread(get_users)
    if not data:
        await update.message.reply_text("No active subscribers.")
        return
    lines = ["IG MONITOR PRO", "", "ACTIVE SUBSCRIBERS", ""]
    for user_id, info in data.items():
        if info["expires_at"] is None:
            remaining = "Lifetime"
        else:
            remaining_seconds = (datetime.fromisoformat(info["expires_at"]) - datetime.now()).total_seconds()
            remaining = "Expired" if remaining_seconds <= 0 else f"{int(remaining_seconds // 86400)} Days"
        lines.extend([f"User {user_id}", f"Plan: {info['plan']}", f"Remaining: {remaining}", ""])
    await update.message.reply_text("\n".join(lines))


async def info(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    if len(context.args) != 1:
        await update.message.reply_text("Usage:\n/info <discord_user_id>")
        return
    try:
        user_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("Discord user ID must be a number.")
        return
    user = await asyncio.to_thread(get_user, user_id)
    if user is None:
        await update.message.reply_text(f"User {user_id} is not subscribed.")
        return
    added = datetime.fromisoformat(user["added_at"]).strftime("%d/%m/%Y %H:%M")
    if user["expires_at"] is None:
        expiry, remaining = "Lifetime", "Lifetime"
    else:
        expiry_dt = datetime.fromisoformat(user["expires_at"])
        expiry = expiry_dt.strftime("%d/%m/%Y %H:%M")
        remaining_seconds = (expiry_dt - datetime.now()).total_seconds()
        remaining = "Expired" if remaining_seconds <= 0 else f"{int(remaining_seconds // 86400)} Days"
    await update.message.reply_text(
        f"IG MONITOR PRO\n\nUSER INFORMATION\n\nUser ID: {user_id}\nPlan: {user['plan']}\n"
        f"Added: {added}\nExpires: {expiry}\nRemaining: {remaining}\nActive"
    )




async def alltasks(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    active = await asyncio.to_thread(get_active_tasks)
    if not active:
        await update.message.reply_text("No active monitoring tasks.")
        return
    lines = [f"All Active Tasks ({len(active)})", ""]
    for record in active:
        info = monitor_stats.get(record["id"], {})
        state = info.get("state", record.get("last_observed_state") or record["last_confirmed_state"])
        checks = info.get("checks", record["checks"])
        lines.append(
            f"@{record['username']} | {record['monitor_type'].upper()} | {state} | "
            f"Checks: {checks} | User {record['requester_user_id']}"
        )
    await update.message.reply_text("\n".join(lines))


async def broadcast(update: DiscordUpdate, context: DiscordContext):
    if not _owner(update):
        return
    if not context.args:
        await update.message.reply_text(
            "Usage:\n/broadcast <message>"
        )
        return

    subscribers = await asyncio.to_thread(get_users)

    if not subscribers:
        await update.message.reply_text(
            "No subscribers to broadcast to."
        )
        return

    message = " ".join(context.args)

    sent = 0
    failed = 0

    await update.message.reply_text(
        f"Broadcast started for {len(subscribers)} users..."
    )

    for user_id in subscribers:
        try:
            await context.bot.send_message(
                chat_id=int(user_id),
                text=f"📢 Broadcast\n\n{message}"
            )
            sent += 1

            # Small delay to avoid Discord API rate limits
            await asyncio.sleep(0.05)

        except Exception as e:
            failed += 1
            print(f"Broadcast failed for {user_id}: {e}")

            # Continue sending even if one user fails
            continue

    await update.message.reply_text(
        f"📊 Broadcast completed!\n\n"
        f"✅ Delivered: {sent}\n"
        f"❌ Failed: {failed}\n"
        f"👥 Total: {len(subscribers)}"
    )



# ============================================================
# SECTION: commands/user.py
# ============================================================

import asyncio
import re

# Discord command adapter types are defined in the entry-point section.


# from auth import is_allowed, is_owner   # (resolved in same namespace)
# from card_generator import cleanup_avatar, cleanup_generated, generate_from_profile   # (resolved in same namespace)
# from checker_playwright import check_username   # (resolved in same namespace)
# from database import create_monitor_task, get_active_tasks, stop_tasks   # (resolved in same namespace)
# from monitor import monitor_stats, running_tasks, start_monitor_task   # (resolved in same namespace)


def normalize_username(username: str) -> str:
    username = str(username).strip().strip("<>[](){}").rstrip("/")

    if "instagram.com/" in username.lower():
        username = (
            username.split("instagram.com/", 1)[1]
            .split("?", 1)[0]
            .split("#", 1)[0]
            .split("/", 1)[0]
        )

    return username.lstrip("@").strip().lower()


def parse_usernames(context) -> list[str]:
    """
    Supports:

        /ban user1
        /ban user1 user2 user3
        /ban user1,user2,user3
        /ban @user1, @user2
        /ban instagram.com/user1 instagram.com/user2
    """

    raw = " ".join(context.args)

    usernames = []

    for item in re.split(r"[\s,]+", raw):
        item = item.strip()

        if not item:
            continue

        username = normalize_username(item)

        if username:
            usernames.append(username)

    # Remove duplicates while preserving order.
    return list(dict.fromkeys(usernames))


def clean_instagram_bio(bio: str) -> str:
    if not bio:
        return ""

    bio = str(bio).strip()

    bio = re.sub(
        r"\b[\d.,KMB]+\s+Followers?,\s*"
        r"[\d.,KMB]+\s+Following?,\s*"
        r"[\d.,KMB]+\s+Posts?\b.*",
        "",
        bio,
        flags=re.I | re.S,
    )

    bio = re.sub(
        r"-?\s*See Instagram photos and videos from.*$",
        "",
        bio,
        flags=re.I | re.S,
    )

    return bio.strip()


async def send_profile_card(
    update: DiscordUpdate,
    profile: dict,
    caption: str = "",
):
    if not profile:
        return False

    profile = dict(profile)

    username = normalize_username(
        profile.get("username", "")
    )

    if not username:
        return False

    profile["username"] = username

    profile["biography"] = clean_instagram_bio(
        profile.get("biography", "")
    )

    card_path = None

    try:
        card_path = await asyncio.to_thread(
            generate_from_profile,
            profile,
        )

        with open(card_path, "rb") as photo:
            await update.message.reply_photo(
                photo=photo,
                caption=caption or None,
            )

        return True

    except Exception as error:
        print(
            f"Card generation failed for @{username}: {error}"
        )
        return False

    finally:
        if card_path:
            cleanup_generated(card_path)

        cleanup_avatar(
            profile.get("profile_picture_path")
        )


async def _start_monitor(
    username,
    chat_id,
    requester_user_id,
    bot,
    monitor_type,
    initial_state,
):
    record = await asyncio.to_thread(
        create_monitor_task,
        username,
        monitor_type,
        requester_user_id,
        chat_id,
        initial_state,
    )

    if record is None:
        return False

    start_monitor_task(record, bot)

    return True


async def _allowed(update):
    return await asyncio.to_thread(
        is_allowed,
        update.effective_user.id,
    )


# =========================================================
# BACKGROUND /UNBAN CHECK
# =========================================================

async def _process_unban_username(
    update: DiscordUpdate,
    context: DiscordContext,
    username: str,
    status_message=None,
):
    try:
        result = await check_username(
            username,
            include_profile=True,
        )

    except Exception as error:
        print(
            f"Checker exception for @{username}: {error}"
        )

        message_text = (
            f"❌ `@{username}`\n"
            f"Checker error."
        )

        if status_message:
            try:
                await status_message.edit_text(
                    message_text,
                    parse_mode="Markdown",
                )
            except Exception:
                await update.message.reply_text(
                    message_text,
                    parse_mode="Markdown",
                )
        else:
            await update.message.reply_text(
                message_text,
                parse_mode="Markdown",
            )

        return

    state = result.get("state") if result else "ERROR"

    # =====================================================
    # ACCOUNT EXISTS
    # =====================================================

    if state == "PROFILE_EXISTS":
        profile = dict(result.get("profile") or {})
        profile.setdefault("display_name", username)
        profile["username"] = username
        profile.setdefault("biography", "")
        profile.setdefault("followers", 0)
        profile.setdefault("following", 0)
        profile.setdefault("posts", 0)
        profile.setdefault("verified", False)
        profile.setdefault("profile_picture_path", None)

        if status_message:
            try:
                await status_message.delete()
            except Exception:
                pass

        card_path = None
        profile_url = f"https://www.instagram.com/{username}/"
        followers = format_number(profile.get("followers", 0))
        following = format_number(profile.get("following", 0))
        embed = discord.Embed(
            title=f"Account Already Available | @{username}",
            description=(
                f"**Followers:** {followers} | **Following:** {following}\n"
                f"[View Instagram Profile]({profile_url})"
            ),
            color=discord.Color.blurple(),
        )

        try:
            card_path = await asyncio.to_thread(generate_from_profile, profile)
            embed.set_image(url=f"attachment://{os.path.basename(card_path)}")
            with open(card_path, "rb") as photo:
                await context.bot.send_photo(
                    chat_id=update.effective_chat.id,
                    photo=photo,
                    embed=embed,
                )
        except Exception as error:
            print(f"Already-available card send failed for @{username}: {error}")
            await update.message.reply_text(
                f"**Account Already Available | @{username}**\n"
                f"**Followers:** {followers} | **Following:** {following}\n"
                f"[View Instagram Profile]({profile_url})\n"
                "⚠️ Card generation failed.",
            )
        finally:
            if card_path:
                cleanup_generated(card_path)
            cleanup_avatar(profile.get("profile_picture_path"))

        return

    # =====================================================
    # ACCOUNT UNAVAILABLE
    # =====================================================

    if state == "PAGE_NOT_AVAILABLE":
        started = await _start_monitor(
            username,
            update.effective_chat.id,
            update.effective_user.id,
            context.bot,
            "unban",
            state,
        )

        if started:
            message_text = (
                f"🚀 Unban Monitoring Started\n\n"
                f"• `@{username}`\n"
                f"⏱ Check interval: 60 seconds"
            )
        else:
            message_text = (
                f"⚠️ `@{username}` is already being monitored."
            )

    # =====================================================
    # LOGIN
    # =====================================================

    elif state == "LOGIN_REQUIRED":
        message_text = (
            f"❌ `@{username}`\n"
            f"Instagram login required."
        )

    # =====================================================
    # ERROR
    # =====================================================

    else:
        message_text = (
            f"❌ `@{username}`\n"
            f"Unable to determine account status."
        )

    if status_message:
        try:
            await status_message.edit_text(
                message_text,
                parse_mode="Markdown",
            )
        except Exception:
            await update.message.reply_text(
                message_text,
                parse_mode="Markdown",
            )
    else:
        await update.message.reply_text(
            message_text,
            parse_mode="Markdown",
        )


# =========================================================
# BACKGROUND /BAN CHECK
# =========================================================

async def _process_ban_username(
    update: DiscordUpdate,
    context: DiscordContext,
    username: str,
    status_message=None,
):
    try:
        result = await check_username(
            username,
            include_profile=False,
        )

    except Exception as error:
        print(
            f"Checker exception for @{username}: {error}"
        )

        message_text = (
            f"❌ `@{username}`\n"
            f"Checker error."
        )

        if status_message:
            try:
                await status_message.edit_text(
                    message_text,
                    parse_mode="Markdown",
                )
            except Exception:
                await update.message.reply_text(
                    message_text,
                    parse_mode="Markdown",
                )
        else:
            await update.message.reply_text(
                message_text,
                parse_mode="Markdown",
            )

        return

    state = result.get("state") if result else "ERROR"

    # =====================================================
    # ACCOUNT EXISTS
    # =====================================================

    if state == "PROFILE_EXISTS":
        started = await _start_monitor(
            username,
            update.effective_chat.id,
            update.effective_user.id,
            context.bot,
            "ban",
            state,
        )

        if started:
            message_text = (
                f"🚀 Ban Monitoring Started\n\n"
                f"• `@{username}`\n"
                f"⏱ Check interval: 60 seconds"
            )
        else:
            message_text = (
                f"⚠️ `@{username}` is already being monitored."
            )

    # =====================================================
    # ACCOUNT ALREADY UNAVAILABLE
    # =====================================================

    elif state == "PAGE_NOT_AVAILABLE":
        message_text = (
            f"ℹ️ Account Already Unavailable\n\n"
            f"• `@{username}`"
        )

    # =====================================================
    # LOGIN
    # =====================================================

    elif state == "LOGIN_REQUIRED":
        message_text = (
            f"❌ `@{username}`\n"
            f"Instagram login required."
        )

    # =====================================================
    # ERROR
    # =====================================================

    else:
        message_text = (
            f"❌ `@{username}`\n"
            f"Unable to determine account status."
        )

    if status_message:
        try:
            await status_message.edit_text(
                message_text,
                parse_mode="Markdown",
            )
        except Exception:
            await update.message.reply_text(
                message_text,
                parse_mode="Markdown",
            )
    else:
        await update.message.reply_text(
            message_text,
            parse_mode="Markdown",
        )


# =========================================================
# /UNBAN
# =========================================================

async def unban(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            ACCESS_DENIED_TEXT
        )
        return

    usernames = parse_usernames(context)

    if not usernames:
        await update.message.reply_text(
            "Usage:\n"
            "/unban username\n\n"
            "Multiple:\n"
            "/unban user1,user2,user3"
        )
        return

    # One immediate response.
    status_message = await update.message.reply_text(
        f"🔎 Checking {len(usernames)} account(s)..."
    )

    # Single username can reuse/edit the status message.
    # Multiple usernames get individual results.
    for username in usernames:
        asyncio.create_task(
            _process_unban_username(
                update,
                context,
                username,
                status_message if len(usernames) == 1 else None,
            )
        )


# =========================================================
# /BAN
# =========================================================

async def ban(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            ACCESS_DENIED_TEXT
        )
        return

    usernames = parse_usernames(context)

    if not usernames:
        await update.message.reply_text(
            "Usage:\n"
            "/ban username\n\n"
            "Multiple:\n"
            "/ban user1,user2,user3"
        )
        return

    status_message = await update.message.reply_text(
        f"🔎 Checking {len(usernames)} account(s)..."
    )

    for username in usernames:
        asyncio.create_task(
            _process_ban_username(
                update,
                context,
                username,
                status_message if len(usernames) == 1 else None,
            )
        )

    # For multiple usernames, remove the temporary message.
    if len(usernames) > 1:
        try:
            await status_message.edit_text(
                f"🔎 Ban monitoring request received.\n"
                f"Starting background check for {len(usernames)} username(s)..."
            )
        except Exception:
            pass


# =========================================================
# TASK VISIBILITY
# =========================================================

async def _visible_tasks(
    user_id,
    username=None,
):
    owner = is_owner(user_id)

    return await asyncio.to_thread(
        get_active_tasks,
        None if owner else user_id,
        username,
    )


async def _cancel_local_tasks(records):
    local_tasks = []

    for record in records:
        task = running_tasks.get(
            record["id"]
        )

        if task is not None and not task.done():
            task.cancel()
            local_tasks.append(task)

    if local_tasks:
        await asyncio.gather(
            *local_tasks,
            return_exceptions=True,
        )


# =========================================================
# /STOP
# =========================================================

async def stop(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            ACCESS_DENIED_TEXT
        )
        return

    usernames = parse_usernames(context)

    if not usernames:
        await update.message.reply_text(
            "Usage:\n"
            "/stop username\n\n"
            "Multiple:\n"
            "/stop user1,user2,user3"
        )
        return

    stopped = []
    not_found = []

    all_records = []

    # Get records for EVERY username.
    for username in usernames:
        records = await _visible_tasks(
            update.effective_user.id,
            username,
        )

        if not records:
            not_found.append(username)
            continue

        all_records.extend(records)

    # Remove duplicate task records.
    unique_records = {
        record["id"]: record
        for record in all_records
    }

    records = list(unique_records.values())

    if records:
        await asyncio.to_thread(
            stop_tasks,
            [record["id"] for record in records],
        )

        await _cancel_local_tasks(records)

        for record in records:
            stopped.append(record["username"])

    lines = []

    for username in stopped:
        lines.append(
            f"🛑 Stopped monitoring `@{username}`"
        )

    for username in not_found:
        lines.append(
            f"ℹ️ `@{username}` is not currently being monitored."
        )

    await update.message.reply_text(
        "\n\n".join(lines),
        parse_mode="Markdown",
    )


# =========================================================
# /LIST
# =========================================================

async def list_users(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            ACCESS_DENIED_TEXT
        )
        return

    records = await _visible_tasks(
        update.effective_user.id
    )

    if not records:
        await update.message.reply_text(
            "📭 No usernames are currently being monitored."
        )
        return

    text = "📋 Currently Monitoring\n\n"

    for record in records:
        stats = monitor_stats.get(
            record["id"],
            {},
        )

        state = stats.get(
            "state",
            record.get("last_observed_state")
            or record["last_confirmed_state"],
        )

        display_state = {
            "PAGE_NOT_AVAILABLE": "Unavailable",
            "PROFILE_EXISTS": "Available",
            "ERROR": "Unavailable",
            "LOGIN_REQUIRED": "Login required",
        }.get(
            state,
            str(state).replace("_", " ").capitalize(),
        )

        display_mode = str(
            record["monitor_type"]
        ).capitalize()

        checks = stats.get(
            "checks",
            record["checks"],
        )

        text += (
            f"• `@{record['username']}`\n"
            f"   Mode : {display_mode}\n"
            f"   State : {display_state}\n"
            f"   Checks : {checks}\n\n"
        )

    await update.message.reply_text(
        text.strip(),
        parse_mode="Markdown",
    )


# =========================================================
# /STATUS
# =========================================================

async def status(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            "No access."
        )
        return

    usernames = parse_usernames(context)

    if not usernames:
        await update.message.reply_text(
            "Usage:\n"
            "/status username\n\n"
            "Multiple:\n"
            "/status user1,user2,user3"
        )
        return

    lines = [
        "📊 Monitoring Status\n"
    ]

    found_any = False

    for username in usernames:
        records = await _visible_tasks(
            update.effective_user.id,
            username,
        )

        if not records:
            lines.append(
                f"❌ `@{username}` is not being monitored."
            )
            continue

        found_any = True

        for record in records:
            stats = monitor_stats.get(
                record["id"],
                {},
            )

            state = stats.get(
                "state",
                record.get("last_observed_state")
                or record["last_confirmed_state"],
            )

            display_state = {
                "PAGE_NOT_AVAILABLE": "Unavailable",
                "PROFILE_EXISTS": "Available",
                "ERROR": "Unavailable",
                "LOGIN_REQUIRED": "Login required",
            }.get(
                state,
                str(state).replace("_", " ").capitalize(),
            )

            display_mode = str(
                record["monitor_type"]
            ).capitalize()

            lines.append(
                f"Username : `@{record['username']}`\n"
                f"Mode : {display_mode}\n"
                f"State : {display_state}\n"
                f"Checks : {stats.get('checks', record['checks'])}"
            )

    await update.message.reply_text(
        "\n\n".join(lines),
        parse_mode="Markdown",
    )


# =========================================================
# /RESET
# =========================================================

async def reset(
    update: DiscordUpdate,
    context: DiscordContext,
):
    if not await _allowed(update):
        await update.message.reply_text(
            ACCESS_DENIED_TEXT
        )
        return

    # IMPORTANT:
    # /reset with usernames -> reset only those usernames.
    # /reset without usernames -> reset all visible tasks.

    usernames = parse_usernames(context)

    if usernames:
        records = []

        for username in usernames:
            username_records = await _visible_tasks(
                update.effective_user.id,
                username,
            )
            records.extend(username_records)

        # Remove duplicate IDs.
        records = list({
            record["id"]: record
            for record in records
        }.values())

        if not records:
            await update.message.reply_text(
                "📭 None of those usernames are currently being monitored."
            )
            return

    else:
        records = await _visible_tasks(
            update.effective_user.id
        )

        if not records:
            await update.message.reply_text(
                "📭 You have no active tasks to reset."
            )
            return

    await asyncio.to_thread(
        stop_tasks,
        [record["id"] for record in records],
    )

    await _cancel_local_tasks(records)

    await update.message.reply_text(
        f"🔄 <b>Reset complete</b>\n\n"
        f"{len(records)} monitoring task(s) stopped.",
        parse_mode="HTML",
    )


# ============================================================
# DISCORD COMPATIBILITY LAYER
# ============================================================

class DiscordMessageAdapter:
    """Small adapter so the existing monitor command handlers can be reused."""
    def __init__(self, ctx):
        self.ctx = ctx

    async def reply_text(self, text, **kwargs):
        message = await self.ctx.send(_to_discord_text(text))
        return DiscordStatusMessage(message)

    async def reply_photo(self, photo, caption=None, **kwargs):
        filename = getattr(photo, "name", None) or "instagram-profile.png"
        file_obj = discord.File(photo, filename=os.path.basename(filename))
        return await self.ctx.send(content=_to_discord_text(caption) if caption else None, file=file_obj)


async def cookies(update: DiscordUpdate, context: DiscordContext):
    """Health check for the public fetcher (no cookies used)."""
    message = (
        "🍪 This build uses the **public no-cookie fetcher** (s.py / ig_fetcher strategy).\n"
        "No Instagram sessionid is required.\n"
        "Status: " + await browser.check_cookie_status()
    )
    if update.message:
        await update.message.reply_text(message)


class DiscordStatusMessage:
    def __init__(self, message):
        self.message = message

    async def edit_text(self, text, **kwargs):
        return await self.message.edit(content=_to_discord_text(text))

    async def delete(self):
        return await self.message.delete()


class DiscordUpdate:
    def __init__(self, ctx):
        self.effective_user = ctx.author
        self.effective_chat = ctx.channel
        self.message = DiscordMessageAdapter(ctx)


class DiscordContext:
    def __init__(self, ctx, transport):
        self.args = ctx.args
        self.bot = transport


class DiscordTransport:
    """Discord send interface used by persistent background monitor tasks."""
    def __init__(self, client):
        self.client = client

    async def _channel(self, channel_id):
        channel = self.client.get_channel(int(channel_id))
        if channel is None:
            channel = await self.client.fetch_channel(int(channel_id))
        return channel

    async def send_message(self, chat_id, text, **kwargs):
        channel = await self._channel(chat_id)
        return await channel.send(_to_discord_text(text))

    async def send_photo(self, chat_id, photo, caption=None, **kwargs):
        channel = await self._channel(chat_id)
        filename = getattr(photo, "name", None) or "instagram-alert.png"
        file_obj = discord.File(photo, filename=os.path.basename(filename))
        embed = kwargs.get("embed")
        return await channel.send(
            content=_to_discord_text(caption) if caption else None,
            embed=embed,
            file=file_obj,
        )


def _to_discord_text(value):
    if value is None:
        return None
    text = str(value)
    # Translate the HTML formatting used in the former Telegram messages.
    text = re.sub(r"<br\s*/?>", "\n", text, flags=re.I)
    text = re.sub(r"</?(?:b|strong)>", "**", text, flags=re.I)
    text = re.sub(r"</?(?:i|em)>", "*", text, flags=re.I)
    text = re.sub(r"</?code>", "`", text, flags=re.I)
    text = re.sub(r"</?pre>", "```", text, flags=re.I)
    text = re.sub(r"<[^>]+>", "", text)
    return text[:2000]


class InstagramDiscordBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True  # needed for the /command prefix fallback
        super().__init__(command_prefix="/", intents=intents, help_command=None)
        self.transport = DiscordTransport(self)
        self._monitor_started = False

    async def setup_hook(self):
        # Register hybrid commands: each works as /command text and native Discord slash command.
        async def dispatch(ctx, callback, raw_args=""):
            ctx.args = raw_args.split() if raw_args else []
            update = DiscordUpdate(ctx)
            context = DiscordContext(ctx, self.transport)
            await callback(update, context)

        @self.hybrid_command(name="start", description="Show bot commands")
        async def start_cmd(ctx):
            await dispatch(ctx, start)

        @self.hybrid_command(name="ban", description="Monitor active Instagram accounts until unavailable")
        async def ban_cmd(ctx, *, usernames: str = ""):
            await dispatch(ctx, ban, usernames)

        @self.hybrid_command(name="unban", description="Monitor unavailable Instagram accounts until available")
        async def unban_cmd(ctx, *, usernames: str = ""):
            await dispatch(ctx, unban, usernames)

        @self.hybrid_command(name="stop", description="Stop monitoring selected Instagram accounts")
        async def stop_cmd(ctx, *, usernames: str = ""):
            await dispatch(ctx, stop, usernames)

        @self.hybrid_command(name="list", description="List your active monitoring tasks")
        async def list_cmd(ctx):
            await dispatch(ctx, list_users)

        @self.hybrid_command(name="status", description="Show monitoring status for usernames")
        async def status_cmd(ctx, *, usernames: str = ""):
            await dispatch(ctx, status, usernames)

        @self.hybrid_command(name="reset", description="Stop all your monitoring tasks")
        async def reset_cmd(ctx):
            await dispatch(ctx, reset)

        @self.hybrid_command(name="cookies", description="Check Instagram COOKIE session health")
        async def cookies_cmd(ctx):
            await dispatch(ctx, cookies)

        await self.tree.sync()

    async def on_ready(self):
        if self._monitor_started:
            return
        self._monitor_started = True
        print(f"Discord bot connected as {self.user}")
        await asyncio.to_thread(init_monitoring_database)
        # Subscription table is legacy-compatible but no longer gates access.
        print("Starting public no-cookie Instagram fetcher (ig_fetcher / s.py)...")
        await browser.start()
        recovered = await resume_active_monitors(self.transport)
        print(f"Recovered {recovered} active monitoring task(s).")

    async def close(self):
        if self._monitor_started:
            await shutdown_monitors()
            print("Closing Instagram fetcher...")
            await browser.close()
            self._monitor_started = False
        await super().close()


async def discord_error_handler(ctx, error):
    original = getattr(error, "original", error)
    print("DISCORD COMMAND ERROR:", repr(original))
    try:
        await ctx.send("⚠️ Something went wrong while running that command.")
    except Exception:
        pass


def main():
    if not DISCORD_TOKEN:
        raise RuntimeError("DISCORD_TOKEN environment variable is not set.")
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL environment variable is not set.")
    # No COOKIE / sessionid required — uses public fetcher from s.py / ig_fetcher.

    bot = InstagramDiscordBot()
    bot.on_command_error = discord_error_handler
    print("Starting Instagram Monitor Discord bot (no-cookie mode)...")
    bot.run(DISCORD_TOKEN, log_handler=None)


if __name__ == "__main__":
    main()


# ============================================================
# END OF DISCORD BOT
# ============================================================
