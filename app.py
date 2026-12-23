"""
Movie Magic - Full-Stack Movie Ticket Booking & Cinema Management Platform
Single-file Flask backend supporting Amazon DynamoDB, Amazon SNS, AWS IAM Roles,
and persistent Local Demo Mode (instance/demo_data.json).

Security:
- Never hardcodes AWS access keys or secret keys.
- Uses Boto3's default credential provider chain (EC2 IAM Instance Profile in AWS).
- Reads only non-secret configuration from environment variables.
"""

from __future__ import annotations

import copy
import datetime as dt
import decimal
import functools
import json
import logging
import os
import re
import secrets
import threading
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config as BotoConfig
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    EndpointConnectionError,
    NoCredentialsError,
    PartialCredentialsError,
)
from flask import (
    Flask,
    Response,
    abort,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Paths & Logging
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DB_PATH = INSTANCE_DIR / "demo_data.json"

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")


def load_dotenv_file(env_path: Path) -> None:
    """Lightweight .env loader (non-secret config only; never overrides real env vars)."""
    if not env_path.exists():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    except OSError as exc:
        logger.warning("Could not read .env file: %s", exc)


load_dotenv_file(BASE_DIR / ".env")

# ---------------------------------------------------------------------------
# Configuration (Non-Secret Environment Variables Only)
# ---------------------------------------------------------------------------
APP_MODE_CONFIG = os.environ.get("APP_MODE", "auto").strip().lower()
AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
DEFAULT_CITY = os.environ.get("DEFAULT_CITY", "Mumbai").strip()

TABLES = {
    "movies": os.environ.get("MOVIES_TABLE", "MovieMagic_Movies").strip(),
    "theatres": os.environ.get("THEATRES_TABLE", "MovieMagic_Theatres").strip(),
    "shows": os.environ.get("SHOWS_TABLE", "MovieMagic_Shows").strip(),
    "bookings": os.environ.get("BOOKINGS_TABLE", "MovieMagic_Bookings").strip(),
    "users": os.environ.get("USERS_TABLE", "MovieMagic_Users").strip(),
    "reviews": os.environ.get("REVIEWS_TABLE", "MovieMagic_Reviews").strip(),
    "notifications": os.environ.get("NOTIFICATIONS_TABLE", "MovieMagic_Notifications").strip(),
}

# Static business catalogs
SNACKS_CATALOG: List[Dict[str, Any]] = [
    {
        "snack_id": "snk-popcorn",
        "name": "Caramel Popcorn Combo",
        "description": "Large gourmet caramel & salted tub + 2 chilled colas",
        "price": 320,
        "tag": "Bestseller",
    },
    {
        "snack_id": "snk-nachos",
        "name": "Loaded Cheese Nachos",
        "description": "Crisp tortilla chips, warm jalapeno cheddar dip & salsa",
        "price": 240,
        "tag": "Shareable",
    },
    {
        "snack_id": "snk-coffee",
        "name": "Iced Hazelnut Latte",
        "description": "Double-shot cold brew blended with roasted hazelnut cream",
        "price": 190,
        "tag": "Cafe",
    },
    {
        "snack_id": "snk-trio",
        "name": "Royal Premiere Platter",
        "description": "2 large popcorns, loaded nachos, truffle fries & 2 beverages",
        "price": 620,
        "tag": "Save 20%",
    },
]
SNACKS_BY_ID = {item["snack_id"]: item for item in SNACKS_CATALOG}

PROMO_CODES: Dict[str, Dict[str, Any]] = {
    "MAGIC10": {
        "code": "MAGIC10",
        "type": "percent",
        "value": 10,
        "min_subtotal": 200,
        "max_discount": 200,
        "description": "10% off tickets (up to ₹200)",
    },
    "WEEKEND20": {
        "code": "WEEKEND20",
        "type": "percent",
        "value": 20,
        "min_subtotal": 500,
        "max_discount": 300,
        "description": "20% off orders ₹500+ (up to ₹300)",
    },
    "FIRSTSHOW": {
        "code": "FIRSTSHOW",
        "type": "flat",
        "value": 100,
        "min_subtotal": 250,
        "max_discount": 100,
        "description": "Flat ₹100 off your booking",
    },
}

CONVENIENCE_FEE_PER_TICKET = 32
GST_RATE = 0.18  # 18% GST on convenience fee
REFUND_RATE = 0.85  # 85% refund on cancellations

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def today_str() -> str:
    return dt.date.today().isoformat()


def make_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def make_booking_code() -> str:
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    token = "".join(secrets.choice(alphabet) for _ in range(6))
    return f"MM-{token}"


def to_dynamo(obj: Any) -> Any:
    """Recursively convert Python floats to Decimal for DynamoDB serialization."""
    if isinstance(obj, float):
        return decimal.Decimal(str(round(obj, 4)))
    if isinstance(obj, dict):
        return {k: to_dynamo(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_dynamo(v) for v in obj]
    return obj


def from_dynamo(obj: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back to int/float."""
    if isinstance(obj, decimal.Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: from_dynamo(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_dynamo(v) for v in obj]
    return obj


def is_valid_email(value: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", (value or "").strip()))


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def compute_seat_tier(row_label: str, seat_tiers: Dict[str, List[str]]) -> str:
    for tier_name, rows in seat_tiers.items():
        if row_label in rows:
            return tier_name
    return "silver"


def build_default_seat_tiers(rows: List[str]) -> Dict[str, List[str]]:
    total = len(rows)
    if total >= 7:
        return {"platinum": rows[:2], "gold": rows[2:5], "silver": rows[5:]}
    if total >= 5:
        return {"platinum": rows[:1], "gold": rows[1:3], "silver": rows[3:]}
    return {"platinum": rows[:1], "gold": rows[1:2], "silver": rows[2:]}


def seat_codes_for_screen(screen: Dict[str, Any]) -> List[str]:
    rows = screen.get("rows") or ["A", "B", "C", "D", "E", "F", "G"]
    cols = safe_int(screen.get("cols"), 10)
    return [f"{row}{col}" for row in rows for col in range(1, cols + 1)]


def public_user(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not user:
        return None
    return {
        "user_id": user["user_id"],
        "email": user["email"],
        "name": user.get("name", ""),
        "phone": user.get("phone", ""),
        "role": user.get("role", "customer"),
        "city": user.get("city", DEFAULT_CITY),
        "watchlist": list(user.get("watchlist", [])),
        "reminders": list(user.get("reminders", [])),
        "created_at": user.get("created_at", ""),
    }


def calculate_pricing(
    seats: List[str],
    prices: Dict[str, int],
    seat_tiers: Dict[str, List[str]],
    snack_items: List[Dict[str, Any]],
    promo_code: str = "",
) -> Dict[str, Any]:
    seat_breakdown = []
    tickets_subtotal = 0
    for code in seats:
        row_label = "".join(ch for ch in code if ch.isalpha()).upper()
        tier = compute_seat_tier(row_label, seat_tiers)
        unit_price = safe_int(prices.get(tier, prices.get("gold", 280)), 280)
        tickets_subtotal += unit_price
        seat_breakdown.append({"seat": code, "tier": tier, "price": unit_price})

    snacks_breakdown = []
    snacks_subtotal = 0
    for item in snack_items:
        snack_id = item.get("snack_id")
        qty = max(0, min(10, safe_int(item.get("qty"), 0)))
        if snack_id in SNACKS_BY_ID and qty > 0:
            catalog_item = SNACKS_BY_ID[snack_id]
            line_total = catalog_item["price"] * qty
            snacks_subtotal += line_total
            snacks_breakdown.append(
                {
                    "snack_id": snack_id,
                    "name": catalog_item["name"],
                    "price": catalog_item["price"],
                    "qty": qty,
                    "line_total": line_total,
                }
            )

    subtotal = tickets_subtotal + snacks_subtotal
    discount = 0
    applied_promo = ""
    promo_error = ""
    code_upper = (promo_code or "").strip().upper()
    if code_upper:
        promo = PROMO_CODES.get(code_upper)
        if not promo:
            promo_error = f"Promo code '{code_upper}' is not valid."
        elif subtotal < promo["min_subtotal"]:
            promo_error = f"Add ₹{promo['min_subtotal'] - subtotal} more to use {code_upper}."
        else:
            applied_promo = code_upper
            if promo["type"] == "percent":
                discount = min(promo["max_discount"], round(subtotal * promo["value"] / 100))
            else:
                discount = min(promo["max_discount"], promo["value"])

    convenience_fee = len(seats) * CONVENIENCE_FEE_PER_TICKET
    tax = round(convenience_fee * GST_RATE)
    total_amount = max(0, subtotal - discount + convenience_fee + tax)

    return {
        "seat_breakdown": seat_breakdown,
        "snacks_breakdown": snacks_breakdown,
        "tickets_subtotal": tickets_subtotal,
        "snacks_subtotal": snacks_subtotal,
        "subtotal": subtotal,
        "promo_code": applied_promo,
        "promo_error": promo_error,
        "discount": discount,
        "convenience_fee": convenience_fee,
        "tax": tax,
        "total_amount": total_amount,
    }


def parse_start_datetime(show_date: str, show_time: str) -> str:
    """Convert date 'YYYY-MM-DD' and time '07:30 PM' to sortable ISO key."""
    try:
        parsed_t = dt.datetime.strptime(show_time.strip().upper(), "%I:%M %p").time()
    except ValueError:
        try:
            parsed_t = dt.datetime.strptime(show_time.strip(), "%H:%M").time()
        except ValueError:
            parsed_t = dt.time(18, 0)
    return f"{show_date}T{parsed_t.strftime('%H:%M')}:00"


# ---------------------------------------------------------------------------
# Realistic Seed Data Generator (Movie Magic Domain)
# ---------------------------------------------------------------------------
def build_seed_data() -> Dict[str, List[Dict[str, Any]]]:
    base_date = dt.date.today()
    dates = [(base_date + dt.timedelta(days=i)).isoformat() for i in range(4)]
    now_iso = utc_now_iso()

    movies = [
        {
            "movie_id": "mov-solaris",
            "title": "Solaris Horizon",
            "tagline": "Beyond the last eclipse lies the doorway home.",
            "synopsis": (
                "When Earth's orbital relay detects an impossible solar ring awakening near Jupiter, "
                "mission commander Mira Vance leads a deep-space crew across frozen moons to intercept "
                "a signal left behind by a vanished civilization. An awe-inspiring IMAX odyssey."
            ),
            "genre": "Sci-Fi",
            "genres": ["Sci-Fi", "Adventure"],
            "language": "English",
            "languages": ["English", "Hindi"],
            "formats": ["IMAX 3D", "Dolby Atmos", "2D"],
            "duration_min": 152,
            "rating": 9.1,
            "vote_count": 4820,
            "certificate": "UA 13+",
            "release_date": (base_date - dt.timedelta(days=6)).isoformat(),
            "status": "now_showing",
            "featured": True,
            "poster_url": "/static/images/poster_solaris.jpg",
            "backdrop_url": "/static/images/hero_cinema.jpg",
            "trailer_note": "Official IMAX Teaser · 2m 42s · Remastered in Dolby Vision",
            "director": "Aarav Mehta",
            "cast": ["Elena Brooks", "Rohan Kulkarni", "Marcus Thorne", "Sora Takahashi"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-citadel",
            "title": "Citadel of Embers",
            "tagline": "Every crown forged in ash demands a vow.",
            "synopsis": (
                "High above the emerald mist stands a skybound fortress guarding the last lantern flame "
                "of an ancient empire. When three exiled riders cross the forbidden bridge at dusk, "
                "forgotten prophecies ignite a sweeping battle for the realm."
            ),
            "genre": "Fantasy",
            "genres": ["Fantasy", "Action"],
            "language": "Hindi",
            "languages": ["Hindi", "English"],
            "formats": ["IMAX 3D", "4DX", "2D"],
            "duration_min": 168,
            "rating": 9.3,
            "vote_count": 6190,
            "certificate": "UA 13+",
            "release_date": (base_date - dt.timedelta(days=3)).isoformat(),
            "status": "now_showing",
            "featured": True,
            "poster_url": "/static/images/poster_citadel.jpg",
            "backdrop_url": "/static/images/poster_citadel.jpg",
            "trailer_note": "Final Theatrical Trailer · 3m 05s · Spatial Audio",
            "director": "Kabir Deshmukh",
            "cast": ["Vikramaditya Sen", "Ananya Rao", "Devika Nair", "Arjun Malhotra"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-neon",
            "title": "Neon Requiem",
            "tagline": "In a city that never blinks, every memory has a price.",
            "synopsis": (
                "Beneath rain-drenched crimson holograms, disgraced investigator Jonah Cole uncovers "
                "a black-market syndicate rewriting human alibis. Tracking a phantom courier across "
                "the midnight wards, Cole must decide which version of the truth survives sunrise."
            ),
            "genre": "Thriller",
            "genres": ["Thriller", "Sci-Fi"],
            "language": "English",
            "languages": ["English", "Hindi"],
            "formats": ["IMAX", "Dolby Atmos", "2D"],
            "duration_min": 134,
            "rating": 8.7,
            "vote_count": 3240,
            "certificate": "A",
            "release_date": (base_date - dt.timedelta(days=9)).isoformat(),
            "status": "now_showing",
            "featured": False,
            "poster_url": "/static/images/poster_neon.jpg",
            "backdrop_url": "/static/images/poster_neon.jpg",
            "trailer_note": "Red-Band Noir Preview · 2m 18s",
            "director": "Kenji Watanabe",
            "cast": ["Liam Mercer", "Tara Singh", "Hana Mori", "David Hale"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-amalfi",
            "title": "Letters from Amalfi",
            "tagline": "Some sunsets linger for a lifetime.",
            "synopsis": (
                "Thirty years after a single golden summer on the Mediterranean coast, an architect "
                "discovers an unmailed stack of postcards tucked inside a vintage convertible—sparking "
                "an unforgettable twilight reunion above the turquoise bay."
            ),
            "genre": "Romance",
            "genres": ["Romance", "Drama"],
            "language": "English",
            "languages": ["English"],
            "formats": ["2D", "Dolby Atmos"],
            "duration_min": 118,
            "rating": 8.4,
            "vote_count": 2110,
            "certificate": "U",
            "release_date": (base_date - dt.timedelta(days=12)).isoformat(),
            "status": "now_showing",
            "featured": False,
            "poster_url": "/static/images/poster_amalfi.jpg",
            "backdrop_url": "/static/images/poster_amalfi.jpg",
            "trailer_note": "Festival Cut Trailer · 2m 10s · Shot on 35mm",
            "director": "Sofia Moretti",
            "cast": ["Clara Bellini", "Noah Bennett", "Giulia Conti", "Rishabh Kapoor"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-apex",
            "title": "Apex Midnight",
            "tagline": "One hairpin turn separates legend from silence.",
            "synopsis": (
                "A fiercely ambitious underdog engineer and a retired endurance driver risk everything "
                "in a forbidden midnight mountain grand prix. Shot on live wet circuits with zero CGI "
                "cockpits, Apex Midnight roars through every turn in 4DX and IMAX."
            ),
            "genre": "Action",
            "genres": ["Action", "Drama"],
            "language": "English",
            "languages": ["English", "Hindi"],
            "formats": ["4DX", "IMAX", "2D"],
            "duration_min": 141,
            "rating": 8.8,
            "vote_count": 3890,
            "certificate": "UA 13+",
            "release_date": (base_date - dt.timedelta(days=4)).isoformat(),
            "status": "now_showing",
            "featured": False,
            "poster_url": "/static/images/poster_apex.jpg",
            "backdrop_url": "/static/images/poster_apex.jpg",
            "trailer_note": "4DX Motion Preview · 2m 31s",
            "director": "Daniel Mercer",
            "cast": ["Caleb Brooks", "Meera Krishnan", "Lucas Vega", "Owen Grant"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-monsoon",
            "title": "Monsoon Symphony",
            "tagline": "Listen closely—the rain remembers every note.",
            "synopsis": (
                "Under the glowing art-deco marquees of South Mumbai, a gifted violinist fights to save "
                "her grandfather's heritage cinema hall by composing a live monsoon concert that unites "
                "an entire neighborhood across generations."
            ),
            "genre": "Drama",
            "genres": ["Drama", "Romance"],
            "language": "Hindi",
            "languages": ["Hindi"],
            "formats": ["Dolby Atmos", "2D"],
            "duration_min": 146,
            "rating": 8.9,
            "vote_count": 2945,
            "certificate": "U",
            "release_date": (base_date - dt.timedelta(days=7)).isoformat(),
            "status": "now_showing",
            "featured": False,
            "poster_url": "/static/images/poster_monsoon.jpg",
            "backdrop_url": "/static/images/poster_monsoon.jpg",
            "trailer_note": "Musical Teaser · 2m 48s · Live Orchestra Score",
            "director": "Nandita Bose",
            "cast": ["Zoya Merchant", "Siddharth Menon", "Prakash Iyer", "Ritika Sharma"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-starship",
            "title": "The Skyward Library",
            "tagline": "Every forgotten story sails above the clouds.",
            "synopsis": (
                "A curious young inventor boards a floating brass-and-lantern library ship drifting "
                "through a starry cloud sea. Guided by a luminous sky whale, she must recover a missing "
                "atlas before winter mist erases the realm of stories forever."
            ),
            "genre": "Animation",
            "genres": ["Animation", "Adventure"],
            "language": "English",
            "languages": ["English", "Hindi"],
            "formats": ["3D", "2D"],
            "duration_min": 109,
            "rating": 9.0,
            "vote_count": 870,
            "certificate": "U",
            "release_date": (base_date + dt.timedelta(days=14)).isoformat(),
            "status": "coming_soon",
            "featured": False,
            "poster_url": "/static/images/poster_starship.jpg",
            "backdrop_url": "/static/images/poster_starship.jpg",
            "trailer_note": "First Look Sneak Peek · 1m 58s",
            "director": "Maya Lin",
            "cast": ["Chloe Adams", "Samir Patel", "Oliver Shaw"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
        {
            "movie_id": "mov-lighthouse",
            "title": "Beacon of Ash",
            "tagline": "The light warns ships away—never what walks inside.",
            "synopsis": (
                "Stranded by a century storm on a jagged island cliff, a marine archivist takes shelter "
                "inside a Victorian glass lighthouse whose logbook predicts tomorrow's shipwrecks—down "
                "to the exact minute."
            ),
            "genre": "Mystery",
            "genres": ["Mystery", "Thriller"],
            "language": "English",
            "languages": ["English"],
            "formats": ["Dolby Atmos", "2D"],
            "duration_min": 127,
            "rating": 8.5,
            "vote_count": 640,
            "certificate": "UA 16+",
            "release_date": (base_date + dt.timedelta(days=21)).isoformat(),
            "status": "coming_soon",
            "featured": False,
            "poster_url": "/static/images/poster_lighthouse.jpg",
            "backdrop_url": "/static/images/poster_lighthouse.jpg",
            "trailer_note": "Atmospheric Teaser · 2m 04s",
            "director": "Henrik Lind",
            "cast": ["Eleanor Ward", "Thomas Reed", "Freya Holm"],
            "created_at": now_iso,
            "updated_at": now_iso,
        },
    ]

    theatres = [
        {
            "theatre_id": "th-lumiere-mum",
            "name": "Lumiere IMAX Grand",
            "city": "Mumbai",
            "area": "Bandra West",
            "address": "14 Carter Promenade, Bandra West, Mumbai 400050",
            "phone": "+91 22 4018 9200",
            "rating": 4.9,
            "amenities": ["IMAX Laser", "Dolby Atmos", "Recliner", "Valet Parking", "Gourmet Cafe"],
            "screens": [
                {
                    "screen_id": "scr-lum-1",
                    "name": "Audi 1 · IMAX Laser",
                    "format": "IMAX 3D",
                    "rows": ["A", "B", "C", "D", "E", "F", "G"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D", "E"], "silver": ["F", "G"]},
                },
                {
                    "screen_id": "scr-lum-2",
                    "name": "Audi 2 · Dolby Royale",
                    "format": "Dolby Atmos",
                    "rows": ["A", "B", "C", "D", "E", "F"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D"], "silver": ["E", "F"]},
                },
            ],
            "created_at": now_iso,
        },
        {
            "theatre_id": "th-obsidian-mum",
            "name": "Obsidian Gold Cinemas",
            "city": "Mumbai",
            "area": "Lower Parel",
            "address": "Level 4, Palladium Atrium, Lower Parel, Mumbai 400013",
            "phone": "+91 22 4099 7100",
            "rating": 4.8,
            "amenities": ["4DX", "Recliner", "Lounge Dining", "Wheelchair Access", "Parking"],
            "screens": [
                {
                    "screen_id": "scr-obs-1",
                    "name": "Audi 1 · 4DX Extreme",
                    "format": "4DX",
                    "rows": ["A", "B", "C", "D", "E", "F"],
                    "cols": 8,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D"], "silver": ["E", "F"]},
                },
                {
                    "screen_id": "scr-obs-2",
                    "name": "Audi 2 · Velvet Gold",
                    "format": "2D",
                    "rows": ["A", "B", "C", "D", "E", "F"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D"], "silver": ["E", "F"]},
                },
            ],
            "created_at": now_iso,
        },
        {
            "theatre_id": "th-nova-blr",
            "name": "Nova Multiplex",
            "city": "Bengaluru",
            "area": "Indiranagar",
            "address": "100 Feet Road, HAL 2nd Stage, Indiranagar, Bengaluru 560038",
            "phone": "+91 80 4421 8810",
            "rating": 4.8,
            "amenities": ["IMAX", "Dolby Atmos", "Parking", "Food Court", "Wheelchair Access"],
            "screens": [
                {
                    "screen_id": "scr-nov-1",
                    "name": "Audi 1 · Nova IMAX",
                    "format": "IMAX",
                    "rows": ["A", "B", "C", "D", "E", "F", "G"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D", "E"], "silver": ["F", "G"]},
                },
                {
                    "screen_id": "scr-nov-2",
                    "name": "Audi 2 · Atmos Hall",
                    "format": "Dolby Atmos",
                    "rows": ["A", "B", "C", "D", "E", "F"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D"], "silver": ["E", "F"]},
                },
            ],
            "created_at": now_iso,
        },
        {
            "theatre_id": "th-imperial-del",
            "name": "Imperial Cinema Club",
            "city": "Delhi",
            "area": "Saket",
            "address": "Select District Wing, Saket, New Delhi 110017",
            "phone": "+91 11 4901 6640",
            "rating": 4.7,
            "amenities": ["Dolby Atmos", "Recliner", "Valet Parking", "Artisan Popcorn Bar"],
            "screens": [
                {
                    "screen_id": "scr-imp-1",
                    "name": "Audi 1 · Royal Atmos",
                    "format": "Dolby Atmos",
                    "rows": ["A", "B", "C", "D", "E", "F", "G"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D", "E"], "silver": ["F", "G"]},
                },
                {
                    "screen_id": "scr-imp-2",
                    "name": "Audi 2 · Classic Premiere",
                    "format": "2D",
                    "rows": ["A", "B", "C", "D", "E", "F"],
                    "cols": 10,
                    "seat_tiers": {"platinum": ["A", "B"], "gold": ["C", "D"], "silver": ["E", "F"]},
                },
            ],
            "created_at": now_iso,
        },
    ]

    shows: List[Dict[str, Any]] = []
    screen_lookup = {
        (th["theatre_id"], sc["screen_id"]): (th, sc)
        for th in theatres
        for sc in th["screens"]
    }

    schedule_plan = [
        # (movie_id, theatre_id, screen_id, fmt, lang, times, base_prices, sample_booked)
        ("mov-solaris", "th-lumiere-mum", "scr-lum-1", "IMAX 3D", "English", ["11:15 AM", "03:30 PM", "07:45 PM"], {"platinum": 480, "gold": 340, "silver": 220}, ["C4", "C5", "C6", "D5", "D6", "B3", "B4"]),
        ("mov-solaris", "th-nova-blr", "scr-nov-1", "IMAX", "English", ["02:00 PM", "06:30 PM"], {"platinum": 460, "gold": 320, "silver": 210}, ["D4", "D5", "E6"]),
        ("mov-solaris", "th-imperial-del", "scr-imp-1", "Dolby Atmos", "English", ["04:15 PM", "08:30 PM"], {"platinum": 450, "gold": 300, "silver": 200}, ["B5", "B6", "C7"]),

        ("mov-citadel", "th-lumiere-mum", "scr-lum-2", "Dolby Atmos", "Hindi", ["01:00 PM", "05:45 PM", "09:30 PM"], {"platinum": 440, "gold": 310, "silver": 195}, ["A4", "A5", "C3", "C4", "D4", "D5", "E5"]),
        ("mov-citadel", "th-obsidian-mum", "scr-obs-1", "4DX", "Hindi", ["12:30 PM", "06:15 PM"], {"platinum": 540, "gold": 390, "silver": 280}, ["C2", "C3", "D4", "D5"]),
        ("mov-citadel", "th-imperial-del", "scr-imp-1", "Dolby Atmos", "Hindi", ["01:15 PM", "06:00 PM"], {"platinum": 420, "gold": 290, "silver": 190}, ["C5", "C6", "D5"]),

        ("mov-neon", "th-obsidian-mum", "scr-obs-2", "2D", "English", ["03:15 PM", "08:00 PM"], {"platinum": 380, "gold": 260, "silver": 170}, ["B4", "B5", "D7", "D8"]),
        ("mov-neon", "th-nova-blr", "scr-nov-2", "Dolby Atmos", "English", ["05:00 PM", "09:15 PM"], {"platinum": 400, "gold": 280, "silver": 180}, ["C4", "C5", "C6"]),

        ("mov-amalfi", "th-obsidian-mum", "scr-obs-2", "2D", "English", ["11:45 AM", "05:30 PM"], {"platinum": 360, "gold": 250, "silver": 165}, ["A2", "A3", "B6", "B7"]),
        ("mov-amalfi", "th-imperial-del", "scr-imp-2", "2D", "English", ["03:00 PM", "07:15 PM"], {"platinum": 350, "gold": 240, "silver": 160}, ["C4", "C5"]),

        ("mov-apex", "th-obsidian-mum", "scr-obs-1", "4DX", "English", ["03:45 PM", "09:00 PM"], {"platinum": 560, "gold": 410, "silver": 295}, ["B3", "B4", "C5", "C6", "D2"]),
        ("mov-apex", "th-nova-blr", "scr-nov-1", "IMAX", "English", ["11:30 AM", "09:00 PM"], {"platinum": 470, "gold": 330, "silver": 220}, ["D3", "D4", "E4", "E5"]),

        ("mov-monsoon", "th-lumiere-mum", "scr-lum-2", "Dolby Atmos", "Hindi", ["10:30 AM", "03:00 PM"], {"platinum": 410, "gold": 290, "silver": 185}, ["B5", "B6", "C2", "C3"]),
        ("mov-monsoon", "th-nova-blr", "scr-nov-2", "Dolby Atmos", "Hindi", ["01:30 PM", "07:00 PM"], {"platinum": 390, "gold": 270, "silver": 175}, ["D5", "D6"]),
        ("mov-monsoon", "th-imperial-del", "scr-imp-2", "2D", "Hindi", ["12:15 PM", "05:00 PM"], {"platinum": 340, "gold": 230, "silver": 150}, ["C3", "C4", "D6"]),
    ]

    show_counter = 1
    for movie_id, theatre_id, screen_id, fmt, lang, times, prices, seed_booked in schedule_plan:
        th, sc = screen_lookup[(theatre_id, screen_id)]
        total_seats = len(sc["rows"]) * sc["cols"]
        for day_idx, show_date in enumerate(dates):
            for time_idx, show_time in enumerate(times):
                # Vary occupancy naturally across dates
                if day_idx == 0:
                    booked = list(seed_booked)
                elif day_idx == 1 and time_idx % 2 == 0:
                    booked = list(seed_booked[: max(2, len(seed_booked) - 2)])
                else:
                    booked = list(seed_booked[:2]) if time_idx == 0 else []

                shows.append(
                    {
                        "show_id": f"shw-{show_counter:04d}",
                        "movie_id": movie_id,
                        "theatre_id": theatre_id,
                        "theatre_name": th["name"],
                        "city": th["city"],
                        "screen_id": screen_id,
                        "screen_name": sc["name"],
                        "show_date": show_date,
                        "show_time": show_time,
                        "start_time": parse_start_datetime(show_date, show_time),
                        "format": fmt,
                        "language": lang,
                        "prices": prices,
                        "booked_seats": booked,
                        "total_seats": total_seats,
                        "status": "sold_out" if len(booked) >= total_seats else "active",
                        "created_at": now_iso,
                    }
                )
                show_counter += 1

    # Demo Users (hashed passwords — never plaintext)
    users = [
        {
            "user_id": "usr-admin-01",
            "email": "admin@moviemagic.local",
            "name": "Movie Magic Admin",
            "phone": "+91 98200 10001",
            "password_hash": generate_password_hash("Admin@123", method="pbkdf2:sha256"),
            "role": "admin",
            "city": "Mumbai",
            "watchlist": ["mov-solaris", "mov-citadel"],
            "reminders": [],
            "created_at": now_iso,
        },
        {
            "user_id": "usr-demo-01",
            "email": "demo@moviemagic.local",
            "name": "Aarav Kapoor",
            "phone": "+91 98201 44520",
            "password_hash": generate_password_hash("Demo@123", method="pbkdf2:sha256"),
            "role": "customer",
            "city": "Mumbai",
            "watchlist": ["mov-starship", "mov-neon"],
            "reminders": ["mov-starship"],
            "created_at": now_iso,
        },
    ]

    # Sample booking referencing first Solaris Horizon evening show
    sample_show = next(
        (s for s in shows if s["movie_id"] == "mov-solaris" and s["show_date"] == dates[0] and s["show_time"] == "07:45 PM"),
        shows[0],
    )
    sample_seats = ["C5", "C6"]
    for seat in sample_seats:
        if seat not in sample_show["booked_seats"]:
            sample_show["booked_seats"].append(seat)

    sample_booking_id = "bkg-seed-001"
    bookings = [
        {
            "booking_id": sample_booking_id,
            "booking_code": "MM-SOL91A",
            "user_id": "usr-demo-01",
            "customer_name": "Aarav Kapoor",
            "customer_email": "demo@moviemagic.local",
            "customer_phone": "+91 98201 44520",
            "show_id": sample_show["show_id"],
            "movie_id": "mov-solaris",
            "movie_title": "Solaris Horizon",
            "movie_poster": "/static/images/poster_solaris.jpg",
            "theatre_id": sample_show["theatre_id"],
            "theatre_name": sample_show["theatre_name"],
            "city": sample_show["city"],
            "screen_name": sample_show["screen_name"],
            "show_date": sample_show["show_date"],
            "show_time": sample_show["show_time"],
            "format": sample_show["format"],
            "language": sample_show["language"],
            "seats": sample_seats,
            "snacks": [
                {
                    "snack_id": "snk-popcorn",
                    "name": "Caramel Popcorn Combo",
                    "price": 320,
                    "qty": 1,
                    "line_total": 320,
                }
            ],
            "promo_code": "MAGIC10",
            "tickets_subtotal": 680,
            "snacks_subtotal": 320,
            "subtotal": 1000,
            "discount": 100,
            "convenience_fee": 64,
            "tax": 12,
            "total_amount": 976,
            "payment_method": "UPI",
            "payment_status": "paid",
            "status": "confirmed",
            "refund_amount": 0,
            "created_at": now_iso,
            "cancelled_at": None,
        }
    ]

    # Sample second booking for analytics realism
    sample_show_2 = next(
        (s for s in shows if s["movie_id"] == "mov-citadel" and s["show_date"] == dates[0]),
        shows[1],
    )
    bookings.append(
        {
            "booking_id": "bkg-seed-002",
            "booking_code": "MM-CIT44K",
            "user_id": "guest",
            "customer_name": "Priya Nair",
            "customer_email": "priya.nair@example.com",
            "customer_phone": "+91 98111 77889",
            "show_id": sample_show_2["show_id"],
            "movie_id": "mov-citadel",
            "movie_title": "Citadel of Embers",
            "movie_poster": "/static/images/poster_citadel.jpg",
            "theatre_id": sample_show_2["theatre_id"],
            "theatre_name": sample_show_2["theatre_name"],
            "city": sample_show_2["city"],
            "screen_name": sample_show_2["screen_name"],
            "show_date": sample_show_2["show_date"],
            "show_time": sample_show_2["show_time"],
            "format": sample_show_2["format"],
            "language": sample_show_2["language"],
            "seats": ["D4", "D5"],
            "snacks": [],
            "promo_code": "",
            "tickets_subtotal": 620,
            "snacks_subtotal": 0,
            "subtotal": 620,
            "discount": 0,
            "convenience_fee": 64,
            "tax": 12,
            "total_amount": 696,
            "payment_method": "Card",
            "payment_status": "paid",
            "status": "confirmed",
            "refund_amount": 0,
            "created_at": now_iso,
            "cancelled_at": None,
        }
    )

    reviews = [
        {
            "movie_id": "mov-solaris",
            "review_id": "rev-sol-1",
            "user_id": "usr-demo-01",
            "user_name": "Aarav Kapoor",
            "rating": 9,
            "title": "IMAX magic at its finest",
            "comment": "The solar ring eclipse sequence genuinely gave me chills. Sound design in Dolby Atmos is unreal.",
            "verified_booking": True,
            "created_at": now_iso,
        },
        {
            "movie_id": "mov-solaris",
            "review_id": "rev-sol-2",
            "user_id": "usr-guest-r1",
            "user_name": "Neha Joshi",
            "rating": 10,
            "title": "Pure theatrical spectacle",
            "comment": "Rarely does a sci-fi epic balance heart and visual scale this effortlessly. Book center row seats!",
            "verified_booking": False,
            "created_at": now_iso,
        },
        {
            "movie_id": "mov-citadel",
            "review_id": "rev-cit-1",
            "user_id": "usr-guest-r2",
            "user_name": "Rohan Verma",
            "rating": 9,
            "title": "Sweeping fantasy world-building",
            "comment": "Every frame looks painted in amber and gold. The bridge battle alone is worth watching twice.",
            "verified_booking": True,
            "created_at": now_iso,
        },
        {
            "movie_id": "mov-neon",
            "review_id": "rev-neo-1",
            "user_id": "usr-guest-r3",
            "user_name": "Kavya Rao",
            "rating": 9,
            "title": "Razor-sharp neo-noir thriller",
            "comment": "Rain, neon reflections, haunting synth score, and a third-act twist I never saw coming.",
            "verified_booking": False,
            "created_at": now_iso,
        },
        {
            "movie_id": "mov-monsoon",
            "review_id": "rev-mon-1",
            "user_id": "usr-guest-r4",
            "user_name": "Anjali Sen",
            "rating": 9,
            "title": "Warm, soulful, unforgettable",
            "comment": "Felt like a love letter to classic Mumbai cinema halls. Left the theatre smiling through tears.",
            "verified_booking": True,
            "created_at": now_iso,
        },
    ]

    notifications = [
        {
            "notification_id": "ntf-seed-001",
            "event_type": "BOOKING_CONFIRMED",
            "subject": "Booking Confirmed · Solaris Horizon (MM-SOL91A)",
            "message": (
                f"Your tickets for Solaris Horizon at {sample_show['theatre_name']} "
                f"({sample_show['show_date']} · {sample_show['show_time']}) are confirmed! "
                "Seats: C5, C6. Total Paid: ₹976."
            ),
            "recipient_email": "demo@moviemagic.local",
            "user_id": "usr-demo-01",
            "booking_id": sample_booking_id,
            "movie_id": "mov-solaris",
            "channel": "local_simulation",
            "sns_message_id": "sim-seed-001",
            "status": "simulated",
            "created_at": now_iso,
        },
        {
            "notification_id": "ntf-seed-002",
            "event_type": "COMING_SOON_REMINDER",
            "subject": "Release Reminder Set · The Skyward Library",
            "message": "We will notify you on Amazon SNS the moment advance bookings open for The Skyward Library.",
            "recipient_email": "demo@moviemagic.local",
            "user_id": "usr-demo-01",
            "booking_id": None,
            "movie_id": "mov-starship",
            "channel": "local_simulation",
            "sns_message_id": "sim-seed-002",
            "status": "simulated",
            "created_at": now_iso,
        },
    ]

    return {
        "movies": movies,
        "theatres": theatres,
        "shows": shows,
        "bookings": bookings,
        "users": users,
        "reviews": reviews,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Data Access Layer (Clean Separation: Local JSON Mode vs AWS DynamoDB + SNS)
# ---------------------------------------------------------------------------
class MovieMagicStore:
    """Unified repository supporting AWS Mode (DynamoDB + SNS) and Local Demo Mode."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.mode = "local"
        self.mode_reason = "Initialized in Local Demo Mode"
        self.dynamodb = None
        self.sns = None
        self.tables: Dict[str, Any] = {}
        self._local_data: Dict[str, List[Dict[str, Any]]] = {}
        self._initialize()

    def _initialize(self) -> None:
        if APP_MODE_CONFIG == "local":
            self.mode = "local"
            self.mode_reason = "APP_MODE=local (using persistent instance/demo_data.json)"
            self._init_local()
            return

        # Attempt AWS initialization using Boto3 default credential provider chain ONLY
        if self._try_init_aws():
            self.mode = "aws"
            self.mode_reason = f"Connected to Amazon DynamoDB & SNS in {AWS_REGION} via IAM credential chain"
            logger.info("Movie Magic started in AWS CLOUD MODE (%s)", AWS_REGION)
            return

        if APP_MODE_CONFIG == "aws":
            # In strict aws mode we still surface clear error while avoiding silent key hardcoding
            logger.error("APP_MODE=aws requested, but AWS resources were unreachable: %s", self.mode_reason)
            self.mode = "aws_degraded"
            return

        self.mode = "local"
        logger.info("Falling back to LOCAL DEMO MODE (%s)", self.mode_reason)
        self._init_local()

    def _try_init_aws(self) -> bool:
        try:
            boto_cfg = BotoConfig(
                region_name=AWS_REGION,
                connect_timeout=2,
                read_timeout=3,
                retries={"max_attempts": 1, "mode": "standard"},
            )
            session_aws = boto3.Session(region_name=AWS_REGION)
            credentials = session_aws.get_credentials()
            if credentials is None:
                self.mode_reason = "No AWS IAM credentials found in default provider chain; using Local Demo Mode"
                return False

            dynamodb_client = session_aws.client("dynamodb", config=boto_cfg)
            # Lightweight connectivity check on core Movies table
            dynamodb_client.describe_table(TableName=TABLES["movies"])

            self.dynamodb = session_aws.resource("dynamodb", config=boto_cfg)
            self.tables = {name: self.dynamodb.Table(tbl) for name, tbl in TABLES.items()}
            self.sns = session_aws.client("sns", config=boto_cfg)
            return True
        except (NoCredentialsError, PartialCredentialsError):
            self.mode_reason = "No AWS credentials detected (attach IAM Instance Profile on EC2)"
            return False
        except EndpointConnectionError:
            self.mode_reason = f"Unable to reach AWS DynamoDB endpoint in {AWS_REGION}"
            return False
        except ClientError as exc:
            err_code = exc.response.get("Error", {}).get("Code", "ClientError")
            self.mode_reason = f"AWS DynamoDB check failed ({err_code})"
            return False
        except BotoCoreError as exc:
            self.mode_reason = f"AWS SDK error: {exc}"
            return False
        except Exception as exc:
            self.mode_reason = f"Unexpected AWS init issue: {exc}"
            return False

    def _init_local(self) -> None:
        with self._lock:
            if LOCAL_DB_PATH.exists():
                try:
                    raw = json.loads(LOCAL_DB_PATH.read_text(encoding="utf-8"))
                    if isinstance(raw, dict) and all(k in raw for k in TABLES):
                        self._local_data = raw
                        logger.info("Loaded persistent local demo database from %s", LOCAL_DB_PATH)
                        return
                except (OSError, json.JSONDecodeError) as exc:
                    logger.warning("Corrupt local DB, regenerating seed data: %s", exc)
            self._local_data = build_seed_data()
            self._save_local()
            logger.info("Seeded fresh local demo database at %s", LOCAL_DB_PATH)

    def _save_local(self) -> None:
        """Atomic write to instance/demo_data.json so restarts always preserve state."""
        tmp_path = LOCAL_DB_PATH.with_suffix(".json.tmp")
        payload = json.dumps(self._local_data, indent=2, ensure_ascii=False)
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, LOCAL_DB_PATH)

    def _ensure_aws_ready(self) -> None:
        if self.mode == "aws_degraded":
            raise RuntimeError(
                f"AWS mode is configured but unavailable ({self.mode_reason}). "
                "Verify EC2 IAM role, DynamoDB tables, and AWS_REGION."
            )

    @property
    def is_aws(self) -> bool:
        return self.mode == "aws"

    def _scan_all_aws(self, table_key: str) -> List[Dict[str, Any]]:
        self._ensure_aws_ready()
        table = self.tables[table_key]
        items: List[Dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [from_dynamo(item) for item in items]

    # ---------- Movies ----------
    def list_movies(self) -> List[Dict[str, Any]]:
        if self.is_aws:
            return self._scan_all_aws("movies")
        self._ensure_aws_ready()
        with self._lock:
            return copy.deepcopy(self._local_data["movies"])

    def get_movie(self, movie_id: str) -> Optional[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["movies"].get_item(Key={"movie_id": movie_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        self._ensure_aws_ready()
        with self._lock:
            for item in self._local_data["movies"]:
                if item["movie_id"] == movie_id:
                    return copy.deepcopy(item)
            return None

    def save_movie(self, movie: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["movies"].put_item(Item=to_dynamo(movie))
            return movie
        self._ensure_aws_ready()
        with self._lock:
            movies = self._local_data["movies"]
            for idx, existing in enumerate(movies):
                if existing["movie_id"] == movie["movie_id"]:
                    movies[idx] = copy.deepcopy(movie)
                    self._save_local()
                    return movie
            movies.insert(0, copy.deepcopy(movie))
            self._save_local()
            return movie

    def delete_movie(self, movie_id: str) -> bool:
        if self.is_aws:
            existing = self.get_movie(movie_id)
            if not existing:
                return False
            self.tables["movies"].delete_item(Key={"movie_id": movie_id})
            return True
        self._ensure_aws_ready()
        with self._lock:
            before = len(self._local_data["movies"])
            self._local_data["movies"] = [m for m in self._local_data["movies"] if m["movie_id"] != movie_id]
            if len(self._local_data["movies"]) == before:
                return False
            self._local_data["shows"] = [s for s in self._local_data["shows"] if s["movie_id"] != movie_id]
            self._save_local()
            return True

    # ---------- Theatres ----------
    def list_theatres(self) -> List[Dict[str, Any]]:
        if self.is_aws:
            return self._scan_all_aws("theatres")
        self._ensure_aws_ready()
        with self._lock:
            return copy.deepcopy(self._local_data["theatres"])

    def get_theatre(self, theatre_id: str) -> Optional[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["theatres"].get_item(Key={"theatre_id": theatre_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        self._ensure_aws_ready()
        with self._lock:
            for th in self._local_data["theatres"]:
                if th["theatre_id"] == theatre_id:
                    return copy.deepcopy(th)
            return None

    def save_theatre(self, theatre: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["theatres"].put_item(Item=to_dynamo(theatre))
            return theatre
        self._ensure_aws_ready()
        with self._lock:
            theatres = self._local_data["theatres"]
            for idx, existing in enumerate(theatres):
                if existing["theatre_id"] == theatre["theatre_id"]:
                    theatres[idx] = copy.deepcopy(theatre)
                    self._save_local()
                    return theatre
            theatres.append(copy.deepcopy(theatre))
            self._save_local()
            return theatre

    def delete_theatre(self, theatre_id: str) -> bool:
        if self.is_aws:
            existing = self.get_theatre(theatre_id)
            if not existing:
                return False
            self.tables["theatres"].delete_item(Key={"theatre_id": theatre_id})
            return True
        self._ensure_aws_ready()
        with self._lock:
            before = len(self._local_data["theatres"])
            self._local_data["theatres"] = [t for t in self._local_data["theatres"] if t["theatre_id"] != theatre_id]
            if len(self._local_data["theatres"]) == before:
                return False
            self._local_data["shows"] = [s for s in self._local_data["shows"] if s["theatre_id"] != theatre_id]
            self._save_local()
            return True

    # ---------- Shows ----------
    def list_shows(
        self,
        movie_id: Optional[str] = None,
        theatre_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        if self.is_aws:
            table = self.tables["shows"]
            if movie_id:
                try:
                    resp = table.query(
                        IndexName="movie_id-start_time-index",
                        KeyConditionExpression=Key("movie_id").eq(movie_id),
                    )
                    return [from_dynamo(x) for x in resp.get("Items", [])]
                except ClientError:
                    pass
            if theatre_id:
                try:
                    resp = table.query(
                        IndexName="theatre_id-show_date-index",
                        KeyConditionExpression=Key("theatre_id").eq(theatre_id),
                    )
                    return [from_dynamo(x) for x in resp.get("Items", [])]
                except ClientError:
                    pass
            items = self._scan_all_aws("shows")
        else:
            self._ensure_aws_ready()
            with self._lock:
                items = copy.deepcopy(self._local_data["shows"])

        if movie_id:
            items = [s for s in items if s.get("movie_id") == movie_id]
        if theatre_id:
            items = [s for s in items if s.get("theatre_id") == theatre_id]
        items.sort(key=lambda s: s.get("start_time", ""))
        return items

    def get_show(self, show_id: str) -> Optional[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["shows"].get_item(Key={"show_id": show_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        self._ensure_aws_ready()
        with self._lock:
            for sh in self._local_data["shows"]:
                if sh["show_id"] == show_id:
                    return copy.deepcopy(sh)
            return None

    def save_show(self, show: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["shows"].put_item(Item=to_dynamo(show))
            return show
        self._ensure_aws_ready()
        with self._lock:
            shows = self._local_data["shows"]
            for idx, existing in enumerate(shows):
                if existing["show_id"] == show["show_id"]:
                    shows[idx] = copy.deepcopy(show)
                    self._save_local()
                    return show
            shows.append(copy.deepcopy(show))
            self._save_local()
            return show

    def delete_show(self, show_id: str) -> bool:
        if self.is_aws:
            existing = self.get_show(show_id)
            if not existing:
                return False
            self.tables["shows"].delete_item(Key={"show_id": show_id})
            return True
        self._ensure_aws_ready()
        with self._lock:
            before = len(self._local_data["shows"])
            self._local_data["shows"] = [s for s in self._local_data["shows"] if s["show_id"] != show_id]
            if len(self._local_data["shows"]) == before:
                return False
            self._save_local()
            return True

    def reserve_seats_and_create_booking(
        self, show_id: str, seats: List[str], booking: Dict[str, Any]
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """Atomically validates & locks requested seats and saves the booking record."""
        if self.is_aws:
            self._ensure_aws_ready()
            table_shows = self.tables["shows"]
            table_bookings = self.tables["bookings"]
            show = self.get_show(show_id)
            if not show:
                return None, "Show not found."
            if show.get("status") == "cancelled":
                return None, "This show has been cancelled."

            cond_parts = ["attribute_exists(show_id)", "#st <> :cancelled"]
            expr_names = {"#st": "status"}
            expr_values: Dict[str, Any] = {
                ":empty": [],
                ":new_seats": seats,
                ":cancelled": "cancelled",
            }
            for idx, seat in enumerate(seats):
                key = f":s{idx}"
                expr_values[key] = seat
                cond_parts.append(f"(attribute_not_exists(booked_seats) OR NOT contains(booked_seats, {key}))")
            cond_expr = " AND ".join(cond_parts)
            try:
                resp = table_shows.update_item(
                    Key={"show_id": show_id},
                    UpdateExpression="SET booked_seats = list_append(if_not_exists(booked_seats, :empty), :new_seats)",
                    ConditionExpression=cond_expr,
                    ExpressionAttributeNames=expr_names,
                    ExpressionAttributeValues=expr_values,
                    ReturnValues="ALL_NEW",
                )
                updated_show = from_dynamo(resp.get("Attributes", {}))
                if len(updated_show.get("booked_seats", [])) >= safe_int(updated_show.get("total_seats"), 60):
                    table_shows.update_item(
                        Key={"show_id": show_id},
                        UpdateExpression="SET #st = :sold",
                        ExpressionAttributeNames={"#st": "status"},
                        ExpressionAttributeValues={":sold": "sold_out"},
                    )
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                    return None, "One or more selected seats were just booked by another guest. Please reselect."
                raise

            try:
                table_bookings.put_item(Item=to_dynamo(booking))
                return booking, None
            except Exception:
                # Compensating release on booking persistence failure
                self.release_seats_from_show(show_id, seats)
                raise

        self._ensure_aws_ready()
        with self._lock:
            target_show = None
            for sh in self._local_data["shows"]:
                if sh["show_id"] == show_id:
                    target_show = sh
                    break
            if not target_show:
                return None, "Show not found."
            if target_show.get("status") == "cancelled":
                return None, "This show has been cancelled."

            existing_booked = set(target_show.get("booked_seats", []))
            conflict = [s for s in seats if s in existing_booked]
            if conflict:
                return None, f"Seat(s) already booked: {', '.join(conflict)}. Please choose other seats."

            target_show["booked_seats"] = list(target_show.get("booked_seats", [])) + list(seats)
            if len(target_show["booked_seats"]) >= safe_int(target_show.get("total_seats"), 60):
                target_show["status"] = "sold_out"

            self._local_data["bookings"].insert(0, copy.deepcopy(booking))
            self._save_local()
            return copy.deepcopy(booking), None

    def release_seats_from_show(self, show_id: str, seats_to_release: List[str]) -> None:
        release_set = set(seats_to_release)
        if self.is_aws:
            show = self.get_show(show_id)
            if not show:
                return
            remaining = [s for s in show.get("booked_seats", []) if s not in release_set]
            new_status = show.get("status", "active")
            if new_status == "sold_out" and len(remaining) < safe_int(show.get("total_seats"), 60):
                new_status = "active"
            self.tables["shows"].update_item(
                Key={"show_id": show_id},
                UpdateExpression="SET booked_seats = :rem, #st = :st",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":rem": remaining, ":st": new_status},
            )
            return

        self._ensure_aws_ready()
        with self._lock:
            for sh in self._local_data["shows"]:
                if sh["show_id"] == show_id:
                    remaining = [s for s in sh.get("booked_seats", []) if s not in release_set]
                    sh["booked_seats"] = remaining
                    if sh.get("status") == "sold_out" and len(remaining) < safe_int(sh.get("total_seats"), 60):
                        sh["status"] = "active"
                    self._save_local()
                    break

    # ---------- Bookings ----------
    def list_bookings(self, user_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if self.is_aws:
            table = self.tables["bookings"]
            if user_id:
                try:
                    resp = table.query(
                        IndexName="user_id-created_at-index",
                        KeyConditionExpression=Key("user_id").eq(user_id),
                        ScanIndexForward=False,
                    )
                    return [from_dynamo(x) for x in resp.get("Items", [])]
                except ClientError:
                    pass
            items = self._scan_all_aws("bookings")
        else:
            self._ensure_aws_ready()
            with self._lock:
                items = copy.deepcopy(self._local_data["bookings"])

        if user_id:
            items = [b for b in items if b.get("user_id") == user_id]
        items.sort(key=lambda b: b.get("created_at", ""), reverse=True)
        return items

    def get_booking(self, booking_id: str) -> Optional[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["bookings"].get_item(Key={"booking_id": booking_id})
            item = resp.get("Item")
            if item:
                return from_dynamo(item)
            if booking_id.upper().startswith("MM-"):
                target_code = booking_id.upper()
                for b in self._scan_all_aws("bookings"):
                    if b.get("booking_code", "").upper() == target_code:
                        return b
            return None
        self._ensure_aws_ready()
        with self._lock:
            for b in self._local_data["bookings"]:
                if b["booking_id"] == booking_id or b.get("booking_code") == booking_id.upper():
                    return copy.deepcopy(b)
            return None

    def save_booking(self, booking: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["bookings"].put_item(Item=to_dynamo(booking))
            return booking
        self._ensure_aws_ready()
        with self._lock:
            items = self._local_data["bookings"]
            for idx, existing in enumerate(items):
                if existing["booking_id"] == booking["booking_id"]:
                    items[idx] = copy.deepcopy(booking)
                    self._save_local()
                    return booking
            items.insert(0, copy.deepcopy(booking))
            self._save_local()
            return booking

    # ---------- Users ----------
    def list_users(self) -> List[Dict[str, Any]]:
        if self.is_aws:
            return self._scan_all_aws("users")
        self._ensure_aws_ready()
        with self._lock:
            return copy.deepcopy(self._local_data["users"])

    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["users"].get_item(Key={"user_id": user_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        self._ensure_aws_ready()
        with self._lock:
            for u in self._local_data["users"]:
                if u["user_id"] == user_id:
                    return copy.deepcopy(u)
            return None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        normalized = (email or "").strip().lower()
        if self.is_aws:
            table = self.tables["users"]
            try:
                resp = table.query(
                    IndexName="email-index",
                    KeyConditionExpression=Key("email").eq(normalized),
                )
                items = resp.get("Items", [])
                return from_dynamo(items[0]) if items else None
            except ClientError:
                for u in self._scan_all_aws("users"):
                    if u.get("email", "").lower() == normalized:
                        return u
                return None
        self._ensure_aws_ready()
        with self._lock:
            for u in self._local_data["users"]:
                if u.get("email", "").lower() == normalized:
                    return copy.deepcopy(u)
            return None

    def save_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["users"].put_item(Item=to_dynamo(user))
            return user
        self._ensure_aws_ready()
        with self._lock:
            users = self._local_data["users"]
            for idx, existing in enumerate(users):
                if existing["user_id"] == user["user_id"]:
                    users[idx] = copy.deepcopy(user)
                    self._save_local()
                    return user
            users.append(copy.deepcopy(user))
            self._save_local()
            return user

    # ---------- Reviews ----------
    def list_reviews(self, movie_id: str) -> List[Dict[str, Any]]:
        if self.is_aws:
            resp = self.tables["reviews"].query(KeyConditionExpression=Key("movie_id").eq(movie_id))
            items = [from_dynamo(x) for x in resp.get("Items", [])]
        else:
            self._ensure_aws_ready()
            with self._lock:
                items = [copy.deepcopy(r) for r in self._local_data["reviews"] if r["movie_id"] == movie_id]
        items.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return items

    def save_review(self, review: Dict[str, Any]) -> Dict[str, Any]:
        if self.is_aws:
            self.tables["reviews"].put_item(Item=to_dynamo(review))
            return review
        self._ensure_aws_ready()
        with self._lock:
            self._local_data["reviews"].insert(0, copy.deepcopy(review))
            self._save_local()
            return review

    def delete_review(self, movie_id: str, review_id: str) -> bool:
        if self.is_aws:
            self.tables["reviews"].delete_item(Key={"movie_id": movie_id, "review_id": review_id})
            return True
        self._ensure_aws_ready()
        with self._lock:
            before = len(self._local_data["reviews"])
            self._local_data["reviews"] = [
                r
                for r in self._local_data["reviews"]
                if not (r["movie_id"] == movie_id and r["review_id"] == review_id)
            ]
            if len(self._local_data["reviews"]) == before:
                return False
            self._save_local()
            return True

    # ---------- Notifications (Amazon SNS + Local Simulation Log) ----------
    def list_notifications(self, user_id: Optional[str] = None, is_admin: bool = False) -> List[Dict[str, Any]]:
        if self.is_aws:
            items = self._scan_all_aws("notifications")
        else:
            self._ensure_aws_ready()
            with self._lock:
                items = copy.deepcopy(self._local_data["notifications"])
        if not is_admin:
            if user_id:
                items = [n for n in items if n.get("user_id") in (user_id, "all", None)]
            else:
                items = [n for n in items if n.get("user_id") == "all"]
        items.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return items

    def publish_notification(
        self,
        event_type: str,
        subject: str,
        message: str,
        recipient_email: str = "",
        user_id: Optional[str] = None,
        booking_id: Optional[str] = None,
        movie_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Publish to Amazon SNS when in AWS mode with SNS_TOPIC_ARN; otherwise simulate & persist locally."""
        notif_id = make_id("ntf")
        channel = "local_simulation"
        sns_message_id = f"sim-{uuid.uuid4().hex[:10]}"
        status = "simulated"

        if self.is_aws and self.sns and SNS_TOPIC_ARN:
            try:
                resp = self.sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "recipient_email": {
                            "DataType": "String",
                            "StringValue": recipient_email or "all@moviemagic.local",
                        },
                    },
                )
                channel = "aws_sns"
                sns_message_id = resp.get("MessageId", "")
                status = "delivered"
                logger.info("SNS Published [%s] id=%s subject=%s", event_type, sns_message_id, subject)
            except (ClientError, BotoCoreError) as exc:
                channel = "aws_sns"
                sns_message_id = ""
                status = f"failed: {exc.__class__.__name__}"
                logger.error("SNS Publish failed for %s: %s", event_type, exc)
        else:
            logger.info("[LOCAL SNS SIM] %s | %s | to=%s | %s", event_type, subject, recipient_email or "broadcast", message)

        record = {
            "notification_id": notif_id,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "recipient_email": recipient_email,
            "user_id": user_id,
            "booking_id": booking_id,
            "movie_id": movie_id,
            "channel": channel,
            "sns_message_id": sns_message_id,
            "status": status,
            "created_at": utc_now_iso(),
        }

        if self.is_aws:
            try:
                self.tables["notifications"].put_item(Item=to_dynamo(record))
            except Exception as exc:
                logger.warning("Could not persist notification log to DynamoDB: %s", exc)
        else:
            with self._lock:
                self._local_data["notifications"].insert(0, copy.deepcopy(record))
                self._save_local()
        return record


# ---------------------------------------------------------------------------
# Flask App Initialization
# ---------------------------------------------------------------------------
app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["JSON_SORT_KEYS"] = False
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

store = MovieMagicStore()


# ---------------------------------------------------------------------------
# Auth & Request Utilities
# ---------------------------------------------------------------------------
def get_current_user() -> Optional[Dict[str, Any]]:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        return store.get_user(uid)
    except Exception:
        return None


def login_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Please sign in to continue."}), 401
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required."}), 401
            return redirect(url_for("auth_page", next=request.path))
        if user.get("role") != "admin":
            if request.path.startswith("/api/"):
                return jsonify({"error": "Admin privileges required."}), 403
            return render_template("error.html", code=403, title="Admin Access Required", message="This studio is reserved for cinema administrators."), 403
        return fn(*args, **kwargs)

    return wrapper


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    user = get_current_user()
    notif_count = 0
    try:
        if user:
            notif_count = len(store.list_notifications(user["user_id"], is_admin=(user.get("role") == "admin")))
    except Exception:
        notif_count = 0
    return {
        "current_user": public_user(user),
        "app_mode": store.mode,
        "aws_region": AWS_REGION,
        "default_city": session.get("city", DEFAULT_CITY),
        "notif_count": min(notif_count, 99),
        "current_year": dt.date.today().year,
    }


def enrich_show(show: Dict[str, Any], movie_map: Optional[Dict[str, Dict[str, Any]]] = None, theatre_map: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    item = copy.deepcopy(show)
    booked_count = len(item.get("booked_seats", []))
    total_seats = max(1, safe_int(item.get("total_seats"), 60))
    item["available_seats"] = max(0, total_seats - booked_count)
    item["occupancy_pct"] = round((booked_count / total_seats) * 100)
    if movie_map and item.get("movie_id") in movie_map:
        mv = movie_map[item["movie_id"]]
        item["movie_title"] = mv.get("title", "")
        item["movie_poster"] = mv.get("poster_url", "")
        item["movie_certificate"] = mv.get("certificate", "")
        item["movie_duration"] = mv.get("duration_min", 120)
    if theatre_map and item.get("theatre_id") in theatre_map:
        th = theatre_map[item["theatre_id"]]
        item["theatre_name"] = th.get("name", item.get("theatre_name", ""))
        item["theatre_area"] = th.get("area", "")
        item["city"] = th.get("city", item.get("city", ""))
        item["amenities"] = th.get("amenities", [])
    return item


def recalculate_movie_rating(movie_id: str) -> Optional[Dict[str, Any]]:
    movie = store.get_movie(movie_id)
    if not movie:
        return None
    reviews = store.list_reviews(movie_id)
    if not reviews:
        return movie
    avg = sum(safe_float(r.get("rating"), 8) for r in reviews) / len(reviews)
    # Blend gently with historical baseline so a single review doesn't wipe realism
    movie["rating"] = round(avg, 1)
    movie["vote_count"] = max(safe_int(movie.get("vote_count"), 0), len(reviews))
    movie["updated_at"] = utc_now_iso()
    store.save_movie(movie)
    return movie


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(404)
def handle_404(_err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Resource not found."}), 404
    return render_template("error.html", code=404, title="Scene Not Found", message="The page or ticket you're looking for isn't on our marquee."), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error. Please try again."}), 500
    return render_template("error.html", code=500, title="Reel Jammed", message="Something unexpected happened on the server. Our projectionists are on it."), 500


# ---------------------------------------------------------------------------
# Frontend Page Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/movies/<movie_id>")
def movie_detail(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        abort(404)
    return render_template("movie_detail.html", movie=movie)


@app.route("/theatres")
def theatres_page():
    return render_template("theatres.html")


@app.route("/book/<show_id>")
def booking_page(show_id: str):
    show = store.get_show(show_id)
    if not show:
        abort(404)
    movie = store.get_movie(show["movie_id"])
    theatre = store.get_theatre(show["theatre_id"])
    if not movie or not theatre:
        abort(404)
    return render_template("booking.html", show=show, movie=movie, theatre=theatre)


@app.route("/ticket/<booking_id>")
def ticket_page(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        abort(404)
    return render_template("ticket.html", booking=booking)


@app.route("/bookings")
def bookings_page():
    return render_template("bookings.html")


@app.route("/auth")
def auth_page():
    if get_current_user():
        return redirect(url_for("index"))
    return render_template("auth.html")


@app.route("/admin")
@admin_required
def admin_page():
    return render_template("admin.html")


# ---------------------------------------------------------------------------
# Health & Configuration API
# ---------------------------------------------------------------------------
@app.route("/api/health", methods=["GET"])
def api_health():
    try:
        counts = {
            "movies": len(store.list_movies()),
            "theatres": len(store.list_theatres()),
            "shows": len(store.list_shows()),
            "bookings": len(store.list_bookings()),
            "notifications": len(store.list_notifications(is_admin=True)),
        }
    except Exception as exc:
        return jsonify({"status": "error", "mode": store.mode, "error": str(exc)}), 503

    return jsonify(
        {
            "status": "ok",
            "app": "Movie Magic",
            "mode": store.mode,
            "mode_reason": store.mode_reason,
            "aws_region": AWS_REGION,
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "tables": TABLES,
            "counts": counts,
            "local_db_path": str(LOCAL_DB_PATH) if not store.is_aws else None,
        }
    )


@app.route("/api/cities", methods=["GET"])
def api_cities():
    theatres = store.list_theatres()
    cities = sorted({t.get("city", "") for t in theatres if t.get("city")})
    return jsonify({"cities": cities, "default_city": session.get("city", DEFAULT_CITY)})


@app.route("/api/preferences/city", methods=["POST"])
def api_set_city():
    data = request.get_json(silent=True) or {}
    city = str(data.get("city", "")).strip()
    if city:
        session["city"] = city
        user = get_current_user()
        if user:
            user["city"] = city
            store.save_user(user)
    return jsonify({"city": session.get("city", DEFAULT_CITY)})


@app.route("/api/catalog/extras", methods=["GET"])
def api_extras():
    return jsonify({"snacks": SNACKS_CATALOG, "promos": list(PROMO_CODES.values())})


# ---------------------------------------------------------------------------
# Auth APIs
# ---------------------------------------------------------------------------
@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = get_current_user()
    return jsonify({"user": public_user(user), "authenticated": bool(user)})


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    data = request.get_json(silent=True) or {}
    name = str(data.get("name", "")).strip()
    email = str(data.get("email", "")).strip().lower()
    phone = str(data.get("phone", "")).strip()
    password = str(data.get("password", ""))
    city = str(data.get("city", DEFAULT_CITY)).strip() or DEFAULT_CITY

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": make_id("usr"),
        "email": email,
        "name": name,
        "phone": phone,
        "password_hash": generate_password_hash(password, method="pbkdf2:sha256"),
        "role": "customer",
        "city": city,
        "watchlist": [],
        "reminders": [],
        "created_at": utc_now_iso(),
    }
    store.save_user(user)
    session["user_id"] = user["user_id"]
    session["city"] = city

    store.publish_notification(
        event_type="WELCOME_ACCOUNT",
        subject=f"Welcome to Movie Magic, {name}!",
        message=f"Hi {name}, your Movie Magic account is ready. Use code FIRSTSHOW for ₹100 off your first cinema booking.",
        recipient_email=email,
        user_id=user["user_id"],
    )

    return jsonify({"user": public_user(user), "message": "Account created successfully!"}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    data = request.get_json(silent=True) or {}
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))

    if not is_valid_email(email) or not password:
        return jsonify({"error": "Please enter both email and password."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    if user.get("city"):
        session["city"] = user["city"]
    return jsonify({"user": public_user(user), "message": f"Welcome back, {user['name']}!"})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.pop("user_id", None)
    return jsonify({"message": "Signed out successfully."})


# ---------------------------------------------------------------------------
# Movies CRUD & Reviews APIs
# ---------------------------------------------------------------------------
@app.route("/api/movies", methods=["GET"])
def api_list_movies():
    movies = store.list_movies()
    status = request.args.get("status", "").strip().lower()
    genre = request.args.get("genre", "").strip().lower()
    language = request.args.get("language", "").strip().lower()
    fmt = request.args.get("format", "").strip().lower()
    q = request.args.get("q", "").strip().lower()
    sort = request.args.get("sort", "rating").strip().lower()

    if status and status != "all":
        movies = [m for m in movies if m.get("status") == status]
    if genre and genre != "all":
        movies = [
            m
            for m in movies
            if genre == m.get("genre", "").lower() or genre in [g.lower() for g in m.get("genres", [])]
        ]
    if language and language != "all":
        movies = [
            m
            for m in movies
            if language == m.get("language", "").lower() or language in [l.lower() for l in m.get("languages", [])]
        ]
    if fmt and fmt != "all":
        movies = [m for m in movies if fmt in [f.lower() for f in m.get("formats", [])]]
    if q:
        movies = [
            m
            for m in movies
            if q in m.get("title", "").lower()
            or q in m.get("genre", "").lower()
            or q in m.get("director", "").lower()
            or any(q in c.lower() for c in m.get("cast", []))
        ]

    if sort == "rating":
        movies.sort(key=lambda m: safe_float(m.get("rating"), 0), reverse=True)
    elif sort == "newest":
        movies.sort(key=lambda m: m.get("release_date", ""), reverse=True)
    elif sort == "title":
        movies.sort(key=lambda m: m.get("title", "").lower())

    return jsonify({"movies": movies, "count": len(movies)})


@app.route("/api/movies/<movie_id>", methods=["GET"])
def api_get_movie(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    city = request.args.get("city", "").strip().lower()
    theatres = {t["theatre_id"]: t for t in store.list_theatres()}
    shows = [
        enrich_show(s, theatre_map=theatres)
        for s in store.list_shows(movie_id=movie_id)
        if s.get("status") != "cancelled"
    ]
    if city and city != "all":
        shows = [s for s in shows if s.get("city", "").lower() == city]
    reviews = store.list_reviews(movie_id)
    return jsonify({"movie": movie, "shows": shows, "reviews": reviews})


@app.route("/api/movies", methods=["POST"])
@admin_required
def api_create_movie():
    data = request.get_json(silent=True) or {}
    title = str(data.get("title", "")).strip()
    if len(title) < 2:
        return jsonify({"error": "Movie title is required."}), 400

    genres_input = data.get("genres") or data.get("genre") or ["Drama"]
    if isinstance(genres_input, str):
        genres_list = [g.strip() for g in genres_input.split(",") if g.strip()]
    else:
        genres_list = [str(g).strip() for g in genres_input if str(g).strip()]
    if not genres_list:
        genres_list = ["Drama"]

    langs_input = data.get("languages") or data.get("language") or ["English"]
    if isinstance(langs_input, str):
        langs_list = [l.strip() for l in langs_input.split(",") if l.strip()]
    else:
        langs_list = [str(l).strip() for l in langs_input if str(l).strip()]

    fmts_input = data.get("formats") or ["2D"]
    if isinstance(fmts_input, str):
        fmts_list = [f.strip() for f in fmts_input.split(",") if f.strip()]
    else:
        fmts_list = [str(f).strip() for f in fmts_input if str(f).strip()]

    cast_input = data.get("cast") or []
    if isinstance(cast_input, str):
        cast_list = [c.strip() for c in cast_input.split(",") if c.strip()]
    else:
        cast_list = [str(c).strip() for c in cast_input if str(c).strip()]

    poster_url = str(data.get("poster_url", "")).strip() or "/static/images/poster_solaris.jpg"
    now_iso = utc_now_iso()
    movie = {
        "movie_id": make_id("mov"),
        "title": title,
        "tagline": str(data.get("tagline", "")).strip() or "Experience it on the big screen.",
        "synopsis": str(data.get("synopsis", "")).strip() or "Synopsis coming soon.",
        "genre": genres_list[0],
        "genres": genres_list,
        "language": langs_list[0] if langs_list else "English",
        "languages": langs_list or ["English"],
        "formats": fmts_list or ["2D"],
        "duration_min": max(45, min(300, safe_int(data.get("duration_min"), 130))),
        "rating": max(1.0, min(10.0, round(safe_float(data.get("rating"), 8.2), 1))),
        "vote_count": max(0, safe_int(data.get("vote_count"), 1)),
        "certificate": str(data.get("certificate", "UA 13+")).strip() or "UA 13+",
        "release_date": str(data.get("release_date", today_str())).strip() or today_str(),
        "status": "coming_soon" if str(data.get("status")) == "coming_soon" else "now_showing",
        "featured": bool(data.get("featured", False)),
        "poster_url": poster_url,
        "backdrop_url": str(data.get("backdrop_url", "")).strip() or poster_url,
        "trailer_note": str(data.get("trailer_note", "")).strip() or "Official Theatrical Preview",
        "director": str(data.get("director", "")).strip() or "TBA",
        "cast": cast_list,
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    store.save_movie(movie)

    store.publish_notification(
        event_type="MOVIE_ADDED",
        subject=f"New Release Added · {movie['title']}",
        message=f"{movie['title']} ({', '.join(movie['formats'])}) is now listed as {movie['status'].replace('_', ' ').title()} on Movie Magic!",
        recipient_email="subscribers@moviemagic.local",
        user_id="all",
        movie_id=movie["movie_id"],
    )
    return jsonify({"movie": movie, "message": f"'{movie['title']}' added to Movie Magic."}), 201


@app.route("/api/movies/<movie_id>", methods=["PUT"])
@admin_required
def api_update_movie(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    data = request.get_json(silent=True) or {}

    for field in ("title", "tagline", "synopsis", "certificate", "release_date", "poster_url", "backdrop_url", "trailer_note", "director"):
        if field in data and data[field] is not None:
            movie[field] = str(data[field]).strip()
    if "status" in data and data["status"] in ("now_showing", "coming_soon"):
        movie["status"] = data["status"]
    if "duration_min" in data:
        movie["duration_min"] = max(45, min(300, safe_int(data["duration_min"], movie["duration_min"])))
    if "rating" in data:
        movie["rating"] = max(1.0, min(10.0, round(safe_float(data["rating"], movie["rating"]), 1)))
    if "featured" in data:
        movie["featured"] = bool(data["featured"])

    for list_field, singular in (("genres", "genre"), ("languages", "language"), ("formats", None), ("cast", None)):
        if list_field in data:
            raw = data[list_field]
            parsed = [x.strip() for x in raw.split(",") if x.strip()] if isinstance(raw, str) else [str(x).strip() for x in (raw or []) if str(x).strip()]
            if parsed:
                movie[list_field] = parsed
                if singular:
                    movie[singular] = parsed[0]

    movie["updated_at"] = utc_now_iso()
    store.save_movie(movie)
    return jsonify({"movie": movie, "message": "Movie updated successfully."})


@app.route("/api/movies/<movie_id>", methods=["DELETE"])
@admin_required
def api_delete_movie(movie_id: str):
    deleted = store.delete_movie(movie_id)
    if not deleted:
        return jsonify({"error": "Movie not found."}), 404
    return jsonify({"message": "Movie and its scheduled shows removed."})


@app.route("/api/movies/<movie_id>/reviews", methods=["GET"])
def api_list_reviews(movie_id: str):
    return jsonify({"reviews": store.list_reviews(movie_id)})


@app.route("/api/movies/<movie_id>/reviews", methods=["POST"])
@login_required
def api_create_review(movie_id: str):
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    user = get_current_user()
    data = request.get_json(silent=True) or {}
    rating = max(1, min(10, safe_int(data.get("rating"), 8)))
    title = str(data.get("title", "")).strip()
    comment = str(data.get("comment", "")).strip()

    if len(comment) < 6:
        return jsonify({"error": "Please write a brief review (at least 6 characters)."}), 400

    user_bookings = store.list_bookings(user_id=user["user_id"])
    verified = any(b.get("movie_id") == movie_id and b.get("status") == "confirmed" for b in user_bookings)

    review = {
        "movie_id": movie_id,
        "review_id": make_id("rev"),
        "user_id": user["user_id"],
        "user_name": user.get("name", "Guest"),
        "rating": rating,
        "title": title or f"Rated {rating}/10",
        "comment": comment,
        "verified_booking": verified,
        "created_at": utc_now_iso(),
    }
    store.save_review(review)
    updated_movie = recalculate_movie_rating(movie_id)
    return jsonify({"review": review, "movie": updated_movie, "message": "Thank you for sharing your review!"}), 201


@app.route("/api/movies/<movie_id>/reviews/<review_id>", methods=["DELETE"])
@login_required
def api_delete_review(movie_id: str, review_id: str):
    user = get_current_user()
    reviews = store.list_reviews(movie_id)
    target = next((r for r in reviews if r["review_id"] == review_id), None)
    if not target:
        return jsonify({"error": "Review not found."}), 404
    if target.get("user_id") != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Not permitted to delete this review."}), 403
    store.delete_review(movie_id, review_id)
    recalculate_movie_rating(movie_id)
    return jsonify({"message": "Review removed."})


# ---------------------------------------------------------------------------
# Theatres CRUD APIs
# ---------------------------------------------------------------------------
@app.route("/api/theatres", methods=["GET"])
def api_list_theatres():
    theatres = store.list_theatres()
    city = request.args.get("city", "").strip().lower()
    amenity = request.args.get("amenity", "").strip().lower()
    q = request.args.get("q", "").strip().lower()
    include_shows = request.args.get("include_shows", "0") == "1"

    if city and city != "all":
        theatres = [t for t in theatres if t.get("city", "").lower() == city]
    if amenity and amenity != "all":
        theatres = [t for t in theatres if any(amenity in a.lower() for a in t.get("amenities", []))]
    if q:
        theatres = [
            t
            for t in theatres
            if q in t.get("name", "").lower()
            or q in t.get("area", "").lower()
            or q in t.get("city", "").lower()
        ]

    if include_shows:
        movie_map = {m["movie_id"]: m for m in store.list_movies()}
        all_shows = [s for s in store.list_shows() if s.get("status") != "cancelled"]
        for th in theatres:
            th["shows"] = [
                enrich_show(s, movie_map=movie_map)
                for s in all_shows
                if s.get("theatre_id") == th["theatre_id"]
            ]

    return jsonify({"theatres": theatres, "count": len(theatres)})


@app.route("/api/theatres", methods=["POST"])
@admin_required
def api_create_theatre():
    data = request.get_json(silent=True) or {}
    name = str(data.get("name", "")).strip()
    city = str(data.get("city", "")).strip()
    address = str(data.get("address", "")).strip()
    if len(name) < 2 or not city:
        return jsonify({"error": "Theatre name and city are required."}), 400

    amenities_raw = data.get("amenities") or ["Dolby Atmos", "Recliner"]
    amenities = (
        [a.strip() for a in amenities_raw.split(",") if a.strip()]
        if isinstance(amenities_raw, str)
        else [str(a).strip() for a in amenities_raw if str(a).strip()]
    )
    screen_name = str(data.get("screen_name", "Audi 1 · Premier")).strip() or "Audi 1 · Premier"
    screen_format = str(data.get("screen_format", "Dolby Atmos")).strip() or "Dolby Atmos"
    rows = ["A", "B", "C", "D", "E", "F", "G"]
    cols = max(6, min(14, safe_int(data.get("cols"), 10)))

    theatre = {
        "theatre_id": make_id("th"),
        "name": name,
        "city": city,
        "area": str(data.get("area", city)).strip() or city,
        "address": address or f"{city} Central District",
        "phone": str(data.get("phone", "+91 22 4000 1234")).strip(),
        "rating": max(1.0, min(5.0, round(safe_float(data.get("rating"), 4.6), 1))),
        "amenities": amenities,
        "screens": [
            {
                "screen_id": make_id("scr"),
                "name": screen_name,
                "format": screen_format,
                "rows": rows,
                "cols": cols,
                "seat_tiers": build_default_seat_tiers(rows),
            }
        ],
        "created_at": utc_now_iso(),
    }
    store.save_theatre(theatre)
    return jsonify({"theatre": theatre, "message": f"Theatre '{name}' added."}), 201


@app.route("/api/theatres/<theatre_id>", methods=["PUT"])
@admin_required
def api_update_theatre(theatre_id: str):
    theatre = store.get_theatre(theatre_id)
    if not theatre:
        return jsonify({"error": "Theatre not found."}), 404
    data = request.get_json(silent=True) or {}
    for field in ("name", "city", "area", "address", "phone"):
        if field in data and data[field] is not None:
            theatre[field] = str(data[field]).strip()
    if "rating" in data:
        theatre["rating"] = max(1.0, min(5.0, round(safe_float(data["rating"], theatre["rating"]), 1)))
    if "amenities" in data:
        raw = data["amenities"]
        theatre["amenities"] = (
            [a.strip() for a in raw.split(",") if a.strip()]
            if isinstance(raw, str)
            else [str(a).strip() for a in (raw or []) if str(a).strip()]
        )
    store.save_theatre(theatre)
    return jsonify({"theatre": theatre, "message": "Theatre updated successfully."})


@app.route("/api/theatres/<theatre_id>", methods=["DELETE"])
@admin_required
def api_delete_theatre(theatre_id: str):
    if not store.delete_theatre(theatre_id):
        return jsonify({"error": "Theatre not found."}), 404
    return jsonify({"message": "Theatre and its scheduled shows removed."})


# ---------------------------------------------------------------------------
# Shows CRUD APIs
# ---------------------------------------------------------------------------
@app.route("/api/shows", methods=["GET"])
def api_list_shows():
    movie_id = request.args.get("movie_id", "").strip() or None
    theatre_id = request.args.get("theatre_id", "").strip() or None
    city = request.args.get("city", "").strip().lower()
    show_date = request.args.get("date", "").strip()
    fmt = request.args.get("format", "").strip().lower()
    include_cancelled = request.args.get("include_cancelled", "0") == "1"

    movie_map = {m["movie_id"]: m for m in store.list_movies()}
    theatre_map = {t["theatre_id"]: t for t in store.list_theatres()}
    shows = store.list_shows(movie_id=movie_id, theatre_id=theatre_id)

    enriched = [enrich_show(s, movie_map=movie_map, theatre_map=theatre_map) for s in shows]
    if not include_cancelled:
        enriched = [s for s in enriched if s.get("status") != "cancelled"]
    if city and city != "all":
        enriched = [s for s in enriched if s.get("city", "").lower() == city]
    if show_date:
        enriched = [s for s in enriched if s.get("show_date") == show_date]
    if fmt and fmt != "all":
        enriched = [s for s in enriched if fmt in s.get("format", "").lower()]

    return jsonify({"shows": enriched, "count": len(enriched)})


@app.route("/api/shows/<show_id>", methods=["GET"])
def api_get_show(show_id: str):
    show = store.get_show(show_id)
    if not show:
        return jsonify({"error": "Show not found."}), 404
    movie = store.get_movie(show["movie_id"])
    theatre = store.get_theatre(show["theatre_id"])
    if not movie or not theatre:
        return jsonify({"error": "Associated movie or theatre is missing."}), 404

    screen = next((sc for sc in theatre.get("screens", []) if sc["screen_id"] == show.get("screen_id")), None)
    if not screen:
        screen = theatre["screens"][0]

    seat_tiers = screen.get("seat_tiers") or build_default_seat_tiers(screen.get("rows", ["A", "B", "C", "D", "E", "F"]))
    return jsonify(
        {
            "show": enrich_show(show, {movie["movie_id"]: movie}, {theatre["theatre_id"]: theatre}),
            "movie": movie,
            "theatre": theatre,
            "screen": {**screen, "seat_tiers": seat_tiers},
            "snacks": SNACKS_CATALOG,
            "convenience_fee_per_ticket": CONVENIENCE_FEE_PER_TICKET,
            "gst_rate": GST_RATE,
        }
    )


@app.route("/api/shows", methods=["POST"])
@admin_required
def api_create_show():
    data = request.get_json(silent=True) or {}
    movie = store.get_movie(str(data.get("movie_id", "")).strip())
    theatre = store.get_theatre(str(data.get("theatre_id", "")).strip())
    if not movie or not theatre:
        return jsonify({"error": "Please select a valid movie and theatre."}), 400

    screen_id = str(data.get("screen_id", "")).strip()
    screen = next((sc for sc in theatre.get("screens", []) if sc["screen_id"] == screen_id), theatre["screens"][0])
    show_date = str(data.get("show_date", today_str())).strip()
    show_time = str(data.get("show_time", "07:00 PM")).strip().upper()
    if not show_date or not show_time:
        return jsonify({"error": "Show date and time are required."}), 400

    prices = {
        "platinum": max(100, safe_int(data.get("price_platinum", 460), 460)),
        "gold": max(80, safe_int(data.get("price_gold", 320), 320)),
        "silver": max(60, safe_int(data.get("price_silver", 200), 200)),
    }
    total_seats = len(screen.get("rows", [])) * safe_int(screen.get("cols"), 10)
    show = {
        "show_id": make_id("shw"),
        "movie_id": movie["movie_id"],
        "theatre_id": theatre["theatre_id"],
        "theatre_name": theatre["name"],
        "city": theatre["city"],
        "screen_id": screen["screen_id"],
        "screen_name": screen["name"],
        "show_date": show_date,
        "show_time": show_time,
        "start_time": parse_start_datetime(show_date, show_time),
        "format": str(data.get("format") or screen.get("format") or "2D").strip(),
        "language": str(data.get("language") or movie.get("language") or "English").strip(),
        "prices": prices,
        "booked_seats": [],
        "total_seats": total_seats,
        "status": "active",
        "created_at": utc_now_iso(),
    }
    store.save_show(show)
    return jsonify({"show": show, "message": "Show scheduled successfully."}), 201


@app.route("/api/shows/<show_id>", methods=["PUT"])
@admin_required
def api_update_show(show_id: str):
    show = store.get_show(show_id)
    if not show:
        return jsonify({"error": "Show not found."}), 404
    data = request.get_json(silent=True) or {}
    old_status = show.get("status")

    if "show_date" in data:
        show["show_date"] = str(data["show_date"]).strip()
    if "show_time" in data:
        show["show_time"] = str(data["show_time"]).strip().upper()
    show["start_time"] = parse_start_datetime(show["show_date"], show["show_time"])
    if "format" in data:
        show["format"] = str(data["format"]).strip()
    if "language" in data:
        show["language"] = str(data["language"]).strip()
    if "status" in data and data["status"] in ("active", "sold_out", "cancelled"):
        show["status"] = data["status"]
    if any(k in data for k in ("price_platinum", "price_gold", "price_silver")):
        prices = dict(show.get("prices", {}))
        if "price_platinum" in data:
            prices["platinum"] = max(100, safe_int(data["price_platinum"], prices.get("platinum", 460)))
        if "price_gold" in data:
            prices["gold"] = max(80, safe_int(data["price_gold"], prices.get("gold", 320)))
        if "price_silver" in data:
            prices["silver"] = max(60, safe_int(data["price_silver"], prices.get("silver", 200)))
        show["prices"] = prices

    store.save_show(show)

    if old_status != "cancelled" and show["status"] == "cancelled":
        movie = store.get_movie(show["movie_id"])
        title = movie["title"] if movie else "Your Movie"
        affected = [b for b in store.list_bookings() if b.get("show_id") == show_id and b.get("status") == "confirmed"]
        for bk in affected:
            bk["status"] = "cancelled"
            bk["refund_amount"] = bk.get("total_amount", 0)
            bk["cancelled_at"] = utc_now_iso()
            store.save_booking(bk)
            store.publish_notification(
                event_type="SHOW_CANCELLED",
                subject=f"Show Cancelled · {title} ({bk['booking_code']})",
                message=(
                    f"We're sorry — the {show['show_date']} {show['show_time']} screening of {title} at {show['theatre_name']} "
                    f"was cancelled. A full refund of ₹{bk['refund_amount']} has been initiated."
                ),
                recipient_email=bk.get("customer_email", ""),
                user_id=bk.get("user_id"),
                booking_id=bk["booking_id"],
                movie_id=show["movie_id"],
            )

    return jsonify({"show": show, "message": "Show updated successfully."})


@app.route("/api/shows/<show_id>", methods=["DELETE"])
@admin_required
def api_delete_show(show_id: str):
    if not store.delete_show(show_id):
        return jsonify({"error": "Show not found."}), 404
    return jsonify({"message": "Show removed."})


# ---------------------------------------------------------------------------
# Promo Validation & Bookings APIs
# ---------------------------------------------------------------------------
@app.route("/api/promo/validate", methods=["POST"])
def api_validate_promo():
    data = request.get_json(silent=True) or {}
    code = str(data.get("code", "")).strip().upper()
    subtotal = max(0, safe_int(data.get("subtotal"), 0))
    promo = PROMO_CODES.get(code)
    if not promo:
        return jsonify({"valid": False, "error": f"Promo code '{code}' is not recognized."}), 400
    if subtotal < promo["min_subtotal"]:
        return jsonify({"valid": False, "error": f"Minimum order value of ₹{promo['min_subtotal']} required for {code}."}), 400
    discount = (
        min(promo["max_discount"], round(subtotal * promo["value"] / 100))
        if promo["type"] == "percent"
        else min(promo["max_discount"], promo["value"])
    )
    return jsonify({"valid": True, "code": code, "discount": discount, "description": promo["description"]})


@app.route("/api/bookings", methods=["GET"])
def api_list_bookings():
    user = get_current_user()
    if not user:
        return jsonify({"error": "Please sign in to view your bookings."}), 401
    is_admin = user.get("role") == "admin"
    scope = request.args.get("scope", "mine")
    items = store.list_bookings(user_id=None if (is_admin and scope == "all") else user["user_id"])

    status = request.args.get("status", "").strip().lower()
    q = request.args.get("q", "").strip().lower()
    if status and status != "all":
        items = [b for b in items if b.get("status") == status]
    if q:
        items = [
            b
            for b in items
            if q in b.get("booking_code", "").lower()
            or q in b.get("movie_title", "").lower()
            or q in b.get("customer_name", "").lower()
            or q in b.get("customer_email", "").lower()
            or q in b.get("theatre_name", "").lower()
        ]
    return jsonify({"bookings": items, "count": len(items)})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
def api_get_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
def api_create_booking():
    data = request.get_json(silent=True) or {}
    show_id = str(data.get("show_id", "")).strip()
    raw_seats = data.get("seats") or []
    seats = sorted({str(s).strip().upper() for s in raw_seats if str(s).strip()})
    snacks = data.get("snacks") or []
    promo_code = str(data.get("promo_code", "")).strip().upper()
    payment_method = str(data.get("payment_method", "UPI")).strip() or "UPI"

    user = get_current_user()
    customer_name = str(data.get("customer_name") or (user.get("name") if user else "")).strip()
    customer_email = str(data.get("customer_email") or (user.get("email") if user else "")).strip().lower()
    customer_phone = str(data.get("customer_phone") or (user.get("phone") if user else "")).strip()

    if not show_id:
        return jsonify({"error": "Show ID is required."}), 400
    if not seats:
        return jsonify({"error": "Please select at least one seat."}), 400
    if len(seats) > 8:
        return jsonify({"error": "You can book up to 8 seats per transaction."}), 400
    if len(customer_name) < 2:
        return jsonify({"error": "Please enter the attendee's full name."}), 400
    if not is_valid_email(customer_email):
        return jsonify({"error": "Please enter a valid email address for your e-ticket."}), 400
    if payment_method not in ("UPI", "Card", "NetBanking"):
        payment_method = "UPI"

    show = store.get_show(show_id)
    if not show:
        return jsonify({"error": "Selected show could not be found."}), 404
    if show.get("status") == "cancelled":
        return jsonify({"error": "This show has been cancelled."}), 409

    movie = store.get_movie(show["movie_id"])
    theatre = store.get_theatre(show["theatre_id"])
    if not movie or not theatre:
        return jsonify({"error": "Movie or theatre information unavailable."}), 404

    screen = next((sc for sc in theatre.get("screens", []) if sc["screen_id"] == show.get("screen_id")), theatre["screens"][0])
    valid_seats = set(seat_codes_for_screen(screen))
    invalid = [s for s in seats if s not in valid_seats]
    if invalid:
        return jsonify({"error": f"Invalid seat code(s): {', '.join(invalid)}"}), 400

    seat_tiers = screen.get("seat_tiers") or build_default_seat_tiers(screen.get("rows", []))
    pricing = calculate_pricing(seats, show.get("prices", {}), seat_tiers, snacks, promo_code)

    booking = {
        "booking_id": make_id("bkg"),
        "booking_code": make_booking_code(),
        "user_id": user["user_id"] if user else "guest",
        "customer_name": customer_name,
        "customer_email": customer_email,
        "customer_phone": customer_phone,
        "show_id": show_id,
        "movie_id": movie["movie_id"],
        "movie_title": movie["title"],
        "movie_poster": movie.get("poster_url", ""),
        "theatre_id": theatre["theatre_id"],
        "theatre_name": theatre["name"],
        "city": theatre["city"],
        "screen_name": screen["name"],
        "show_date": show["show_date"],
        "show_time": show["show_time"],
        "format": show["format"],
        "language": show["language"],
        "seats": seats,
        "snacks": pricing["snacks_breakdown"],
        "promo_code": pricing["promo_code"],
        "tickets_subtotal": pricing["tickets_subtotal"],
        "snacks_subtotal": pricing["snacks_subtotal"],
        "subtotal": pricing["subtotal"],
        "discount": pricing["discount"],
        "convenience_fee": pricing["convenience_fee"],
        "tax": pricing["tax"],
        "total_amount": pricing["total_amount"],
        "payment_method": payment_method,
        "payment_status": "paid",
        "status": "confirmed",
        "refund_amount": 0,
        "created_at": utc_now_iso(),
        "cancelled_at": None,
    }

    created, err = store.reserve_seats_and_create_booking(show_id, seats, booking)
    if err:
        return jsonify({"error": err}), 409

    notification = store.publish_notification(
        event_type="BOOKING_CONFIRMED",
        subject=f"Booking Confirmed · {movie['title']} ({created['booking_code']})",
        message=(
            f"Hi {customer_name}, your tickets for {movie['title']} ({show['format']}) at {theatre['name']} "
            f"({show['show_date']} · {show['show_time']}) are confirmed! Seats: {', '.join(seats)}. "
            f"Total Paid: ₹{created['total_amount']}. Show code {created['booking_code']} at the entry gate."
        ),
        recipient_email=customer_email,
        user_id=created["user_id"],
        booking_id=created["booking_id"],
        movie_id=movie["movie_id"],
    )

    return (
        jsonify(
            {
                "booking": created,
                "notification": notification,
                "message": "Booking confirmed! Your digital e-ticket is ready.",
            }
        ),
        201,
    )


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
def api_cancel_booking(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    user = get_current_user()
    if booking.get("user_id") != "guest":
        if not user or (user["user_id"] != booking.get("user_id") and user.get("role") != "admin"):
            return jsonify({"error": "Not authorized to cancel this booking."}), 403
    if booking.get("status") == "cancelled":
        return jsonify({"error": "This booking is already cancelled."}), 409

    refund_amount = round(safe_int(booking.get("total_amount"), 0) * REFUND_RATE)
    booking["status"] = "cancelled"
    booking["refund_amount"] = refund_amount
    booking["payment_status"] = "refunded"
    booking["cancelled_at"] = utc_now_iso()

    store.save_booking(booking)
    store.release_seats_from_show(booking["show_id"], booking.get("seats", []))

    notification = store.publish_notification(
        event_type="BOOKING_CANCELLED",
        subject=f"Booking Cancelled · {booking['movie_title']} ({booking['booking_code']})",
        message=(
            f"Your booking {booking['booking_code']} for {booking['movie_title']} "
            f"(Seats: {', '.join(booking.get('seats', []))}) has been cancelled. "
            f"Those seats have been released and an estimated refund of ₹{refund_amount} (85% policy) is initiated."
        ),
        recipient_email=booking.get("customer_email", ""),
        user_id=booking.get("user_id"),
        booking_id=booking["booking_id"],
        movie_id=booking.get("movie_id"),
    )

    return jsonify(
        {
            "booking": booking,
            "notification": notification,
            "message": f"Booking cancelled. Refund of ₹{refund_amount} initiated.",
        }
    )


@app.route("/api/bookings/<booking_id>/resend-notification", methods=["POST"])
def api_resend_notification(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    notification = store.publish_notification(
        event_type="BOOKING_CONFIRMED",
        subject=f"Ticket Copy · {booking['movie_title']} ({booking['booking_code']})",
        message=(
            f"Here is your requested e-ticket copy for {booking['movie_title']} at {booking['theatre_name']} "
            f"on {booking['show_date']} at {booking['show_time']}. Seats: {', '.join(booking.get('seats', []))}. "
            f"Booking Code: {booking['booking_code']}."
        ),
        recipient_email=booking.get("customer_email", ""),
        user_id=booking.get("user_id"),
        booking_id=booking["booking_id"],
        movie_id=booking.get("movie_id"),
    )
    return jsonify({"notification": notification, "message": "Confirmation notification dispatched!"})


@app.route("/api/bookings/<booking_id>/ics", methods=["GET"])
def api_booking_ics(booking_id: str):
    booking = store.get_booking(booking_id)
    if not booking:
        abort(404)
    start_iso = parse_start_datetime(booking["show_date"], booking["show_time"])
    start_dt = dt.datetime.strptime(start_iso, "%Y-%m-%dT%H:%M:%S")
    end_dt = start_dt + dt.timedelta(minutes=150)
    fmt = "%Y%m%dT%H%M%S"
    ics = "\r\n".join(
        [
            "BEGIN:VCALENDAR",
            "VERSION:2.0",
            "PRODID:-//Movie Magic//Cinema Ticket//EN",
            "BEGIN:VEVENT",
            f"UID:{booking['booking_id']}@moviemagic.local",
            f"DTSTAMP:{dt.datetime.utcnow().strftime(fmt)}Z",
            f"DTSTART:{start_dt.strftime(fmt)}",
            f"DTEND:{end_dt.strftime(fmt)}",
            f"SUMMARY:Movie Magic - {booking['movie_title']} ({booking['format']})",
            f"LOCATION:{booking['theatre_name']} ({booking['screen_name']}), {booking['city']}",
            f"DESCRIPTION:Booking Code: {booking['booking_code']}\\nSeats: {', '.join(booking.get('seats', []))}",
            "END:VEVENT",
            "END:VCALENDAR",
        ]
    )
    return Response(
        ics,
        mimetype="text/calendar",
        headers={"Content-Disposition": f'attachment; filename="MovieMagic-{booking["booking_code"]}.ics"'},
    )


# ---------------------------------------------------------------------------
# Watchlist, Release Reminders & Notifications APIs
# ---------------------------------------------------------------------------
@app.route("/api/watchlist", methods=["GET"])
@login_required
def api_watchlist():
    user = get_current_user()
    movie_map = {m["movie_id"]: m for m in store.list_movies()}
    movies = [movie_map[mid] for mid in user.get("watchlist", []) if mid in movie_map]
    reminders = set(user.get("reminders", []))
    return jsonify({"movies": movies, "reminders": list(reminders)})


@app.route("/api/watchlist/toggle", methods=["POST"])
@login_required
def api_toggle_watchlist():
    data = request.get_json(silent=True) or {}
    movie_id = str(data.get("movie_id", "")).strip()
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    user = get_current_user()
    watchlist = list(user.get("watchlist", []))
    if movie_id in watchlist:
        watchlist.remove(movie_id)
        added = False
        msg = f"Removed '{movie['title']}' from your watchlist."
    else:
        watchlist.append(movie_id)
        added = True
        msg = f"Added '{movie['title']}' to your watchlist."
    user["watchlist"] = watchlist
    store.save_user(user)
    return jsonify({"added": added, "watchlist": watchlist, "message": msg})


@app.route("/api/reminders/toggle", methods=["POST"])
@login_required
def api_toggle_reminder():
    data = request.get_json(silent=True) or {}
    movie_id = str(data.get("movie_id", "")).strip()
    movie = store.get_movie(movie_id)
    if not movie:
        return jsonify({"error": "Movie not found."}), 404
    user = get_current_user()
    reminders = list(user.get("reminders", []))
    if movie_id in reminders:
        reminders.remove(movie_id)
        enabled = False
        msg = f"Release reminder turned off for '{movie['title']}'."
    else:
        reminders.append(movie_id)
        enabled = True
        msg = f"Release reminder enabled for '{movie['title']}'!"
        store.publish_notification(
            event_type="COMING_SOON_REMINDER",
            subject=f"Release Reminder Set · {movie['title']}",
            message=f"You'll receive an instant alert as soon as tickets open for {movie['title']} (releasing {movie.get('release_date', 'soon')}).",
            recipient_email=user.get("email", ""),
            user_id=user["user_id"],
            movie_id=movie_id,
        )
    user["reminders"] = reminders
    store.save_user(user)
    return jsonify({"enabled": enabled, "reminders": reminders, "message": msg})


@app.route("/api/notifications", methods=["GET"])
def api_list_notifications():
    user = get_current_user()
    if not user:
        return jsonify({"notifications": [], "count": 0})
    is_admin = user.get("role") == "admin" and request.args.get("scope") == "all"
    items = store.list_notifications(user["user_id"], is_admin=is_admin)
    return jsonify({"notifications": items, "count": len(items)})


@app.route("/api/notifications/broadcast", methods=["POST"])
@admin_required
def api_broadcast_notification():
    data = request.get_json(silent=True) or {}
    subject = str(data.get("subject", "")).strip()
    message = str(data.get("message", "")).strip()
    event_type = str(data.get("event_type", "ADMIN_ANNOUNCEMENT")).strip().upper() or "ADMIN_ANNOUNCEMENT"
    recipient_email = str(data.get("recipient_email", "subscribers@moviemagic.local")).strip()
    if len(subject) < 3 or len(message) < 5:
        return jsonify({"error": "Subject and message are required."}), 400
    notif = store.publish_notification(
        event_type=event_type,
        subject=subject,
        message=message,
        recipient_email=recipient_email,
        user_id="all",
    )
    return jsonify({"notification": notif, "message": "Announcement published via notification service!"}), 201


# ---------------------------------------------------------------------------
# Admin Analytics Overview API
# ---------------------------------------------------------------------------
@app.route("/api/admin/overview", methods=["GET"])
@admin_required
def api_admin_overview():
    movies = store.list_movies()
    theatres = store.list_theatres()
    shows = store.list_shows()
    bookings = store.list_bookings()
    users = store.list_users()
    notifications = store.list_notifications(is_admin=True)

    confirmed = [b for b in bookings if b.get("status") == "confirmed"]
    cancelled = [b for b in bookings if b.get("status") == "cancelled"]
    total_revenue = sum(safe_int(b.get("total_amount"), 0) for b in confirmed)
    total_seats_booked = sum(len(s.get("booked_seats", [])) for s in shows if s.get("status") != "cancelled")
    total_capacity = sum(safe_int(s.get("total_seats"), 0) for s in shows if s.get("status") != "cancelled")
    occupancy = round((total_seats_booked / total_capacity) * 100, 1) if total_capacity else 0.0

    # Revenue by movie
    rev_by_movie: Dict[str, int] = {}
    tickets_by_movie: Dict[str, int] = {}
    for bk in confirmed:
        title = bk.get("movie_title", "Unknown")
        rev_by_movie[title] = rev_by_movie.get(title, 0) + safe_int(bk.get("total_amount"), 0)
        tickets_by_movie[title] = tickets_by_movie.get(title, 0) + len(bk.get("seats", []))

    movie_revenue = [
        {"title": k, "revenue": v, "tickets": tickets_by_movie.get(k, 0)}
        for k, v in sorted(rev_by_movie.items(), key=lambda x: x[1], reverse=True)
    ]

    # Bookings by city
    city_counts: Dict[str, int] = {}
    for bk in confirmed:
        city = bk.get("city", "Other")
        city_counts[city] = city_counts.get(city, 0) + 1

    return jsonify(
        {
            "kpis": {
                "total_revenue": total_revenue,
                "confirmed_bookings": len(confirmed),
                "cancelled_bookings": len(cancelled),
                "active_movies": sum(1 for m in movies if m.get("status") == "now_showing"),
                "coming_soon_movies": sum(1 for m in movies if m.get("status") == "coming_soon"),
                "theatres_count": len(theatres),
                "active_shows": sum(1 for s in shows if s.get("status") != "cancelled"),
                "users_count": len(users),
                "occupancy_pct": occupancy,
                "notifications_count": len(notifications),
            },
            "movie_revenue": movie_revenue,
            "city_distribution": [{"city": k, "count": v} for k, v in city_counts.items()],
            "recent_bookings": bookings[:8],
            "diagnostics": {
                "mode": store.mode,
                "mode_reason": store.mode_reason,
                "aws_region": AWS_REGION,
                "sns_topic_configured": bool(SNS_TOPIC_ARN),
                "sns_topic_arn": SNS_TOPIC_ARN or "Not configured (Local simulation active)",
                "tables": TABLES,
            },
        }
    )


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    host = os.environ.get("HOST", "127.0.0.1")
    port = safe_int(os.environ.get("PORT", "5000"), 5000)
    debug = os.environ.get("FLASK_DEBUG", "0") == "1"
    logger.info("Launching Movie Magic on http://%s:%d [mode=%s]", host, port, store.mode)
    app.run(host=host, port=port, debug=debug, use_reloader=debug)
