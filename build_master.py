#!/usr/bin/env python3
"""
Master API builder
==================
Source 1: LiveZoneTV321/event/events.json          (events[] flat)
Source 2: sm-monirulislam/Sports_data.json         (matches[] with status)
Source 3: xo-9xu/tonight-events.json               (matches[] master format)

Output  : master_sports.json  (Sports_data.json format)

Duplicate-free merge:
  - Same match থেকে আসা সব stream একই entry-তে merge হয়
  - Team name alias + date-based identity দিয়ে duplicate ধরা হয়
  - id-based dedup (safety net)
  - placeholder (teamA == teamB) বাদ
"""

import base64
import copy
import hashlib
import json
import re
import sys
import unicodedata
from datetime import datetime, timedelta
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo


# ============================================================
# CONFIG
# ============================================================

API1_URL = "https://api1event.pages.dev/events.json"

API2_URL = (
    "https://raw.githubusercontent.com/nista5/smiptv/refs/heads/main/output/Sports_data.json"
)

API3_URL = "https://xo-9xu.pages.dev/tonight-events.json"

MANUAL_CONTROL_FILE = "manual_control.json"
TARGET_APP_NAME = "LiveZoneTV"

BD_TIMEZONE = ZoneInfo("Asia/Dhaka")

# API1: date + time  ->  startTime
API1_START_FORMAT = "%d/%m/%Y %I:%M %p"
API1_START_OUT_FORMAT = "%d/%m/%Y %I:%M:%S %p"

# API2 / API3 startTime format
API2_START_FORMAT = "%d/%m/%Y %I:%M:%S %p"


# ============================================================
# STATUS SETS
# ============================================================

LIVE_SOURCE_STATUSES = {
    "LIVE", "INPLAY", "IN-PLAY", "IN PLAY", "ONGOING",
    "STARTED", "PLAYING", "NOW PLAYING", "RUNNING",
    "1H", "2H", "HT", "ET", "BT", "PEN", "PENALTIES",
    "BREAK", "HALF TIME", "HALFTIME", "FIRST HALF",
    "SECOND HALF", "EXTRA TIME", "PENALTY SHOOTOUT",
    "INT", "SUSP", "SUSPENDED", "PAUSED",
    "Q1", "Q2", "Q3", "Q4", "OT", "OT1", "OT2",
    "1Q", "2Q", "3Q", "4Q",
    "SET1", "SET2", "SET3", "SET4", "SET5",
    "1ST SET", "2ND SET", "3RD SET", "4TH SET", "5TH SET",
    "1S", "2S", "3S", "4S", "5S",
    "INN1", "INN2", "INNINGS", "1ST INN", "2ND INN",
    "INN", "1IN", "2IN",
    "P1", "P2", "P3",
}

ENDED_SOURCE_STATUSES = {
    "ENDED", "END", "FT", "FINISHED", "FULL TIME", "FULLTIME",
    "AET", "AFTER EXTRA TIME", "AP", "AFTER PENALTIES",
    "COMPLETED", "COMPLETE", "ABANDONED", "ABAN",
    "CANCELLED", "CANCELED", "CANC", "POSTPONED", "POSTP",
    "DELAYED", "DEL", "AWD", "AWARDED", "WO", "WALKOVER",
}

UPCOMING_SOURCE_STATUSES = {
    "UPCOMING", "SCHEDULED", "NOT STARTED", "NS",
    "TBD", "PRE", "PRE-GAME", "PRE GAME",
}

# Stream priority (lower = first)
STREAM_PRIORITY_KEYWORDS = [
    "fhd", "full hd", "uhd", "4k",
    "hd", "+ hd", " hd ",
    "sd",
    "low quality", "use vpn",
]


# ============================================================
# TEAM NAME NORMALIZATION (fix duplicate)
# ============================================================
#
# alias key = normalize_team_name() এর output (lowercase, ascii,
#             punctuation removed, women suffix removed)
#
TEAM_ALIASES = {
    # ---------- দেশ ----------
    "turkey": "turkiye",
    "ivory coast": "cote divoire",
    "uae": "united arab emirates",
    "usa": "united states",
    "czechia": "czech republic",
    "south korea": "korea republic",
    "north korea": "korea dpr",
    "bosnia herzegovina": "bosnia and herzegovina",

    # ---------- জার্মানি ----------
    "borussia dortmund": "dortmund",
    "bvb dortmund": "dortmund",
    "dortmund": "dortmund",
    "1 fc koln": "koln",
    "fc koln": "koln",
    "koln": "koln",
    "vfb stuttgart": "stuttgart",
    "stuttgart": "stuttgart",
    "sc paderborn 07": "paderborn",
    "sc paderborn": "paderborn",
    "sv 07 elversberg": "elversberg",
    "elversberg": "elversberg",
    "1 fc union berlin": "union berlin",
    "union berlin": "union berlin",
    "borussia monchengladbach": "gladbach",
    "borussia m gladbach": "gladbach",
    "m gladbach": "gladbach",
    "gladbach": "gladbach",
    "eintracht frankfurt": "eintracht",
    "eintracht": "eintracht",
    "sg dynamo dresden": "dynamo dresden",
    "dynamo dresden": "dynamo dresden",
    "energie cottbus": "cottbus",
    "cottbus": "cottbus",
    "fc augsburg": "augsburg",
    "augsburg": "augsburg",
    "rb leipzig": "leipzig",
    "leipzig": "leipzig",
    "bayer leverkusen": "leverkusen",
    "leverkusen": "leverkusen",

    # ---------- ইংল্যান্ড ----------
    "ipswich town": "ipswich",
    "ipswich": "ipswich",
    "newcastle united": "newcastle utd",
    "newcastle utd": "newcastle utd",
    "sheffield united": "sheff utd",
    "sheff utd": "sheff utd",
    "wolverhampton": "wolves",
    "wolverhampton wanderers": "wolves",
    "wolves": "wolves",
    "west ham united": "west ham",
    "west ham": "west ham",
    "charlton athletic": "charlton",
    "charlton": "charlton",
    "blackburn rovers": "blackburn",
    "blackburn": "blackburn",
    "derby county": "derby",
    "derby": "derby",
    "cardiff city": "cardiff",
    "cardiff": "cardiff",
    "birmingham city": "birmingham",
    "birmingham": "birmingham",
    "swansea city": "swansea",
    "swansea": "swansea",
    "leeds united": "leeds utd",
    "leeds utd": "leeds utd",
    "leeds": "leeds utd",
    "liverpool fc": "liverpool",
    "liverpool": "liverpool",
    "nottingham forest": "nottm forest",
    "nottm forest": "nottm forest",
    "manchester city": "man city",
    "man city": "man city",
    "manchester united": "man utd",
    "man utd": "man utd",
    "tottenham hotspur": "tottenham",
    "tottenham": "tottenham",
    "brighton hove albion": "brighton",
    "brighton": "brighton",
    "arsenal fc": "arsenal",
    "arsenal": "arsenal",
    "chelsea fc": "chelsea",
    "chelsea": "chelsea",
    "everton fc": "everton",
    "everton": "everton",
    "aston villa": "aston villa",
    "coventry city": "coventry",
    "coventry": "coventry",
    "bournemouth": "bournemouth",
    "sunderland afc": "sunderland",
    "sunderland": "sunderland",
    "lincoln city": "lincoln",
    "lincoln": "lincoln",
    "norwich city": "norwich",
    "norwich": "norwich",
    "portsmouth fc": "portsmouth",
    "portsmouth": "portsmouth",
    "oxford utd": "oxford utd",
    "blackpool fc": "blackpool",
    "blackpool": "blackpool",
    "notts county": "notts county",
    "plymouth argyle": "plymouth",
    "plymouth": "plymouth",
    "mk dons": "mk dons",
    "cambridge utd": "cambridge",
    "cambridge": "cambridge",
    "mansfield town": "mansfield",
    "mansfield": "mansfield",
    "wycombe wanderers": "wycombe",
    "wycombe": "wycombe",
    "luton town": "luton",
    "luton": "luton",
    "wigan athletic": "wigan",
    "wigan": "wigan",
    "huddersfield town": "huddersfield",
    "huddersfield": "huddersfield",
    "leyton orient": "leyton orient",
    "doncaster rovers": "doncaster",
    "doncaster": "doncaster",
    "bromley": "bromley",
    "bradford city": "bradford",
    "bradford": "bradford",
    "afc wimbledon": "afc wimbledon",

    # ---------- স্পেন ----------
    "cadiz cf": "cadiz",
    "cadiz": "cadiz",
    "ce sabadell": "sabadell",
    "sabadell": "sabadell",
    "real betis": "betis",
    "betis": "betis",
    "real racing club": "racing santander",
    "racing santander": "racing santander",
    "real sociedad b": "sociedad b",
    "sociedad b": "sociedad b",
    "rayo vallecano": "rayo",
    "rayo": "rayo",
    "deportivo alaves": "alaves",
    "alaves": "alaves",
    "levante ud": "levante",
    "levante": "levante",
    "malaga cf": "malaga",
    "malaga": "malaga",
    "fc barcelona": "barcelona",
    "barcelona": "barcelona",
    "real oviedo": "oviedo",
    "oviedo": "oviedo",
    "ud las palmas": "las palmas",
    "las palmas": "las palmas",
    "celta fortuna": "celta b",
    "celta b": "celta b",
    "atletico madrid": "atletico",
    "atletico": "atletico",
    "athletic bilbao": "athletic club",
    "athletic club": "athletic club",
    "villarreal cf": "villarreal",
    "villarreal": "villarreal",
    "real madrid": "real madrid",
    "sevilla fc": "sevilla",
    "sevilla": "sevilla",

    # ---------- ইতালি ----------
    "paris saint germain": "psg",
    "paris st germain": "psg",
    "psg": "psg",
    "ac milan": "milan",
    "milan": "milan",
    "inter milan": "inter",
    "inter": "inter",
    "as roma": "roma",
    "roma": "roma",
    "ssc napoli": "napoli",
    "napoli": "napoli",
    "juventus fc": "juventus",
    "juventus": "juventus",
    "como 1907": "como",
    "como": "como",
    "cagliari calcio": "cagliari",
    "cagliari": "cagliari",
    "venezia fc": "venezia",
    "venezia": "venezia",
    "us lecce": "lecce",
    "lecce": "lecce",
    "sassuolo": "sassuolo",
    "bologna fc": "bologna",
    "bologna": "bologna",

    # ---------- ফ্রান্স ----------
    "paris fc": "paris fc",
    "olympique lyonnais": "lyon",
    "lyon": "lyon",
    "olympique marseille": "marseille",
    "marseille": "marseille",
    "ogc nice": "nice",
    "nice": "nice",
    "rc lens": "lens",
    "lens": "lens",
    "rc strasbourg": "strasbourg",
    "strasbourg": "strasbourg",
    "stade brestois": "brest",
    "brest": "brest",
    "le havre ac": "le havre",
    "le havre": "le havre",
    "as monaco": "monaco",
    "monaco": "monaco",
    "losc lille": "lille",
    "lille": "lille",
    "stade rennais": "rennes",
    "rennes": "rennes",
    "le mans fc": "le mans",
    "le mans": "le mans",
    "angers sco": "angers",
    "angers": "angers",
    "troyes ac": "troyes",
    "troyes": "troyes",

    # ---------- নেদারল্যান্ডস ----------
    "fc utrecht": "utrecht",
    "utrecht": "utrecht",
    "fortuna sittard": "sittard",
    "sittard": "sittard",
    "sc heerenveen": "heerenveen",
    "heerenveen": "heerenveen",
    "go ahead eagles": "go ahead",
    "go ahead": "go ahead",
    "pec zwolle": "zwolle",
    "zwolle": "zwolle",
    "excelsior rotterdam": "excelsior",
    "excelsior": "excelsior",
    "ajax amsterdam": "ajax",
    "ajax": "ajax",
    "psv eindhoven": "psv",
    "psv": "psv",
    "feyenoord rotterdam": "feyenoord",
    "feyenoord": "feyenoord",

    # ---------- পর্তুগাল ----------
    "sporting cp": "sporting",
    "sporting": "sporting",
    "sl benfica": "benfica",
    "benfica": "benfica",
    "fc porto": "porto",
    "porto": "porto",
    "cs maritimo": "maritimo",
    "maritimo": "maritimo",
    "rio ave fc": "rio ave",
    "rio ave": "rio ave",
    "gil vicente fc": "gil vicente",
    "gil vicente": "gil vicente",
    "estoril praia": "estoril",
    "estoril": "estoril",
    "santa clara": "santa clara",

    # ---------- সৌদি আরব ----------
    "al ettifaq": "al ettifaq",
    "al ettifaq fc": "al ettifaq",
    "al hazm": "al hazm",
    "al hazem": "al hazm",
    "al-hazm": "al hazm",
    "al-hazem": "al hazm",
    "al nassr": "al nassr",
    "al-nassr": "al nassr",
    "al shabab": "al shabab",
    "al-shabab": "al shabab",
    "al hilal": "al hilal",
    "al-hilal": "al hilal",
    "al ittihad": "al ittihad",
    "al-ittihad": "al ittihad",

    # ---------- তুরস্ক ----------
    "eyupspor": "eyupspor",
    "eyupspor sk": "eyupspor",
    "galatasaray sk": "galatasaray",
    "galatasaray": "galatasaray",

    # ---------- ভারত ----------
    "northeast united": "northeast utd",
    "north east united": "northeast utd",
    "northeast united fc": "northeast utd",
    "northeast utd": "northeast utd",
    "inter kashi fc": "inter kashi",
    "inter kashi": "inter kashi",

    # ---------- US / NBA / NFL ----------
    "memphis grizzlies": "memphis grizzlies",
    "milwaukee bucks": "milwaukee bucks",
    "washington wizards": "washington wizards",
    "charlotte hornets": "charlotte hornets",
    "philadelphia 76ers": "philadelphia 76ers",
    "orlando magic": "orlando magic",
    "cleveland cavaliers": "cleveland cavaliers",
    "golden state warriors": "golden state warriors",
    "miami heat": "miami heat",
    "new york knicks": "new york knicks",
    "phoenix suns": "phoenix suns",
    "minnesota timberwolves": "minnesota timberwolves",
    "utah jazz": "utah jazz",
    "denver nuggets": "denver nuggets",
    "portland trail blazers": "portland trail blazers",
    "atlanta hawks": "atlanta hawks",

    "philadelphia eagles": "philadelphia eagles",
    "indianapolis colts": "indianapolis colts",
    "new york jets": "new york jets",
    "denver broncos": "denver broncos",
    "miami dolphins": "miami dolphins",
    "chicago bears": "chicago bears",
    "baltimore ravens": "baltimore ravens",
    "tampa bay buccaneers": "tampa bay buccaneers",
    "cincinnati bengals": "cincinnati bengals",
    "kansas city chiefs": "kansas city chiefs",
    "detroit lions": "detroit lions",
    "tennessee titans": "tennessee titans",
    "washington commanders": "washington commanders",
    "houston texans": "houston texans",
    "carolina panthers": "carolina panthers",
    "new orleans saints": "new orleans saints",
    "cleveland browns": "cleveland browns",
    "atlanta falcons": "atlanta falcons",
    "las vegas raiders": "las vegas raiders",
    "los angeles chargers": "los angeles chargers",
    "san francisco 49ers": "san francisco 49ers",
    "los angeles rams": "los angeles rams",
    "seattle seahawks": "seattle seahawks",
    "new york giants": "new york giants",
    "green bay packers": "green bay packers",
    "buffalo bills": "buffalo bills",

    # ---------- মেক্সিকো ----------
    "cruz azul": "cruz azul",
    "cd guadalajara": "guadalajara",
    "guadalajara": "guadalajara",

    # ---------- ক্রিকেট ----------
    "st johns red storm": "st johns red storm",

    # ---------- মহিলা দল ----------
    "hb koge": "koge",
    "koge w": "koge",
    "oudheverlee leuven w": "oudheverlee leuven",
}

# corrupt / placeholder টিম — এগুলো থাকলে ম্যাচ বাদ যাবে
BLACKLIST_TEAMS = {
    "motherfucker", "unknown", "tbd", "tbc", "team 1", "team 2",
}

WOMEN_SUFFIX_RE = re.compile(
    r"\(w\)|\(women\)|\(women's\)|\bw\b|\bwomen\b|\bwomen's\b|\bladies\b|\bfeminine\b",
    re.IGNORECASE,
)


def normalize_team_name(name):
    """টিমের নাম normalize — duplicate ধরার জন্য।
    - lowercase
    - unicode decompose (ø→o, ü→u)
    - (W), Women সাফিক্স সরানো
    - punctuation বাদ
    - alias apply
    """
    if name is None:
        return ""
    s = str(name).strip().lower()
    # unicode → ascii
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    # Women সাফিক্স সরাও
    s = WOMEN_SUFFIX_RE.sub(" ", s)
    # punctuation → space
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    # alias
    return TEAM_ALIASES.get(s, s)


# ============================================================
# HELPERS
# ============================================================

def fetch_json(url):
    req = Request(url, headers={"User-Agent": "master-sports-fetcher/1.0"})
    with urlopen(req, timeout=30) as resp:
        return json.load(resp)


def normalize_text(value):
    if value is None:
        return ""
    value = str(value).strip().lower()
    value = re.sub(r"\s+", " ", value)
    value = re.sub(r"\s+vs\.?\s+", " vs ", value)
    value = re.sub(r"[^a-z0-9\s]", "", value)
    return re.sub(r"\s+", " ", value).strip()


def generate_event_id(match):
    if not isinstance(match, dict):
        return "evt_unknown"
    category = normalize_text(match.get("Category", ""))
    event_name = normalize_text(match.get("event_name", ""))
    info = match.get("eventInfo", {}) or {}
    team_a = normalize_team_name(info.get("teamA", ""))
    team_b = normalize_team_name(info.get("teamB", ""))
    tournament = normalize_text(info.get("eventName", ""))
    start = normalize_text(info.get("startTime", ""))
    parts = [category, team_a, team_b, tournament]
    identity = "|".join(p for p in parts if p)
    if not identity:
        identity = "|".join(p for p in [category, event_name, start] if p)
    if not identity:
        identity = "unknown_event"
    h = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]
    return f"evt_{h}"


def decode_drm_b64(drm_b64):
    if not drm_b64:
        return None

    raw = str(drm_b64).strip()

    # plain KID:KEY হলে সরাসরি ফেরত (32 hex : 32 hex)
    if re.match(r"^[0-9a-fA-F]{32}:[0-9a-fA-F]{32}$", raw):
        return raw.lower()

    # পুরনো base64 লজিক
    try:
        decoded = base64.b64decode(raw).decode("utf-8").strip()
        if ":" in decoded:
            return decoded
    except Exception:
        pass
    return None


def extract_drm_from_url(stream_url):
    if not stream_url:
        return stream_url, None
    if "drmLicense=" in stream_url:
        try:
            base_url, params = stream_url.split("drmLicense=", 1)
            if "?" in base_url:
                base_url = base_url.split("?")[0]
            drm_key = params.split("&")[0].strip()
            return base_url, drm_key
        except Exception:
            pass
    return stream_url, None


def join_kid_key(kid, key):
    if kid and key:
        return f"{str(kid).strip()}:{str(key).strip()}"
    return None


def parse_start_time(value, fmt):
    if not value:
        return None
    try:
        return datetime.strptime(str(value).strip(), fmt).replace(
            tzinfo=BD_TIMEZONE
        )
    except (ValueError, TypeError):
        return None


def parse_event_start_time(match):
    if not isinstance(match, dict):
        return None
    event_info = match.get("eventInfo", {})
    start_time_str = event_info.get("startTime", "")
    if not start_time_str:
        return None
    try:
        return datetime.strptime(start_time_str, API2_START_FORMAT).replace(tzinfo=BD_TIMEZONE)
    except (ValueError, TypeError):
        return None


def stream_priority_rank(name):
    n = str(name or "").lower()
    for i, kw in enumerate(STREAM_PRIORITY_KEYWORDS):
        if kw in n:
            return i
    return len(STREAM_PRIORITY_KEYWORDS)


def get_event_name(match):
    return str(match.get("event_name", "Unknown Event")).strip()


def get_source_status(match):
    return str(match.get("status", match.get("match_status", ""))).strip().upper()


# ============================================================
# CHANNEL RENAME: manual_control.json-er source_name -> LiveZoneTV
# ============================================================

def apply_channel_rename(matches, manual):
    """
    manual_control.json-er 'source_name' (string OR list of strings)
    ke TARGET_APP_NAME ('LiveZoneTV') diye replace kore.

    - suffix (LIVE / HD / FHD / AQ / [IND] ...) as-is thake
    - case-insensitive
    - list-e joto name-i dei na keno, sob replace hobe
    """
    raw = manual.get("source_name", "")

    if isinstance(raw, str):
        source_names = [raw.strip()] if raw.strip() else []
    elif isinstance(raw, list):
        source_names = [str(x).strip() for x in raw if str(x).strip()]
    else:
        source_names = []

    if not source_names:
        print("[RENAME] source_name not set -> skipped")
        return 0

    patterns = []
    for name in source_names:
        escaped = re.escape(name)
        pattern = re.compile(rf"\b{escaped}\b", re.IGNORECASE)
        patterns.append((name, pattern))

    changed = 0
    for m in matches:
        streams = m.get("streams", [])
        if not isinstance(streams, list):
            continue

        for s in streams:
            if not isinstance(s, dict):
                continue

            old = str(s.get("channel_name", "")).strip()
            if not old:
                continue

            new = old
            for _, pattern in patterns:
                new = pattern.sub(TARGET_APP_NAME, new)

            if new != old:
                s["channel_name"] = new
                changed += 1

    print(
        f"[RENAME] {source_names} -> '{TARGET_APP_NAME}': "
        f"{changed} streams updated"
    )
    return changed


# ============================================================
# API1  ->  MASTER FORMAT
# ============================================================

def adapt_api1_event(event, now):
    if not isinstance(event, dict):
        return None

    league = str(event.get("league", "")).strip()
    if "|" in league:
        category, tournament = league.split("|", 1)
        category = category.strip()
        tournament = tournament.strip()
    else:
        category = league
        tournament = league

    team_a = str(event.get("team1", "")).strip()
    team_b = str(event.get("team2", "")).strip()

    date_str = str(event.get("date", "")).strip()
    time_str = str(event.get("time", "")).strip()

    start_time_out = ""
    start_dt = None
    if date_str and time_str:
        start_dt = parse_start_time(
            f"{date_str} {time_str}", API1_START_FORMAT
        )
        if start_dt:
            start_time_out = start_dt.strftime(API1_START_OUT_FORMAT)
        else:
            start_time_out = f"{date_str} {time_str}"

    status = "UPCOMING"

    event_info = {
        "teamA": team_a,
        "teamB": team_b,
        "teamAFlag": str(event.get("logo1", "")).strip(),
        "teamBFlag": str(event.get("logo2", "")).strip(),
        "eventName": tournament,
        "event_logo": str(event.get("leagueLogo", "")).strip(),
        "startTime": start_time_out,
    }

    streams_out = []
    for s in event.get("streams", []) or []:
        if not isinstance(s, dict):
            continue
        url = str(s.get("url", "")).strip()
        if not url:
            continue
        clean_url, url_drm_key = extract_drm_from_url(url)
        out = {
            "channel_name": str(s.get("name", "")).strip(),
            "stream_url": clean_url,
        }
        ref = str(s.get("referer", "")).strip()
        if ref:
            out["referer"] = ref
        ua = str(s.get("userAgent", "")).strip()
        if ua:
            out["user_agent"] = ua
        drm_key = url_drm_key
        b64_drm = decode_drm_b64(s.get("drm"))
        if b64_drm:
            drm_key = b64_drm
        if drm_key:
            out["drm_key"] = drm_key
        streams_out.append(out)

    match = {
        "status": status,
        "Category": category or "Other",
        "event_name": (
            f"{team_a} Vs {team_b}".strip()
            if (team_a or team_b)
            else tournament or "Unknown Event"
        ),
        "eventInfo": event_info,
        "streams": streams_out,
        "id": generate_event_id({
            "Category": category,
            "event_name": tournament,
            "eventInfo": event_info,
        }),
        "isHot": bool(event.get("isHot", False)),
    }
    return match


# ============================================================
# API2 / API3  ->  MASTER FORMAT
# ============================================================

def adapt_api2_match(match):
    if not isinstance(match, dict):
        return None
    out = copy.deepcopy(match)
    out.setdefault("Category", "Other")
    out.setdefault("event_name", "Unknown Event")
    out.setdefault("eventInfo", {})
    out.setdefault("streams", [])
    out.setdefault("status", "UPCOMING")
    out.setdefault("isHot", False)
    for s in out["streams"]:
        if not isinstance(s, dict):
            continue
        if "drm_key" not in s:
            dk = join_kid_key(s.get("kid"), s.get("key"))
            if dk:
                s["drm_key"] = dk
        s.pop("kid", None)
        s.pop("key", None)
    if not str(out.get("id", "")).strip():
        out["id"] = generate_event_id(out)
    return out


# ============================================================
# DEDUP + MERGE  (fix duplicate)
# ============================================================

def _match_identity(match):
    """match থেকে normalized identity বের করে (team, eventName, date)।"""
    info = match.get("eventInfo", {}) or {}
    category = normalize_text(match.get("Category", ""))
    team_a = normalize_team_name(info.get("teamA", ""))
    team_b = normalize_team_name(info.get("teamB", ""))
    event_name = normalize_text(
        info.get("eventName", "") or match.get("event_name", "")
    )

    # ---- date বের করা: DD/MM/YYYY ----
    start = str(info.get("startTime", "")).strip()
    date_part = ""
    if start:
        # প্রথম token = date (space দিয়ে split)
        first = start.split(" ")[0] if " " in start else start
        if re.match(r"^\d{1,2}/\d{1,2}/\d{4}$", first):
            date_part = first
        else:
            date_part = first[:10]

    return {
        "category": category,
        "team_a": team_a,
        "team_b": team_b,
        "event_name": event_name,
        "date": date_part,
    }


def is_valid_match(match):
    """corrupt / placeholder টিম বাদ দেয়।"""
    ident = _match_identity(match)
    for t in (ident["team_a"], ident["team_b"]):
        if t in BLACKLIST_TEAMS:
            return False
    # ✅ NEW: teamA == teamB হলে placeholder (Darts Vs Darts, SNOOKER Vs SNOOKER ইত্যাদি)
    if ident["team_a"] and ident["team_a"] == ident["team_b"]:
        return False
    return True


def _is_same_match(a_ident, b_ident):
    """দুই match একই কিনা (duplicate detection rules)।"""

    # category আলাদা হলে কখনোই এক নয়
    if a_ident["category"] != b_ident["category"]:
        return False

    a_ta, a_tb = a_ident["team_a"], a_ident["team_b"]
    b_ta, b_tb = b_ident["team_a"], b_ident["team_b"]

    # ---------- Rule 0: date enforce (দুইটারই date থাকলে) ----------
    if a_ident["date"] and b_ident["date"] and a_ident["date"] != b_ident["date"]:
        return False

    # ---------- Rule 1: teamA ও teamB দুটোই মিলছে → merge ----------
    if a_ta and a_tb and a_ta == b_ta and a_tb == b_tb:
        return True

    # ---------- Rule 1b: টিমের ক্রম উল্টে গেলেও merge ----------
    if a_ta and a_tb and a_ta == b_tb and a_tb == b_ta:
        return True

    # ---------- Rule 2: eventName মিলছে + date মিলছে + অন্তত একটা team মিলছে ----------
    if (
        a_ident["event_name"]
        and a_ident["event_name"] == b_ident["event_name"]
        and a_ident["date"]
        and a_ident["date"] == b_ident["date"]
    ):
        teams_overlap = (
            (a_ta and (a_ta == b_ta or a_ta == b_tb))
            or (a_tb and (a_tb == b_ta or a_tb == b_tb))
        )
        if teams_overlap:
            return True

    # ---------- Rule 3: date মিলছে + দুই team pair মিলছে (eventName ভিন্ন হলেও) ----------
    # API3-তে eventName ভিন্ন বানানে থাকতে পারে (Saudi League vs Saudi Pro League)
    if a_ident["date"] and a_ident["date"] == b_ident["date"]:
        a_pair = {a_ta, a_tb} - {""}
        b_pair = {b_ta, b_tb} - {""}
        if len(a_pair) >= 1 and a_pair == b_pair:
            return True

    return False


def _find_existing_match(master_list, new_match):
    """master list-এ same match খুঁজে ফেরত দেয়; না পেলে None।"""
    new_ident = _match_identity(new_match)
    for existing in master_list:
        if _is_same_match(_match_identity(existing), new_ident):
            return existing
    return None


def merge_streams_into(target_streams, new_streams):
    """stream merge — URL মিললে metadata enrich, নতুন হলে append।"""
    by_url = {
        str(s.get("stream_url", "")).strip(): s
        for s in target_streams if isinstance(s, dict)
    }
    added = 0
    for s in new_streams:
        if not isinstance(s, dict):
            continue
        url = str(s.get("stream_url", "")).strip()
        if not url:
            continue
        if url in by_url:
            existing = by_url[url]
            for k in ("drm_key", "referer", "user_agent"):
                if not existing.get(k) and s.get(k):
                    existing[k] = s[k]
        else:
            target_streams.append(copy.deepcopy(s))
            by_url[url] = target_streams[-1]
            added += 1
    return added


def merge_matches(api2_matches, api1_matches):
    """API2 primary, API1 থেকে stream ও নতুন match merge।"""
    # corrupt data বাদ
    api2_matches = [m for m in api2_matches if is_valid_match(m)]
    api1_matches = [m for m in api1_matches if is_valid_match(m)]

    master = []

    # ১) API2 সব ঢোকাই
    for m in api2_matches:
        existing = _find_existing_match(master, m)
        if existing is not None:
            merge_streams_into(existing["streams"], m.get("streams", []))
            existing["isHot"] = bool(existing.get("isHot") or m.get("isHot"))
        else:
            master.append(m)

    # ২) API1 merge / add
    added_from_api1 = 0
    merged_streams = 0
    for m in api1_matches:
        existing = _find_existing_match(master, m)
        if existing is not None:
            merged_streams += merge_streams_into(existing["streams"], m.get("streams", []))
            existing["isHot"] = bool(existing.get("isHot") or m.get("isHot"))
        else:
            master.append(m)
            added_from_api1 += 1

    return master, added_from_api1, merged_streams


def dedup_final_pass(matches):
    """Final safety net — id + identity ভিত্তিক dedup।

    - প্রথমে id দিয়ে চেক (সবচেয়ে নির্ভরযোগ্য)
    - তারপর identity (category + team_pair + date) দিয়ে চেক

    একই দিনে একই দুই টিমের দুইটা আলাদা ম্যাচ (double header) থাকলে
    সেটাও merge হয়ে যাবে — এটা rare, মেনে নেওয়া হয়েছে।
    """
    result = []
    by_id = {}
    by_key = {}

    status_rank = {"LIVE": 0, "UPCOMING": 1, "ENDED": 2}

    for m in matches:
        mid = str(m.get("id", "")).strip()

        # ---------- ১. id দিয়ে চেক ----------
        if mid and mid in by_id:
            existing = by_id[mid]
            merge_streams_into(existing["streams"], m.get("streams", []))
            existing["isHot"] = bool(existing.get("isHot") or m.get("isHot"))
            if status_rank.get(m.get("status"), 3) < status_rank.get(existing.get("status"), 3):
                existing["status"] = m["status"]
            continue

        # ---------- ২. identity দিয়ে চেক ----------
        ident = _match_identity(m)
        team_pair = tuple(sorted([ident["team_a"], ident["team_b"]]))

        if team_pair[0] or team_pair[1]:
            key = (ident["category"], team_pair, ident["date"])
        else:
            key = (ident["category"], ("__no_team__",), ident["event_name"] + "|" + ident["date"])

        if key in by_key:
            existing = by_key[key]
            merge_streams_into(existing["streams"], m.get("streams", []))
            existing["isHot"] = bool(existing.get("isHot") or m.get("isHot"))
            if status_rank.get(m.get("status"), 3) < status_rank.get(existing.get("status"), 3):
                existing["status"] = m["status"]
        else:
            by_key[key] = m
            if mid:
                by_id[mid] = m
            result.append(m)

    return result


# ============================================================
# SORTING
# ============================================================

def sort_streams_by_priority(match):
    streams = match.get("streams", [])
    if not isinstance(streams, list):
        return
    streams.sort(key=lambda s: stream_priority_rank(s.get("channel_name", "")))


def sort_matches_by_status(matches):
    order = {"LIVE": 0, "UPCOMING": 1, "ENDED": 2}
    matches.sort(key=lambda m: order.get(str(m.get("status", "")).strip().upper(), 1))


# ============================================================
# MANUAL CONTROL
# ============================================================

def load_manual_control():
    try:
        with open(MANUAL_CONTROL_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except FileNotFoundError:
        print(f"[MANUAL] {MANUAL_CONTROL_FILE} not found.")
        return {}
    except json.JSONDecodeError as e:
        print(f"[MANUAL] Invalid JSON: {e}")
        return {}


def apply_status_override(match, manual):
    eid = str(match.get("id", "")).strip()
    if not eid:
        return False
    overrides = manual.get("status_override", {})
    if not isinstance(overrides, dict) or eid not in overrides:
        return False
    new_status = str(overrides[eid]).strip().upper()
    if not new_status:
        return False
    match["status"] = new_status
    print(f"[MANUAL STATUS] {eid} -> {new_status}")
    return True


def apply_manual_events_and_streams(matches, manual):
    # merge_events — ২টা ID-র ম্যাচ merge করে এক করো
    merge_pairs = manual.get("merge_events", []) or []
    if isinstance(merge_pairs, list) and merge_pairs:
        by_id = {str(m.get("id", "")).strip(): m for m in matches}
        drop_ids = set()
        for pair in merge_pairs:
            if not isinstance(pair, list) or len(pair) != 2:
                continue
            keep_id = str(pair[0]).strip()
            drop_id = str(pair[1]).strip()
            if keep_id == drop_id:
                continue
            keep_m = by_id.get(keep_id)
            drop_m = by_id.get(drop_id)
            if not keep_m or not drop_m:
                print(f"[MANUAL MERGE] skipped: {pair} (one id missing)")
                continue
            added = merge_streams_into(
                keep_m.setdefault("streams", []),
                drop_m.get("streams", [])
            )
            keep_m["isHot"] = bool(keep_m.get("isHot") or drop_m.get("isHot"))
            drop_ids.add(drop_id)
            print(f"[MANUAL MERGE] {drop_id} -> {keep_id} (+{added} streams)")
        if drop_ids:
            matches = [m for m in matches if str(m.get("id", "")).strip() not in drop_ids]
            print(f"[MANUAL MERGE] Removed duplicate events: {len(drop_ids)}")

    remove_ids = {str(x).strip() for x in manual.get("remove_events", []) or [] if str(x).strip()}
    if remove_ids:
        before = len(matches)
        matches = [m for m in matches if str(m.get("id", "")).strip() not in remove_ids]
        print(f"[MANUAL] Events removed: {before - len(matches)}")

    remove_streams = manual.get("remove_streams", {}) or {}
    if isinstance(remove_streams, dict):
        for m in matches:
            eid = str(m.get("id", "")).strip()
            names = remove_streams.get(eid)
            if not isinstance(names, list):
                continue
            names_set = {str(n).strip().lower() for n in names if str(n).strip()}
            streams = m.get("streams", [])
            m["streams"] = [s for s in streams if str(s.get("channel_name", "")).strip().lower() not in names_set]

    add_streams = manual.get("add_streams", {}) or {}
    if isinstance(add_streams, dict):
        for m in matches:
            eid = str(m.get("id", "")).strip()
            new_list = add_streams.get(eid)
            if not isinstance(new_list, list):
                continue
            existing = m.setdefault("streams", [])
            seen = {str(s.get("channel_name", "")).strip().lower() for s in existing}
            for s in new_list:
                if not isinstance(s, dict):
                    continue
                name = str(s.get("channel_name", "")).strip()
                url = str(s.get("stream_url", "")).strip()
                if not name or not url or name.lower() in seen:
                    continue
                existing.append(copy.deepcopy(s))
                seen.add(name.lower())

    add_events = manual.get("add_events", []) or []
    if isinstance(add_events, list):
        existing_ids = {str(m.get("id", "")).strip() for m in matches}
        for ev in add_events:
            if not isinstance(ev, dict):
                continue
            ev = copy.deepcopy(ev)
            eid = str(ev.get("id", "")).strip() or generate_event_id(ev)
            base = eid
            i = 2
            while eid in existing_ids:
                eid = f"{base}_manual_{i}"
                i += 1
            ev["id"] = eid
            ev.setdefault("streams", [])
            ev.setdefault("isHot", False)
            ev.setdefault("status", "UPCOMING")
            matches.append(ev)
            existing_ids.add(eid)
            print(f"[MANUAL] Event added: {eid}")

    return matches


def apply_hot_events(matches, manual):
    hot_ids = manual.get("hot_events", []) or []
    hot_set = {str(x).strip() for x in hot_ids if str(x).strip()}
    for m in matches:
        eid = str(m.get("id", "")).strip()
        m["isHot"] = eid in hot_set
    return len(hot_set)


# ============================================================
# VALIDATION / CLEANUP
# ============================================================

def remove_empty_stream_urls(matches):
    removed = 0
    for m in matches:
        streams = m.get("streams", [])
        if not isinstance(streams, list):
            continue
        kept = []
        for s in streams:
            if not isinstance(s, dict):
                continue
            raw_url = str(s.get("stream_url", s.get("url", ""))).strip()
            url, url_drm = extract_drm_from_url(raw_url)
            if not url:
                removed += 1
                continue
            s["stream_url"] = url
            if url_drm and "drm_key" not in s:
                s["drm_key"] = url_drm
            kept.append(s)
        m["streams"] = kept
    return removed


# ============================================================
# STATUS UPDATE (CORE LOGIC)
# ============================================================

def update_match_status(match, now_bd, manual_control):
    source_status = get_source_status(match)

    # ১. ম্যানুয়াল ওভাররাইড
    if apply_status_override(match, manual_control):
        return match["status"]

    has_streams = bool(match.get("streams", []))
    start_dt = parse_event_start_time(match)

    # ২. API ২-এর স্ট্যাটাস (সোর্স অফ ট্রুথ)
    if source_status:
        if source_status in ENDED_SOURCE_STATUSES:
            match["status"] = "ENDED"
            return "ENDED"
        elif source_status in LIVE_SOURCE_STATUSES:
            match["status"] = "LIVE"
            return "LIVE"
        elif source_status in UPCOMING_SOURCE_STATUSES:
            if has_streams and start_dt:
                diff_minutes = (now_bd - start_dt).total_seconds() / 60
                if diff_minutes >= -10:
                    match["status"] = "LIVE"
                    return "LIVE"
            match["status"] = "UPCOMING"
            return "UPCOMING"

    # ৩. API ১-এর জন্য লজিক (স্ট্রিম থাকলে)
    if has_streams and start_dt:
        diff_minutes = (now_bd - start_dt).total_seconds() / 60
        if diff_minutes >= -10:
            if diff_minutes > 600:
                match["status"] = "ENDED"
                return "ENDED"
            else:
                match["status"] = "LIVE"
                return "LIVE"

    # ৪. ফলব্যাক
    if start_dt:
        diff_minutes = (now_bd - start_dt).total_seconds() / 60
        if -10 <= diff_minutes <= 600:
            match["status"] = "LIVE"
            return "LIVE"
        elif diff_minutes > 600:
            match["status"] = "ENDED"
            return "ENDED"
        else:
            match["status"] = "UPCOMING"
            return "UPCOMING"

    match["status"] = "UPCOMING"
    return "UPCOMING"


def update_all_match_statuses(matches, now_bd, manual_control):
    live_count = 0
    upcoming_count = 0
    ended_count = 0

    for match in matches:
        status = update_match_status(match, now_bd, manual_control)
        if status == "LIVE":
            live_count += 1
        elif status == "UPCOMING":
            upcoming_count += 1
        elif status == "ENDED":
            ended_count += 1

    return live_count, upcoming_count, ended_count


# ============================================================
# MAIN
# ============================================================

def main():
    output_file = sys.argv[1] if len(sys.argv) > 1 else "master_sports.json"
    now = datetime.now(BD_TIMEZONE)

    print("=" * 70)
    print("MASTER SPORTS BUILDER")
    print("BD Now:", now.strftime(API2_START_FORMAT))
    print("=" * 70)

    try:
        # 0. Manual control
        manual = load_manual_control()

        enable_api1 = bool(manual.get("enable_api1", True))
        enable_api2 = bool(manual.get("enable_api2", True))
        enable_api3 = bool(manual.get("enable_api3", True))

        if not enable_api1 and not enable_api2 and not enable_api3:
            print("WARNING: All APIs (1, 2, 3) are disabled in manual_control.json")
            print("         Building empty output...")

        # ---------- 1. FETCH ----------
        api1_raw = []
        if enable_api1:
            print("[FETCH] API1 ...")
            api1_data = fetch_json(API1_URL)
            api1_raw = api1_data.get("events", []) if isinstance(api1_data, dict) else []
            print(f"  API1 events: {len(api1_raw)}")
        else:
            print("[FETCH] API1 DISABLED (manual_control)")

        api2_raw = []
        if enable_api2:
            print("[FETCH] API2 ...")
            api2_data = fetch_json(API2_URL)
            api2_raw = api2_data.get("matches", []) if isinstance(api2_data, dict) else []
            print(f"  API2 matches: {len(api2_raw)}")
        else:
            print("[FETCH] API2 DISABLED (manual_control)")

        api3_raw = []
        if enable_api3:
            print("[FETCH] API3 ...")
            api3_data = fetch_json(API3_URL)
            api3_raw = api3_data.get("matches", []) if isinstance(api3_data, dict) else []
            print(f"  API3 matches: {len(api3_raw)}")
        else:
            print("[FETCH] API3 DISABLED (manual_control)")

        # ---------- 2. ADAPT ----------
        api1_matches = []
        for ev in api1_raw:
            m = adapt_api1_event(ev, now)
            if m:
                api1_matches.append(m)
        print(f"[ADAPT] API1 -> master: {len(api1_matches)}")

        api2_matches = []
        for ev in api2_raw:
            m = adapt_api2_match(ev)
            if m:
                api2_matches.append(m)
        print(f"[ADAPT] API2 -> master: {len(api2_matches)}")

        api3_matches = []
        for ev in api3_raw:
            m = adapt_api2_match(ev)
            if m:
                api3_matches.append(m)
        print(f"[ADAPT] API3 -> master: {len(api3_matches)}")

        # ---------- 3. MERGE ----------
        merged, added1, merged_streams = merge_matches(api2_matches, api1_matches)
        print(
            f"[MERGE] After API1: {len(merged)} total "
            f"(new from API1: {added1}, streams merged: {merged_streams})"
        )

        merged, added3, merged_streams3 = merge_matches(merged, api3_matches)
        print(
            f"[MERGE] After API3: {len(merged)} total "
            f"(new from API3: {added3}, streams merged: {merged_streams3})"
        )

        # ---------- 3.5 FINAL DEDUP (safety net) ----------
        before_dedup = len(merged)
        merged = dedup_final_pass(merged)
        removed_dupes = before_dedup - len(merged)
        print(f"[DEDUP] Final pass: {before_dedup} -> {len(merged)} (removed {removed_dupes})")

        # ---------- 4. MANUAL CONTROL ----------
        merged = apply_manual_events_and_streams(merged, manual)

        apply_channel_rename(merged, manual)

        # ---------- 5. CLEAN ----------
        removed_empty = remove_empty_stream_urls(merged)
        print(f"[CLEAN] Empty streams removed: {removed_empty}")

        # ---------- 6. STATUS ----------
        live, upcoming, ended = update_all_match_statuses(merged, now, manual)

        # ---------- 7. SORT ----------
        for m in merged:
            sort_streams_by_priority(m)
        sort_matches_by_status(merged)

        # ---------- 8. HOT ----------
        hot_count = apply_hot_events(merged, manual)
        print(f"[HOT] Hot events: {hot_count}")

        # ---------- 9. OUTPUT ----------
        out = {
            "name": "Live and Upcoming Sports Data",
            "telegram_channel": "https://t.me/LiveZoneTV",
            "last_update_time": now.strftime("%I:%M:%S %p %d-%m-%Y"),
            "total_matches": len(merged),
            "live_match": live,
            "upcoming_match": upcoming,
            "ended_match": ended,
            "matches": merged,
        }

        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
            f.write("\n")

        print("=" * 70)
        print("SUMMARY")
        print("=" * 70)
        print(f"Total   : {len(merged)}")
        print(f"LIVE    : {live}")
        print(f"UPCOMING: {upcoming}")
        print(f"ENDED   : {ended}")
        print(f"Output  : {output_file}")
        print("=" * 70)

        return 0

    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, OSError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
