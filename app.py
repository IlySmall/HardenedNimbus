"""
app.py — Discord-Powered Premium Cloud Storage App
-----------------------------------------------------
Flask backend that uses a Discord Webhook as a "CDN" storage backend.

Responsibilities:
  1. Accept file uploads from the frontend (single or batch, tagged with
     an upload `source` tab — gallery / folders / all — and optionally a
     folder path so files can be uploaded directly into a folder).
  2. Run the actual upload as a BACKGROUND JOB so the frontend can poll
     real, live progress — including the server-side phase of pushing
     each Discord chunk — instead of the browser's upload bar jumping to
     100% the moment the file reaches our server and then going quiet.
  3. Split any file larger than CHUNK_SIZE into sequential parts before
     sending to Discord (Discord's free-tier webhook attachment cap is
     10 MB) — each part is uploaded as its own message/attachment.
  4. Push each chunk to the Discord webhook with ?wait=true so we get
     back the message JSON (permanent CDN URL + message id, needed later
     for deletion).
  5. Extract EXIF "DateTimeOriginal" from images via Pillow and store it
     as the file's "Captured Date".
  6. Persist all of this metadata — files AND folders — in nimbus.db
     (a tiny SQLite file DB), so a chunked file can always be found and
     reassembled, and folders can exist even before/after they hold files.
  7. Support deleting a file: removes every chunk's message from Discord
     AND removes its DB entry. Also supports bulk delete.
  8. Support downloading a file: reassembles all of its chunks, in
     order, back into the single original file. Also supports bulk
     download, which reassembles several files and zips them together.
  9. Support a live PREVIEW stream (with HTTP Range support) so even a
     large file that got split into several Discord chunks can still be
     watched/viewed before it's fully downloaded.
 10. Support folders as real, independently-creatable entities (so an
     empty folder still exists and still nests properly under its
     parent), not just something inferred from file paths.

Everything here talks to a real database but it is intentionally
simple so the whole project stays fairly inspectable.
"""

import os
import io
import re
import math
import time
import uuid
import zipfile
import mimetypes
import threading
import sqlite3
import random
import click
from collections import OrderedDict
from urllib.parse import urlparse, parse_qs
from datetime import datetime, UTC
import logging
from logging.handlers import RotatingFileHandler
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag
from werkzeug.security import generate_password_hash, check_password_hash
from flask import Flask, request, jsonify, render_template, Response, send_file, session, g, redirect, url_for, abort
from werkzeug.utils import secure_filename
from flask_wtf.csrf import CSRFProtect, CSRFError
from functools import wraps
import requests
import secrets
import hmac
import ipaddress

try:
    from PIL import Image, ImageOps
    from PIL.ExifTags import TAGS
except ImportError:  # Pillow is required, but fail soft so the server still boots
    Image = None
    TAGS = {}
    ImageOps = None
# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
from dotenv import load_dotenv
load_dotenv()
APP_ROOT = os.getenv("NIMBUS_DATA_DIR") or os.path.dirname(os.path.abspath(__file__))
LOGIN_WINDOW = int(os.getenv("NIMBUS_LOGIN_WINDOW_SECONDS", "300"))
LOGIN_USER_LIMIT = int(os.getenv("NIMBUS_LOGIN_USER_LIMIT", "5"))
LOGIN_IP_LIMIT = int(os.getenv("NIMBUS_LOGIN_IP_LIMIT", "20"))
if min(LOGIN_WINDOW, LOGIN_USER_LIMIT, LOGIN_IP_LIMIT) <= 0:
    raise ValueError("Login window and limits must be positive")
NIMBUS_DATABASE_PATH = os.getenv("NIMBUS_DATABASE_PATH") or os.path.join(APP_ROOT, "nimbus.db")
TEMP_STORAGE = os.path.join(APP_ROOT, "temp_storage")
LOG_DIR = os.path.join(APP_ROOT, "logs")
LOG_LEVEL = os.getenv("NIMBUS_LOG_LEVEL", "INFO").upper()
LOG_SIZE = int(os.getenv("NIMBUS_LOG_SIZE_MB", "10"))
LOG_BACKUPS = int(os.getenv("NIMBUS_LOG_BACKUPS", "5"))
CACHE_MAX_BYTES = int(os.getenv("NIMBUS_CACHE_SIZE_MB", "256")) * 1024 * 1024
THUMBNAIL_SIZE = int(os.getenv("NIMBUS_THUMBNAIL_SIZE", "320"))
THUMBNAIL_QUALITY = int(os.getenv("NIMBUS_THUMBNAIL_QUALITY", "80"))
DUMMY_PASSWORD_HASH = generate_password_hash(secrets.token_hex(32))
PUBLIC_ENDPOINTS = {"login", "logout", "static", "login_page"}
USER_DELETE_TIMEOUT = int(os.getenv("NIMBUS_USER_DELETE_TIMEOUT", "30"))

THUMBNAIL_DIR = os.path.join(
    APP_ROOT,
    os.getenv("NIMBUS_THUMBNAIL_DIR", "thumbnails")
)

os.makedirs(THUMBNAIL_DIR, exist_ok=True)

_chunk_cache = OrderedDict()
_cache_lock = threading.Lock()
_cache_size = 0
_rate_lock = threading.Lock()

_rate_limits = {
    "global": 0.0,
    "webhook": 0.0,
    "cdn": 0.0
}

os.makedirs(LOG_DIR, exist_ok=True)
def init_logging():
    logger = logging.getLogger("HardenedNimbus")
    logger.setLevel(LOG_LEVEL)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        os.path.join(LOG_DIR, "nimbus.log"),
        maxBytes=LOG_SIZE * 1024 * 1024,
        backupCount=LOG_BACKUPS,
        encoding="utf-8"
    )
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger


logger = init_logging()

def init_encryption():
    key_hex = os.getenv("NIMBUS_ENCRYPTION_KEY")

    if not key_hex:
        raise RuntimeError("Encryption key is missing")

    try:
        key = bytes.fromhex(key_hex)
    except ValueError:
        raise RuntimeError("Invalid encryption key format") from None

    if len(key) != 32:
        raise RuntimeError("Encryption key must be 256 bits")

    logger.info("AES-256-GCM encryption initialized")

    return AESGCM(key)


aesgcm = init_encryption()

# Paste your Discord Webhook URL here, or set the DISCORD_WEBHOOK_URL env var.
# Example: https://discord.com/api/webhooks/1234567890/AbCdEfGhIjK...
DISCORD_WEBHOOK_URL = os.environ.get(
    "DISCORD_WEBHOOK_URL",
    "https://discord.com/api/webhooks/REPLACE_WITH_ID/REPLACE_WITH_TOKEN",
)

# Discord's free-tier attachment cap for a normal webhook post is 10 MB.
# We split at a slightly smaller size to leave headroom for multipart
# overhead, so we never accidentally trip the hard limit.
CHUNK_SIZE = int(9.8 * 1_000_000)  # 9.8 MB per chunk (decimal MB), VERY safely under Discord's 10 MB cap, leaving some extra for encryption overhead

os.makedirs(TEMP_STORAGE, exist_ok=True)

app = Flask(__name__)

app.config["SECRET_KEY"] = os.environ["NIMBUS_SECRET_KEY"]
app.config["WTF_CSRF_TIME_LIMIT"] = None # necessary for long uploads

app.config["SESSION_COOKIE_SECURE"] = os.getenv("NIMBUS_HTTPS", "0") == "1"
csrf = CSRFProtect(app)

# ---------------------------------------------------------------------------
# In-memory live upload progress
# ---------------------------------------------------------------------------
# Keyed by upload_id. The frontend polls GET /api/upload/status/<id> while
# the background job (below) pushes chunks to Discord, so a large file's
# upload card can show real progress + an ETA instead of stalling at 100%
# right after the browser->server transfer finishes.
_progress_lock = threading.Lock()
UPLOAD_PROGRESS = {}
_PROGRESS_TTL_SECONDS = 30 * 60  # forget finished jobs after 30 minutes
DELETION_PROGRESS = {}
_deletion_lock = threading.Lock()


def _purge_old_progress():
    cutoff = time.time() - _PROGRESS_TTL_SECONDS
    with _progress_lock:
        stale = [
            uid for uid, p in UPLOAD_PROGRESS.items()
            if p.get("status") in ("done", "error") and p.get("finished_at", time.time()) < cutoff
        ]
        for uid in stale:
            del UPLOAD_PROGRESS[uid]


# ---------------------------------------------------------------------------
# Thumbnails
# ---------------------------------------------------------------------------
def generate_image_thumbnail(filepath):
    with Image.open(filepath) as img:
        img = ImageOps.exif_transpose(img)
        if img.mode not in ("RGB", "RGBA"):
            img = img.convert("RGBA")
        img.thumbnail(
            (THUMBNAIL_SIZE, THUMBNAIL_SIZE),
            Image.Resampling.LANCZOS
        )
        buf = io.BytesIO()
        img.save(
            buf,
            format="WEBP",
            quality=THUMBNAIL_QUALITY,
            method=4
        )
    return buf.getvalue()

def save_thumbnail(file_id, thumbnail_data):
    path = os.path.join(THUMBNAIL_DIR, f"{file_id}.bin")
    temp_path = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        encrypted = encrypt_chunk(thumbnail_data, file_id, 0)
        with open(temp_path, "wb") as f:
            f.write(encrypted)
        os.replace(temp_path, path)
        logger.debug(
            "Thumbnail saved | file=%s size=%d",
            file_id, len(encrypted)
        )
    finally:
        try:
            os.remove(temp_path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            logger.warning(
                "Thumbnail cleanup failed | file=%s error=%s",
                file_id, type(exc).__name__
            )

def load_thumbnail(file_id):
    path = os.path.join(THUMBNAIL_DIR, f"{file_id}.bin")
    try:
        with open(path, "rb") as f:
            return decrypt_chunk(f.read(), file_id, 0)
    except (InvalidTag,ValueError,OSError) as exc:
        if not isinstance(exc, FileNotFoundError):
            logger.warning(
                "Thumbnail load failed | file=%s error=%s",
                file_id, type(exc).__name__
            )
        return None

def delete_thumbnail(file_id):
    path = os.path.join(THUMBNAIL_DIR, f"{file_id}.bin")
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        logger.warning(
            "Thumbnail delete failed | file=%s error=%s",
            file_id, type(exc).__name__
        )

# ---------------------------------------------------------------------------
# Storage quota helpers
# ---------------------------------------------------------------------------

def get_storage_usage(user_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT COALESCE(SUM(size_bytes), 0) AS used_bytes
            FROM files
            WHERE owner_id = :id
        """, {"id": user_id})
        return cur.fetchone()[0]
    finally:
        db.close()

def get_reserved_storage(user_id):
    """Caller must hold _progress_lock."""
    return sum(
        prog["total_bytes"]
        for prog in UPLOAD_PROGRESS.values()
        if prog["owner_id"] == user_id
        and prog["status"] == "in_progress"
        and not prog.get("storage_committed", False)
    )

# ---------------------------------------------------------------------------
# sqlite database helpers
# ---------------------------------------------------------------------------
def init_db():
    db = load_db_sql()
    cur = db.cursor()
    cur.execute("PRAGMA journal_mode = WAL")
    cur.execute("""CREATE TABLE IF NOT EXISTS login_attempts(
        id TEXT PRIMARY KEY NOT NULL,
        account_key BLOB NOT NULL,
        ip_key BLOB NOT NULL,
        attempted REAL NOT NULL
    )""")
    cur.execute("CREATE INDEX IF NOT EXISTS login_time ON login_attempts(attempted)")
    cur.execute("CREATE INDEX IF NOT EXISTS login_account ON login_attempts(account_key, attempted)")
    cur.execute("CREATE INDEX IF NOT EXISTS login_ip ON login_attempts(ip_key, attempted)")
    cur.execute("""CREATE TABLE IF NOT EXISTS files(
    id TEXT PRIMARY KEY NOT NULL,
    filename TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    folder_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    chunk_count INTEGER NOT NULL,
    captured_date TEXT,
    uploaded_at TEXT NOT NULL,
    source TEXT NOT NULL,
    encryption_version INTEGER NOT NULL DEFAULT 0,
    owner_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE
    )""")
    cur.execute("""CREATE TABLE IF NOT EXISTS users(
    id TEXT PRIMARY KEY NOT NULL,
    username TEXT NOT NULL UNIQUE COLLATE NOCASE,
    password_hash TEXT NOT NULL,
    is_admin INTEGER NOT NULL DEFAULT 0,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_login TEXT,
    session_version INTEGER NOT NULL DEFAULT 1,
    quota_bytes INTEGER DEFAULT NULL,
    deletion_pending INTEGER NOT NULL DEFAULT 0
    )""")
    cur.execute("""CREATE TABLE IF NOT EXISTS folders(
    owner_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    PRIMARY KEY (owner_id, path)
    )""")
    cur.execute("""CREATE TABLE IF NOT EXISTS chunks(
    file_id TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    cdn_url TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    PRIMARY KEY (file_id, chunk_index)
    )""")
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_chunks_message_id
        ON chunks(message_id)
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_files_owner_folder
        ON files(owner_id, folder_path)""")
    db.commit()
    db.close()

def load_db_sql():
    db = sqlite3.connect(NIMBUS_DATABASE_PATH, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    return db

def normalize_path(path):
    return (path or "").replace("\\", "/").strip("/")

def add_file_record(record):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""INSERT INTO files(
        id, filename, relative_path, folder_path, size_bytes, chunk_count, captured_date, uploaded_at, source, encryption_version, owner_id) VALUES(
        :id, :filename, :relative_path, :folder_path, :size_bytes, :chunk_count, :captured_date, :uploaded_at, :source, :encryption_version, :owner_id)""", record)
        path = normalize_path(record.get("folder_path", ""))
        if path:
            parts = path.split("/")
            prefix = ""
            for part in parts:
                prefix = f"{prefix}/{part}" if prefix else part
                cur.execute("INSERT OR IGNORE INTO folders(owner_id, path) VALUES(?, ?)", (record["owner_id"], prefix))
        chunks = record.get("chunks", [])
        cur.executemany("""INSERT INTO chunks(file_id, chunk_index, message_id, cdn_url, size_bytes) VALUES(:id,:index,:message_id,:cdn_url,:size_bytes)""", ({**chunk,"id": record["id"]} for chunk in chunks))
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def remove_file_record(file_id, owner_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("DELETE FROM files WHERE id = :id AND owner_id = :owner_id", {"id": file_id, "owner_id": owner_id})
        db.commit()
        deleted = cur.rowcount > 0
        if deleted:
            delete_thumbnail(file_id)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return deleted

def find_file_record(file_id, owner_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT * FROM files WHERE id = :id AND owner_id = :owner_id", {"id": file_id, "owner_id": owner_id})
        row = cur.fetchone()
        if row is None:
            return None
        record = dict(row)
        record["is_chunked"] = record["chunk_count"] > 1
        cur.execute("""SELECT chunk_index AS "index", message_id, cdn_url, size_bytes 
        FROM chunks WHERE file_id = :id ORDER BY chunk_index""", {"id": file_id})
        record["chunks"] = [dict(row) for row in cur]

        # Older empty uploads used index 0 for AES-GCM but stored index 1
        # and the 28-byte wire length. Normalize only that exact legacy shape.
        if (record["encryption_version"] == 1 and record["size_bytes"] == 0
                and record["chunk_count"] == 1 and len(record["chunks"]) == 1):
            chunk = record["chunks"][0]
            if chunk["index"] == 1 and chunk["size_bytes"] == 28:
                chunk["index"] = 0
                chunk["size_bytes"] = 0
        return record
    finally:
        db.close()

def sanitize_folder_segment(segment):
    """Folder names are metadata only (never touch the real filesystem),
    so we just block path traversal and empty/blank segments."""
    segment = segment.strip().replace("/", "-").replace("\\", "-")
    if segment in ("", ".", ".."):
        return None
    return segment

def create_folder(raw_path, owner_id):
    raw_path = normalize_path(raw_path)
    segments = [sanitize_folder_segment(s) for s in raw_path.split("/")]
    segments = [s for s in segments if s]
    if not segments:
        return None
    db = load_db_sql()
    try:
        cur = db.cursor()
        prefix = ""
        for part in segments:
            prefix = f"{prefix}/{part}" if prefix else part
            cur.execute("INSERT OR IGNORE INTO folders(owner_id, path) VALUES(?, ?)", (owner_id, prefix))
        already_existed = cur.rowcount == 0
        db.commit()
        return prefix, already_existed
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def all_folder_paths(owner_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT path FROM folders WHERE owner_id = :owner_id ORDER BY path", {"owner_id": owner_id})
        return [row["path"] for row in cur]
    finally:
        db.close()


# ---------------------------------------------------------------------------
# EXIF metadata extraction
# ---------------------------------------------------------------------------

def extract_captured_date(filepath):
    if Image is None:
        return None
    try:
        with Image.open(filepath) as img:
            exif_data = img._getexif() if hasattr(img, "_getexif") else None
            if not exif_data:
                return None
            for tag_id, value in exif_data.items():
                tag_name = TAGS.get(tag_id, tag_id)
                if tag_name == "DateTimeOriginal":
                    return value.replace(":", "-", 2)
    except Exception:
        return None
    return None

# ---------------------------------------------------------------------------
# Discord url helper
# ---------------------------------------------------------------------------

def is_url_expired(url):
    """Refresh missing or malformed expiry data and URLs within 60 seconds of expiry."""
    try:
        params = parse_qs(urlparse(url).query)
        expiry_time = int(params["ex"][0], 16)
    except (KeyError, ValueError, TypeError, IndexError):
        return True
    return expiry_time <= time.time() + 60

# ---------------------------------------------------------------------------
# Encryption
# ---------------------------------------------------------------------------

def encrypt_chunk(data, file_id, chunk_index):
    nonce = os.urandom(12)

    aad = f"Nimbus:v1:{file_id}:{chunk_index}".encode("utf-8")

    ciphertext = aesgcm.encrypt(nonce, data, aad)

    return nonce + ciphertext

def decrypt_chunk(data, file_id, chunk_index):
    if len(data) < 28:
        raise ValueError("Encrypted chunk is too short")

    nonce = data[:12]
    ciphertext = data[12:]

    aad = f"Nimbus:v1:{file_id}:{chunk_index}".encode("utf-8")

    try:
        return aesgcm.decrypt(nonce, ciphertext, aad)

    except InvalidTag:
        logger.error(
            "Chunk authentication failed | file=%s chunk=%d",
            file_id,
            chunk_index
        )
        raise

# ---------------------------------------------------------------------------
# Caching
# ---------------------------------------------------------------------------

def cache_get(key):
    with _cache_lock:
        if key not in _chunk_cache:
            return None

        _chunk_cache.move_to_end(key)
        return _chunk_cache[key]

def cache_put(key, data):
    global _cache_size
    size = len(data)
    if CACHE_MAX_BYTES <= 0 or size > CACHE_MAX_BYTES:
        return
    with _cache_lock:
        previous = _chunk_cache.pop(key, None)
        if previous is not None:
            _cache_size -= len(previous)
        while _cache_size + size > CACHE_MAX_BYTES:
            _, evicted = _chunk_cache.popitem(last=False)
            _cache_size -= len(evicted)
        _chunk_cache[key] = data
        _cache_size += size

# ---------------------------------------------------------------------------
# Users
# ---------------------------------------------------------------------------

class UserAlreadyExistsError(ValueError):
    pass

def create_user(username, password, is_admin=False, quota_bytes=None):
    stripped_username = username.strip()
    stripped = stripped_username != username
    username = stripped_username
    if len(username) not in range(3,33):
        logger.error("Invalid username - bad length")
        raise ValueError("Invalid username - bad length")
    if len(password) not in range(8,257):
        logger.error("Invalid password - bad length")
        raise ValueError("Invalid password - bad length")
    if quota_bytes is not None and quota_bytes < 0:
        logger.error("Invalid quota bytes - can't be below 0")
        raise ValueError("Invalid quota bytes - can't be below 0")
    user_id = uuid.uuid4().hex
    password_hash = generate_password_hash(password)
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""INSERT INTO users (
        id, username, password_hash, is_admin, quota_bytes
        )
        VALUES (
            :id, :username, :password_hash, :is_admin, :quota_bytes
        )""", {"id": user_id, "username": username, "is_admin": is_admin, "password_hash": password_hash, "quota_bytes": quota_bytes})
        db.commit()
    except sqlite3.IntegrityError as exc:
        db.rollback()
        if "users.username" in str(exc):
            raise UserAlreadyExistsError("Username already exists") from exc
        raise
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return user_id, username, stripped

def find_user(username):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT * FROM users WHERE username = :username""", {"username": username.strip()})
        row = cur.fetchone()
        return dict(row) if row is not None else None
    finally:
        db.close()

def find_user_by_id(user_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT * FROM users WHERE id = :id""", {"id": user_id})
        row = cur.fetchone()
        return dict(row) if row is not None else None
    finally:
        db.close()

def verify_credentials(username, password):
    user = find_user(username)
    if user is None:
        check_password_hash(DUMMY_PASSWORD_HASH, password) #lol lmao fake an account existing
        return None
    if not check_password_hash(user["password_hash"], password):
        return None
    if user["is_active"] == 0:
        return None #nuh uh
    user.pop("password_hash", None) #you don't need that :3
    return user

# ---------------------------------------------------------------------------
# Discord webhook helpers
# ---------------------------------------------------------------------------

# Discord's free-tier webhooks are rate-limited, and bursts of chunk uploads
# (especially several files at once, or one file split into many chunks)
# can trip that limit — the "429 ... rate limited" errors. Discord tells us
# exactly how long to wait via `retry_after`, so instead of failing the
# whole upload, we back off and retry automatically before giving up.
DISCORD_MAX_RETRIES = 6

def set_rate_limit(scope, seconds):
    with _rate_lock:
        _rate_limits[scope] = max(
            _rate_limits[scope],
            time.monotonic() + seconds
        )

def wait_for_rate_limit(scope):
    while True:
        with _rate_lock:
            deadline = max(_rate_limits["global"], _rate_limits[scope])
            remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(remaining)

def handle_rate_limit(resp, scope):
    if resp.status_code == 429:
        try:
            wait_seconds = float(
                resp.headers.get("Retry-After")
                or resp.json().get("retry_after", 1.0)
            ) + 0.25
        except (ValueError, TypeError, AttributeError):
            wait_seconds = 1.5
        if resp.headers.get("X-RateLimit-Global") == "true":
            scope = "global"
        set_rate_limit(scope, wait_seconds)
        logger.warning(
            "Rate limited | scope=%s cooldown=%.2fs",
            scope, wait_seconds
        )
        return True
    elif resp.headers.get("X-RateLimit-Remaining") == "0":
        try:
            wait_seconds = float(
                resp.headers.get("X-RateLimit-Reset-After", 1.0)
            ) + 0.1
        except (ValueError, TypeError):
            wait_seconds = 1.5
        set_rate_limit(scope, wait_seconds)
        logger.debug(
            "Rate limit bucket exhausted | scope=%s cooldown=%.2fs",
            scope, wait_seconds
        )
    return False

def push_bytes_to_discord(data_bytes, filename, upload_id=None, max_retries=DISCORD_MAX_RETRIES):
    url = f"{DISCORD_WEBHOOK_URL}?wait=true"
    attempt = 0

    while True:
        # A fresh BytesIO each attempt — the previous one may have been
        # partially/fully consumed by the last (failed) request.
        files = {"file": (filename, io.BytesIO(data_bytes))}
        wait_for_rate_limit("webhook")
        resp = requests.post(url, files=files, timeout=60)
        if handle_rate_limit(resp, "webhook"):
            if attempt >= max_retries:
                resp.raise_for_status()
            continue
        if resp.status_code in (200, 201):
            if upload_id:
                with _progress_lock:
                    if upload_id in UPLOAD_PROGRESS:
                        UPLOAD_PROGRESS[upload_id]["note"] = None
            payload = resp.json()
            message_id = payload.get("id")
            attachments = payload.get("attachments", [])
            cdn_url = attachments[0]["url"] if attachments else None
            return message_id, cdn_url

        retryable = 500 <= resp.status_code < 600
        if retryable and attempt < max_retries:
            if resp.status_code == 429:
                try:
                    wait_seconds = float(resp.json().get("retry_after", 1.0)) + 0.25
                except Exception:
                    wait_seconds = 1.5
                note = f"Rate limited by Discord — retrying in {wait_seconds:.1f}s (attempt {attempt + 1}/{max_retries})"
            else:
                wait_seconds = min(2 ** attempt, 10)
                note = f"Discord had a hiccup ({resp.status_code}) — retrying in {wait_seconds:.1f}s (attempt {attempt + 1}/{max_retries})"

            if upload_id:
                with _progress_lock:
                    if upload_id in UPLOAD_PROGRESS:
                        UPLOAD_PROGRESS[upload_id]["note"] = note

            time.sleep(wait_seconds)
            attempt += 1
            continue

        raise RuntimeError(
            f"Discord upload failed ({resp.status_code}): {resp.text[:300]}"
        )

def delete_from_discord(message_id):
    max_retries = DISCORD_MAX_RETRIES
    url = f"{DISCORD_WEBHOOK_URL}/messages/{message_id}"
    for attempt in range(max_retries + 1):
        try:
            wait_for_rate_limit("webhook")
            resp = requests.delete(url, timeout=30)
            if handle_rate_limit(resp, "webhook"):
                if attempt >= max_retries:
                    logger.error(
                        "Deletion retries exhausted | message=%s",
                        message_id
                    )
                    return False
                continue
        except (requests.ConnectionError, requests.Timeout):
            if attempt >= max_retries:
                logger.error(
                    "Deletion retries exhausted | message=%s",
                    message_id
                )
                return False
            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
            time.sleep(wait_seconds)
            continue
        if resp.status_code in (200, 204):
            return True

        if resp.status_code == 404:
            try:
                return resp.json().get("code") == 10008
            except (ValueError, AttributeError):
                return False
        retryable = 500 <= resp.status_code < 600
        if retryable and attempt < max_retries:
            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
        else:
            logger.error(
                "Deletion failed | message=%s status=%d",
                message_id, resp.status_code
            )
            return False
        time.sleep(wait_seconds)

def refresh_cdn_url(message_id):
    max_retries = DISCORD_MAX_RETRIES
    url = f"{DISCORD_WEBHOOK_URL}/messages/{message_id}"
    for attempt in range(max_retries + 1):
        try:
            wait_for_rate_limit("webhook")
            resp = requests.get(url, timeout=60)
            if handle_rate_limit(resp, "webhook"):
                if attempt >= max_retries:
                    resp.raise_for_status()
                continue
        except (requests.ConnectionError, requests.Timeout):
            if attempt >= max_retries:
                raise
            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
            time.sleep(wait_seconds)
            continue
        retryable = 500 <= resp.status_code < 600
        if retryable and attempt < max_retries:
            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
        else:
            break
        time.sleep(wait_seconds)
    resp.raise_for_status()
    attachments = resp.json().get("attachments", [])
    if not attachments:
        raise ValueError(f"No attachment found for message {message_id}")
    cdn_url = attachments[0]["url"]
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("UPDATE chunks SET cdn_url=:cdn_url WHERE message_id=:message_id",{"cdn_url":cdn_url, "message_id":message_id})
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return cdn_url

def download_chunk(chunk, file_id, encryption_version):
    key = (file_id, chunk["index"], chunk["message_id"], encryption_version)

    cached = cache_get(key)

    if cached is not None:
        logger.debug("Cache hit: %s", key)
        return cached

    logger.debug("Cache miss: %s", key)
    max_retries = DISCORD_MAX_RETRIES
    url = chunk["cdn_url"]
    message_id = chunk["message_id"]
    refreshed = False
    attempt = 0

    # Proactively refresh expired or nearly expired URLs.
    if is_url_expired(url):
        url = refresh_cdn_url(message_id)
        chunk["cdn_url"] = url
        refreshed = True

    while True:
        try:
            wait_for_rate_limit("cdn")
            resp = requests.get(url, timeout=60)
            if handle_rate_limit(resp, "cdn"):
                if attempt >= max_retries:
                    resp.raise_for_status()
                attempt += 1
                continue

        except (requests.ConnectionError, requests.Timeout):
            if attempt >= max_retries:
                raise

            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
            attempt += 1
            time.sleep(wait_seconds)
            continue

        # URL rejected despite appearing valid.
        if resp.status_code in (403, 404) and not refreshed:
            url = refresh_cdn_url(message_id)
            chunk["cdn_url"] = url
            refreshed = True
            continue

        # Handle temporary server errors.
        if 500 <= resp.status_code < 600 and attempt < max_retries:
            wait_seconds = min(2 ** attempt, 10) + random.uniform(0, 0.5)
            attempt += 1
            time.sleep(wait_seconds)
            continue

        resp.raise_for_status()

        data = resp.content

        expected_wire_size = chunk["size_bytes"] + (28 if encryption_version == 1 else 0)

        logger.debug(
            "Chunk received | expected=%d received=%d encryption=%d",
            expected_wire_size,
            len(resp.content),
            encryption_version
        )

        if encryption_version == 1:
            data = decrypt_chunk(data, file_id, chunk["index"])
            logger.debug(
                "Chunk decrypted | expected=%d actual=%d",
                chunk["size_bytes"],
                len(data)
            )

        elif encryption_version != 0:
            raise ValueError(
                f"Unsupported encryption version: {encryption_version}"
            )

        if len(data) != chunk["size_bytes"]:
            if attempt >= max_retries:
                raise ValueError(
                    f"Chunk size mismatch for message {message_id}: "
                    f"expected {chunk['size_bytes']} bytes, "
                    f"received {len(data)} bytes"
                )

            print(
                f"[WARNING] Chunk size mismatch for {message_id}, "
                f"retrying ({attempt + 1}/{max_retries})"
            )

            if not refreshed:
                url = refresh_cdn_url(message_id)
                chunk["cdn_url"] = url
                refreshed = True

            time.sleep(min(2 ** attempt, 10))
            attempt += 1
            continue
        if data:  # Empty entries would never count against the byte budget.
            cache_put(key, data)
        return data

def reassemble_file_bytes(record):
    buf = io.BytesIO()
    for chunk in sorted(record["chunks"], key=lambda c: c["index"]):
        buf.write(download_chunk(chunk, record["id"], record["encryption_version"]))
    return buf.getvalue()

def stream_reassembled_file(record):
    for chunk in sorted(record["chunks"], key=lambda c: c["index"]):
        yield download_chunk(chunk, record["id"], record["encryption_version"])


# ---------------------------------------------------------------------------
# Background upload job — this is what makes progress "live"
# ---------------------------------------------------------------------------

def _process_upload_job(upload_id, temp_path, original_name, relative_path, folder_path, source, owner_id, thumbnail_data=None, last_modified=None):
    """Runs in a background thread. Splits the file into chunks, uploads
    each one to Discord, and keeps UPLOAD_PROGRESS[upload_id] current the
    whole way through so the frontend can poll live status + an ETA."""
    chunks_meta = []
    try:
        total_size = os.path.getsize(temp_path)
        total_chunks = max(1, math.ceil(total_size / CHUNK_SIZE))
        captured_date = extract_captured_date(temp_path)
        if not captured_date and last_modified:
            try:
                captured_date = datetime.fromtimestamp(
                    last_modified / 1000,
                    tz=UTC
                ).isoformat(timespec="seconds")
            except (ValueError, OverflowError, OSError):
                pass

        if not captured_date:
            captured_date = datetime.now(UTC).isoformat(
                timespec="seconds"
            )

        with open(temp_path, "rb") as f:
            index = 0
            file_id = uuid.uuid4().hex

            while True:
                data = f.read(CHUNK_SIZE)
                # Emit one authenticated, zero-length chunk for an empty file.
                if not data and index > 0:
                    break
                index += 1
                chunk_name = f"{uuid.uuid4().hex}.bin"
                encrypted_data = encrypt_chunk(data, file_id, index)
                message_id, cdn_url = push_bytes_to_discord(encrypted_data, chunk_name, upload_id=upload_id)
                chunks_meta.append({
                    "index": index,
                    "message_id": message_id,
                    "cdn_url": cdn_url,
                    "size_bytes": len(data),
                })
                with _progress_lock:
                    prog = UPLOAD_PROGRESS[upload_id]
                    prog["chunk_index"] = index
                    prog["bytes_uploaded"] = sum(c["size_bytes"] for c in chunks_meta)

        record = {
            "id": file_id,
            "owner_id":owner_id,
            "filename": original_name,
            "relative_path": relative_path,
            "folder_path": folder_path,
            "size_bytes": total_size,
            "is_chunked": len(chunks_meta) > 1,
            "chunk_count": len(chunks_meta),
            "chunks": chunks_meta,
            "captured_date": captured_date,
            "uploaded_at": datetime.now(UTC).isoformat(timespec="seconds") + "Z",
            "source": source,  # which tab this was uploaded from: gallery / folders / all
            "encryption_version": 1,
        }
        with _progress_lock:
            add_file_record(record)
            UPLOAD_PROGRESS[upload_id]["storage_committed"] = True

        mime_type = mimetypes.guess_type(original_name)[0]
        if mime_type and mime_type.startswith("image/"):
            try:
                save_thumbnail(record["id"],generate_image_thumbnail(temp_path))
            except Exception as exc:
                logger.warning(
                    "Thumbnail generation failed | file=%s error=%s",
                    record["id"], type(exc).__name__
                )
        elif mime_type and mime_type.startswith("video/") and thumbnail_data:
            try:
                thumbnail = generate_image_thumbnail(io.BytesIO(thumbnail_data))
                save_thumbnail(record["id"],thumbnail)
            except Exception as exc:
                logger.warning(
                    "Thumbnail generation failed | file=%s error=%s",
                    record["id"], type(exc).__name__
                )
        logger.debug(
            "Processing thumbnail | mime=%s received=%s",
            mime_type,
            thumbnail_data is not None
        )

        with _progress_lock:
            UPLOAD_PROGRESS[upload_id].update({
                "status": "done",
                "record": record,
                "finished_at": time.time(),
            })

    except Exception as exc:
        for c in chunks_meta:
            try:
                delete_from_discord(c["message_id"])
            except Exception:
                pass
        with _progress_lock:
            UPLOAD_PROGRESS[upload_id].update({
                "status": "error",
                "error": str(exc),
                "finished_at": time.time(),
            })
    finally:
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except OSError:
            pass

# ---------------------------------------------------------------------------
# Background user deletion job — this is what makes deleting terabytes at a time remotely bearable
# ---------------------------------------------------------------------------

def _process_user_deletion(user_id, admin_id):
    try:
        deadline = time.monotonic() + USER_DELETE_TIMEOUT * 60
        with _deletion_lock:
            DELETION_PROGRESS[user_id]["status"] = "waiting"
        while True:
            with _progress_lock:
                uploading = any(
                    prog["owner_id"] == user_id
                    and prog["status"] not in ("done", "error")
                    for prog in UPLOAD_PROGRESS.values()
                )
            if not uploading:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("Timed out waiting for active uploads")

            time.sleep(1)

        user = find_user_by_id(user_id)

        if not user or not user["deletion_pending"]:
            raise RuntimeError("User deletion is no longer pending")

        db = load_db_sql()
        try:
            cur = db.cursor()
            cur.execute("""SELECT chunks.message_id
                FROM chunks
                JOIN files ON chunks.file_id = files.id
                WHERE files.owner_id = :id
            """, {"id": user_id})
            messages = [row["message_id"] for row in cur]
            cur.execute("""SELECT id FROM files WHERE owner_id = :id""", {"id": user_id})
            files = [row["id"] for row in cur]
        finally:
            db.close()

        with _deletion_lock:
            DELETION_PROGRESS[user_id]= {
                "status": "deleting",
                "total": len(messages),
                "deleted": 0,
                "failed": 0,
                "error": None
            }
        for message in messages:
            success = delete_from_discord(message)
            with _deletion_lock:
                if success:
                    DELETION_PROGRESS[user_id]["deleted"] += 1
                else:
                    DELETION_PROGRESS[user_id]["failed"] += 1
        with _deletion_lock:
            progress = DELETION_PROGRESS[user_id]

            if progress["failed"] > 0:
                progress["status"] = "failed"
                progress["error"] = (
                    f"Failed to delete {progress['failed']} Discord messages"
                )
                logger.error(
                    "User deletion incomplete | user=%s failed=%d",
                    user_id, progress["failed"]
                )
                return
        for file_id in files:
            delete_thumbnail(file_id)
        db = load_db_sql()
        try:
            cur = db.cursor()
            cur.execute("""DELETE FROM users
                WHERE id = :id AND deletion_pending = 1""", {"id": user_id})
            if cur.rowcount != 1:
                raise RuntimeError("User deletion failed or no longer pending")
            db.commit()
            with _deletion_lock:
                DELETION_PROGRESS[user_id]["status"] = "completed"

            logger.info(
                "User deletion completed | admin=%s target=%s",
                admin_id, user_id
            )
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    except Exception:
        logger.exception(
            "Deletion worker failure | admin=%s target=%s",
            admin_id, user_id
        )
        with _deletion_lock:
            DELETION_PROGRESS[user_id]["status"] = "failed"
            DELETION_PROGRESS[user_id]["error"] = "Internal deletion error"


def resume_pending_deletions():
    jobs = 0
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT id FROM users WHERE deletion_pending = 1""")
        user_ids = [row["id"] for row in cur]
    finally:
        db.close()
    for user_id in user_ids:
        if start_deletion_job(user_id):
            jobs += 1
    logger.info("Deletion jobs resumed: %d", jobs)


def start_deletion_job(user_id, admin_id=None):
    with _deletion_lock:
        current = DELETION_PROGRESS.get(user_id)
        if current and current["status"] != "failed":
            return False
        DELETION_PROGRESS[user_id] = {
            "status": "pending", "total": 0, "deleted": 0, "failed": 0, "error": None
        }
    try:
        threading.Thread(target=_process_user_deletion,
                         args=(user_id, admin_id), daemon=True).start()
    except Exception:
        with _deletion_lock:
            DELETION_PROGRESS[user_id].update(status="failed", error="Worker could not start")
        raise
    return True


# ---------------------------------------------------------------------------
# Routes — pages
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return render_template("index.html")


# ---------------------------------------------------------------------------
# Routes — API: files
# ---------------------------------------------------------------------------

@app.route("/api/files", methods=["GET"])
def list_files():
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT * FROM files WHERE owner_id = :owner_id ORDER BY uploaded_at DESC", {"owner_id": g.user["id"]})
        results = []
        for row in cur:
            row = dict(row)
            row.pop("owner_id", None)
            row["is_chunked"] = row["chunk_count"] > 1
            results.append(row)
        return jsonify(results)
    finally:
        db.close()


@app.route("/api/upload", methods=["POST"])
def upload_file():
    """
    Accepts the file plus:
      - relative_path: e.g. "Vacation/Hawaii/beach.jpg" (folder placement)
      - source: which tab triggered the upload ("gallery" / "folders" / "all")

    Saves the file locally, then hands the actual Discord-chunking work off
    to a background thread and returns immediately with an `upload_id` the
    frontend polls at /api/upload/status/<upload_id> for live progress —
    this is what makes the upload bar track real, ongoing server-side work
    instead of freezing at 100% while Discord chunks are still going out.
    """
    if "file" not in request.files:
        return jsonify({"error": "No file part in request"}), 400

    upload = request.files["file"]
    last_modified = request.form.get("last_modified", type=int)
    thumbnail = request.files.get("thumbnail")
    thumbnail_data = None

    if thumbnail:
        thumbnail_data = thumbnail.read(1024 * 1024 + 1)
        logger.debug(
            "Received thumbnail | size=%d",
            len(thumbnail_data) if thumbnail_data else 0
        )

        if len(thumbnail_data) > 1024 * 1024:
            logger.warning("Uploaded thumbnail exceeds 1 MiB, ignoring")
            thumbnail_data = None

    if upload.filename == "":
        return jsonify({"error": "No file selected"}), 400

    relative_path_raw = request.form.get("relative_path", upload.filename) or upload.filename
    relative_path = normalize_path(relative_path_raw)
    folder_path = os.path.dirname(relative_path)
    source = request.form.get("source", "unknown")

    original_name = os.path.basename(relative_path) or upload.filename or "unnamed_file"
    disk_safe_name = secure_filename(original_name) or uuid.uuid4().hex
    temp_name = f"{uuid.uuid4().hex}_{disk_safe_name}"
    temp_path = os.path.join(TEMP_STORAGE, temp_name)
    upload.save(temp_path)

    total_size = os.path.getsize(temp_path)
    total_chunks = max(1, math.ceil(total_size / CHUNK_SIZE))
    upload_id = uuid.uuid4().hex

    with _progress_lock:
        user = find_user_by_id(g.user["id"])

        if not user or not user["is_active"] or user["deletion_pending"]:
            try:
                os.remove(temp_path)
            except OSError:
                logger.warning("Could not remove rejected upload %s", upload_id)
            return jsonify({"error": "Account unavailable"}), 403

        quota = user["quota_bytes"]

        if quota is not None:
            used_bytes = get_storage_usage(user["id"])
            reserved_bytes = get_reserved_storage(user["id"])
            available_bytes = max(0, quota - used_bytes - reserved_bytes)

            if quota == 0 or used_bytes + reserved_bytes + total_size > quota:
                try:
                    os.remove(temp_path)
                except OSError:
                    logger.warning(
                        "Failed to clean up rejected upload | upload=%s",
                        upload_id
                    )

                logger.info(
                    "Upload rejected | user=%s size=%d available=%d",
                    user["id"], total_size, available_bytes
                )

                return jsonify({
                    "error": "Storage quota exceeded",
                    "quota_bytes": quota,
                    "used_bytes": used_bytes,
                    "reserved_bytes": reserved_bytes,
                    "available_bytes": available_bytes
                }), 413

        UPLOAD_PROGRESS[upload_id] = {
            "owner_id": user["id"],
            "status": "in_progress",
            "chunk_index": 0,
            "chunk_total": total_chunks,
            "bytes_uploaded": 0,
            "total_bytes": total_size,
            "error": None,
            "note": None,
            "record": None,
            "storage_committed": False,
        }

    _purge_old_progress()

    thread = threading.Thread(
        target=_process_upload_job,
        args=(upload_id, temp_path, original_name, relative_path, folder_path, source, g.user["id"], thumbnail_data, last_modified),
        daemon=True,
    )
    thread.start()

    return jsonify({
        "upload_id": upload_id,
        "chunk_total": total_chunks,
        "total_bytes": total_size,
    }), 202


@app.route("/api/upload/status/<upload_id>", methods=["GET"])
def upload_status(upload_id):
    with _progress_lock:
        prog = UPLOAD_PROGRESS.get(upload_id)
        if prog is None or prog["owner_id"] != g.user["id"]:
            return jsonify({"error": "Unknown upload_id"}), 404
        result = dict(prog)
        if result.get("record"):
            result["record"] = dict(result["record"])
            result["record"].pop("chunks", None)
            result["record"].pop("owner_id", None)
        result.pop("owner_id", None)
        result.pop("storage_committed", None)
    return jsonify(result)


@app.route("/api/files/<file_id>", methods=["DELETE"])
def delete_file(file_id):
    record = find_file_record(file_id, g.user["id"])
    if not record:
        return jsonify({"error": "File not found"}), 404

    all_ok = True
    for chunk in record.get("chunks", []):
        if not delete_from_discord(chunk["message_id"]):
            all_ok = False

    if not all_ok:
        return jsonify({"error": "Failed to delete one or more chunks from Discord"}), 502

    remove_file_record(file_id, g.user["id"])
    return jsonify({"success": True})


@app.route("/api/files/bulk-delete", methods=["POST"])
def bulk_delete():
    ids = (request.get_json(silent=True) or {}).get("ids", [])
    deleted, failed = [], []

    for file_id in ids:
        record = find_file_record(file_id, g.user["id"])
        if not record:
            failed.append(file_id)
            continue
        ok = all(delete_from_discord(c["message_id"]) for c in record.get("chunks", []))
        if ok:
            remove_file_record(file_id, g.user["id"])
            deleted.append(file_id)
        else:
            failed.append(file_id)

    return jsonify({"deleted": deleted, "failed": failed})


@app.route("/api/files/<file_id>/download", methods=["GET"])
def download_file(file_id):
    """Reassemble a file's chunks (in order) and stream it back as one
    download with the original filename."""
    record = find_file_record(file_id, g.user["id"])
    if not record or not record.get("chunks"):
        return jsonify({"error": "File not found"}), 404

    content_type = mimetypes.guess_type(record["filename"])[0] or "application/octet-stream"
    return Response(
        stream_reassembled_file(record),
        content_type=content_type,
        headers={"Content-Disposition": f'attachment; filename="{record["filename"]}"'},
    )


@app.route("/api/files/<file_id>/preview", methods=["GET"])
def preview_file(file_id):
    """
    Stream a file INLINE (not as a download) for the lightbox preview,
    with HTTP Range support — this is what lets even a large video that
    got split into several Discord chunks still be watched/scrubbed
    before it's fully downloaded, since the <video> tag can request just
    the byte range it needs to keep playing.
    """
    record = find_file_record(file_id, g.user["id"])
    if not record or not record.get("chunks"):
        return jsonify({"error": "File not found"}), 404

    chunks = sorted(record["chunks"], key=lambda c: c["index"])
    total_size = sum(c["size_bytes"] for c in chunks)
    content_type = mimetypes.guess_type(record["filename"])[0] or "application/octet-stream"

    range_header = request.headers.get("Range")
    if range_header and total_size == 0:
        return Response(status=416, headers={"Content-Range": "bytes */0"})
    if not range_header:
        return Response(
            stream_reassembled_file(record),
            content_type=content_type,
            headers={
                "Content-Disposition": f'inline; filename="{record["filename"]}"',
                "Accept-Ranges": "bytes",
            },
        )

    match = re.match(r"bytes=(\d*)-(\d*)", range_header)
    start = int(match.group(1)) if match and match.group(1) else 0
    end = int(match.group(2)) if match and match.group(2) else total_size - 1
    end = min(end, total_size - 1)
    length = max(0, end - start + 1)

    # Map absolute byte offsets to each chunk's [start, end] span so we
    # only fetch the chunk(s) that actually overlap the requested range.
    spans = []
    running = 0
    for c in chunks:
        spans.append((running, running + c["size_bytes"] - 1, c))
        running += c["size_bytes"]

    def generate_range():
        remaining = length
        pos = start
        for chunk_start, chunk_end, c in spans:
            if remaining <= 0:
                break
            if chunk_end < pos or chunk_start > start + length - 1:
                continue
            data = download_chunk(c, record["id"], record["encryption_version"])
            local_start = max(0, pos - chunk_start)
            local_end = min(len(data), local_start + remaining)
            piece = data[local_start:local_end]
            if piece:
                yield piece
                remaining -= len(piece)
                pos += len(piece)

    rv = Response(generate_range(), status=206, content_type=content_type)
    rv.headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"
    rv.headers["Accept-Ranges"] = "bytes"
    rv.headers["Content-Length"] = str(length)
    return rv


@app.route("/api/files/bulk-download", methods=["POST"])
def bulk_download():
    ids = (request.get_json(silent=True) or {}).get("ids", [])
    records = [find_file_record(i, g.user["id"]) for i in ids]
    records = [r for r in records if r]

    if not records:
        return jsonify({"error": "No matching files found"}), 404

    mem_zip = io.BytesIO()
    with zipfile.ZipFile(mem_zip, "w", zipfile.ZIP_DEFLATED) as zf:
        used_names = set()
        for record in records:
            data = reassemble_file_bytes(record)
            arcname = record.get("relative_path") or record["filename"]
            base_arcname = arcname
            n = 1
            while arcname in used_names:
                root, ext = os.path.splitext(base_arcname)
                arcname = f"{root} ({n}){ext}"
                n += 1
            used_names.add(arcname)
            zf.writestr(arcname, data)

    mem_zip.seek(0)
    return send_file(
        mem_zip,
        mimetype="application/zip",
        as_attachment=True,
        download_name="nimbus_selected_files.zip",
    )

@app.route("/api/files/<file_id>/thumbnail", methods=["GET"])
def thumbnail_file(file_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT id, filename, size_bytes FROM files WHERE id = :id AND owner_id = :owner_id", {"id": file_id, "owner_id": g.user["id"]})
        record = cur.fetchone()
    finally:
        db.close()
    if not record:
        return jsonify({"error": "File not found"}), 404
    thumbnail = load_thumbnail(file_id)
    if not thumbnail:
        extension = os.path.splitext(record["filename"])[1].lower()
        if extension not in Image.registered_extensions():
            return jsonify({"error": "Unsupported image format"}), 404
        if record["size_bytes"] > 100 * 1024 * 1024:
            return jsonify({"error": "Image too large for thumbnail generation"}), 413
        try:
            full_record = find_file_record(file_id, g.user["id"])
            if full_record is None:
                return jsonify({"error": "File not found"}), 404
            reassembled_bytes = reassemble_file_bytes(full_record)
            thumbnail = generate_image_thumbnail(io.BytesIO(reassembled_bytes))
        except Exception as exc:
            logger.warning(
                "Thumbnail generation failed | file=%s error=%s",
                file_id, type(exc).__name__
            )
            return jsonify({"error": "Thumbnail generation failed"}), 500
        try:
            save_thumbnail(file_id, thumbnail)
        except Exception as exc:
            logger.warning(
                "Thumbnail save failed | file=%s error=%s",
                file_id, type(exc).__name__
            )
    response = Response(thumbnail, mimetype="image/webp")
    response.headers["Cache-Control"] = "private, no-store"
    return response

# ---------------------------------------------------------------------------
# Routes — API: folders and storage quota
# ---------------------------------------------------------------------------

@app.route("/api/folders", methods=["GET"])
def get_folders():
    return jsonify(all_folder_paths(g.user["id"]))


@app.route("/api/folders", methods=["POST"])
def post_folder():
    data = request.get_json(silent=True) or {}
    raw_path = data.get("path", "")
    if not normalize_path(raw_path):
        return jsonify({"error": "Folder name is required"}), 400

    result = create_folder(raw_path, g.user["id"])
    if not result:
        return jsonify({"error": "Invalid folder name"}), 400

    clean_path, already_existed = result
    if already_existed:
        return jsonify({"error": "A folder with that name already exists here", "path": clean_path}), 409

    return jsonify({"path": clean_path}), 201


@app.route("/api/folders/delete", methods=["POST"])
def delete_folder_route():
    """
    Delete a folder AND everything inside it — every file (its Discord
    messages get deleted too) and every nested subfolder, recursively.
    Path is sent as JSON (not a URL segment) since folder paths contain
    slashes.
    """
    owner_id = g.user["id"]
    data = request.get_json(silent=True) or {}
    raw_path = normalize_path(data.get("path", ""))
    if not raw_path:
        return jsonify({"error": "Folder path is required"}), 400

    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT id FROM files
        WHERE owner_id = :owner_id
        AND (folder_path = :path
        OR instr(folder_path, :prefix) = 1)
        """, {"path": raw_path, "prefix": raw_path + "/", "owner_id": owner_id})
        target_files = [row["id"] for row in cur.fetchall()]
    finally:
        db.close()

    deleted_ids, failed_ids = [], []
    for file_id in target_files:
        r = find_file_record(file_id, g.user["id"])
        if r is None:
            continue
        ok = all(delete_from_discord(c["message_id"]) for c in r.get("chunks", []))
        if ok:
            deleted_ids.append(r["id"])
        else:
            failed_ids.append(r["id"])

    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.executemany("""DELETE FROM files WHERE id=:id AND owner_id = :owner_id""", ({"id": file_id, "owner_id": owner_id} for file_id in deleted_ids))
        if not failed_ids:
            cur.execute("""DELETE FROM folders
            WHERE owner_id = :owner_id AND
            (path = :path
            OR instr(path, :prefix) = 1)""", {"path": raw_path, "prefix": raw_path + "/", "owner_id": owner_id})
        db.commit()
        for file_id in deleted_ids:
            delete_thumbnail(file_id)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

    return jsonify({
        "path": raw_path,
        "deleted_files": deleted_ids,
        "failed_files": failed_ids,
        "folder_removed": not failed_ids,
    })

@app.route("/api/storage", methods=["GET"])
def storage_usage():
    user_id = g.user["id"]
    quota = g.user["quota_bytes"]

    with _progress_lock:
        used = get_storage_usage(user_id)
        reserved = get_reserved_storage(user_id)

    available = None if quota is None else max(0, quota - used - reserved)

    response = jsonify({
        "used_bytes": used,
        "reserved_bytes": reserved,
        "quota_bytes": quota,
        "available_bytes": available,
        "unlimited": quota is None
    })
    response.headers["Cache-Control"] = "private, no-store"
    return response

# ---------------------------------------------------------------------------
# Routes — auth
# ---------------------------------------------------------------------------

@app.route("/login", methods=["GET"])
def login_page():
    return render_template("login.html"), 200, {"Cache-Control": "no-store"}

def reserve_login_attempt(username, address):
    """Count in-flight attempts before hashing. Never hold the write lock during hashing."""
    secret = app.secret_key.encode()
    account = hmac.digest(secret, b"user:" + username.strip().casefold().encode(), "sha256")
    ip = hmac.digest(secret, b"ip:" + address.encode(), "sha256")
    db = load_db_sql()
    try:
        db.execute("BEGIN IMMEDIATE")
        now = time.time()
        db.execute("DELETE FROM login_attempts WHERE attempted <= ?", (now - LOGIN_WINDOW,))
        retry = 0
        for column, key, limit in (("account_key", account, LOGIN_USER_LIMIT),
                                   ("ip_key", ip, LOGIN_IP_LIMIT)):
            # The Nth newest entry determines when another slot opens.
            row = db.execute(
                f"SELECT attempted FROM login_attempts WHERE {column} = ? "
                "ORDER BY attempted DESC LIMIT 1 OFFSET ?", (key, limit - 1)
            ).fetchone()
            if row:
                retry = max(retry, 1, math.ceil(row[0] + LOGIN_WINDOW - now))
        if retry:
            db.commit()
            return None, retry
        attempt = uuid.uuid4().hex
        db.execute("INSERT INTO login_attempts(id, account_key, ip_key, attempted) "
                   "VALUES (?, ?, ?, ?)", (attempt, account, ip, now))
        db.commit()
        return attempt, 0
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


@app.route("/api/login", methods=["POST"])
def login():
    data = request.get_json(silent=True)
    if isinstance(data, dict):
        if isinstance(data.get("password"), str) and isinstance(data.get("username"), str):
            username, password = data["username"], data["password"]
            if len(username.strip()) > 32 or len(password) > 256:
                return jsonify({"error": "Invalid username or password"}), 401
            attempt, retry = reserve_login_attempt(username, request.remote_addr or "unknown")
            if retry:
                return jsonify(error="Too many login attempts", retry_after=retry), 429, {
                    "Retry-After": str(retry), "Cache-Control": "no-store"
                }
            user = verify_credentials(username, password)
            if user is not None:
                db = load_db_sql()
                try:
                    cur = db.cursor()
                    # Release only this successful attempt, preserving unrelated failures.
                    cur.execute("DELETE FROM login_attempts WHERE id = ?", (attempt,))
                    cur.execute("""UPDATE users SET last_login = CURRENT_TIMESTAMP WHERE id = :id""",
                                {"id": user["id"]})
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
                finally:
                    db.close()
                session.clear()
                session["user_id"] = user["id"]
                session["session_version"] = user["session_version"]
                session.permanent = data.get("remember_me") is True
                return jsonify({"success": True, "username": user["username"], "is_admin": bool(user["is_admin"]) }), 200
            return jsonify({"error": "Invalid username or password"}), 401
        else:
            return jsonify({"error": "Invalid username or password"}), 401
    else: return jsonify({"error": "Invalid request format"}), 400

@app.route("/api/logout", methods=["POST"])
def logout():
    user_id = session.get("user_id")
    session.clear()
    if user_id:
        logger.info("User logged out | user=%s", user_id)
    return jsonify({"success": True}), 200

@app.before_request
def require_authentication():
    def reject_authentication():
        # Anonymous sessions hold Flask-WTF's token. Background requests
        # must not discard it while the user is filling in the login form.
        if "user_id" in session or "session_version" in session:
            session.clear()

        if request.path.startswith("/api/"):
            return jsonify({"error": "Authentication required"}), 401

        return redirect(url_for("login_page"))

    if request.path == "/favicon.ico" and request.endpoint is None:
        return Response(status=204)
    if request.endpoint in PUBLIC_ENDPOINTS:
        return None
    user_id = session.get("user_id")
    session_version = session.get("session_version")
    if user_id is None or session_version is None:
        return reject_authentication()
    user = find_user_by_id(user_id)
    if user is None:
        return reject_authentication()
    if user["session_version"] != session_version:
        return reject_authentication()
    if user["is_active"] == 0:
        return reject_authentication()
    user.pop("password_hash", None)
    g.user = user
    return None

@app.errorhandler(CSRFError)
def handle_csrf_error(error):
    logger.warning("CSRF rejected | endpoint=%s reason=%s secure=%s",
                   request.endpoint, error.description, request.is_secure)
    return jsonify({
        "error": "CSRF validation failed",
        "code": "csrf_failed"
    }), 400

# ---------------------------------------------------------------------------
# Routes — admin
# ---------------------------------------------------------------------------
@app.cli.command("create-admin")
def create_admin():
    """Create an administrator account.

    Interactively prompts for a username and password.
    Administrators receive unlimited storage by default
    and can manage other user accounts.
    """
    try:
        username = click.prompt("Username")
        password = click.prompt("Password", hide_input=True, confirmation_prompt=True)
        user_id, username, stripped = create_user(
            username, password, is_admin=True
        )
        click.secho("Administrator created successfully!", fg="green")
        if stripped:
            click.secho(
                "Leading and trailing whitespace removed from username.",
                fg="yellow"
            )
        click.echo(f"Username: {username}")
        click.echo(f"User ID: {user_id}")
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

def admin_required(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        if not g.user["is_admin"]:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Admin privileges required"}), 403
            abort(403)

        return func(*args, **kwargs)

    return wrapper

@app.route("/admin")
@admin_required
def admin_page():
    return render_template("admin.html")

@app.route("/api/admin/users", methods=["GET"])
@admin_required
def admin_list_users():
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""
        SELECT
            users.id,
            users.username,
            users.is_admin, 
            users.is_active,
            users.created_at,
            users.last_login,
            users.deletion_pending,
            users.quota_bytes,
            COALESCE(SUM(files.size_bytes), 0) AS used_bytes,
            COUNT(files.id) AS file_count
        FROM users
        LEFT JOIN files ON files.owner_id = users.id
        GROUP BY users.id
        ORDER BY users.username COLLATE NOCASE
        """)
        users = []
        for row in cur:
            user = dict(row)
            user["is_admin"] = bool(user["is_admin"])
            user["is_active"] = bool(user["is_active"])
            user["deletion_pending"] = bool(user["deletion_pending"])
            # Preserve exact byte counts beyond JavaScript's safe integer range.
            if user["quota_bytes"] is not None and user["quota_bytes"] > 2**53 - 1:
                user["quota_exact"] = str(user["quota_bytes"])
            users.append(user)

        return jsonify(users), 200
    finally:
        db.close()

@app.route("/api/admin/users", methods=["POST"])
@admin_required
def admin_create_user():
    data = request.get_json(silent=True)

    if not isinstance(data, dict):
        return jsonify({"error": "Invalid input"}), 400

    username = data.get("username")
    password = data.get("password")
    is_admin = data.get("is_admin", False)
    quota_bytes = data.get("quota_bytes")

    if quota_bytes is not None and (
            type(quota_bytes) is not int or not 0 <= quota_bytes <= 2**63 - 1
    ):
        return jsonify({"error": "Invalid quota"}), 400

    if not isinstance(username, str) or not isinstance(password, str):
        return jsonify({"error": "Invalid credentials format"}), 400

    if not isinstance(is_admin, bool):
        return jsonify({"error": "Invalid admin flag"}), 400

    try:
        user_id, username, stripped = create_user(
            username, password, is_admin, quota_bytes
        )
    except UserAlreadyExistsError as exc:
        return jsonify({"error": str(exc)}), 409
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({
        "success": True,
        "id": user_id,
        "username": username,
        "stripped": stripped
    }), 201

@app.route("/api/admin/users/<user_id>", methods=["PATCH"])
@admin_required
def admin_update_user(user_id):
    data = request.get_json(silent=True)
    user = find_user_by_id(user_id)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid input"}), 400
    if not user:
        return jsonify({"error": "User not found"}), 404
    updates = {}
    if "username" in data:
        if not isinstance(data["username"], str):
            return jsonify({"error": "Invalid username"}), 400
        if len(data["username"].strip()) not in range(3,33):
            return jsonify({"error": "Invalid username"}), 400
        updates["username"] = data["username"].strip()

    if "is_admin" in data:
        if user_id == g.user["id"]:
            return jsonify({"error": "What the fuck are you doing?"}), 403
        if not isinstance(data["is_admin"], bool):
            return jsonify({"error": "Invalid is_admin flag"}), 400
        updates["is_admin"] = data["is_admin"]
    if "quota_bytes" in data:
        quota = data["quota_bytes"]
        if quota is not None and (
                type(quota) is not int or not 0 <= quota <= 2 ** 63 - 1
        ):
            return jsonify({"error": "Invalid quota_bytes"}), 400
        if quota == 0 and user_id == g.user["id"]:
            return jsonify({"error": "What the fuck are you doing?"}), 403
        updates["quota_bytes"] = data["quota_bytes"]
    if "is_active" in data:
        if user_id == g.user["id"]:
            return jsonify({"error": "What the fuck are you doing?"}), 403
        if not isinstance(data["is_active"], bool):
            return jsonify({"error": "Invalid is_active flag"}), 400
        updates["is_active"] = data["is_active"]
    if not updates:
        return jsonify({"error": "No changes supplied"}), 400
    assignments = ", ".join(f"{key} = :{key}" for key in updates)

    if any(
            key in updates and updates[key] != user[key]
            for key in ("is_admin", "is_active")
    ):
        assignments += ", session_version = session_version + 1"

    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute(f"UPDATE users SET {assignments} WHERE id = :id AND deletion_pending = 0",
                    {**updates, "id": user_id})
        if cur.rowcount != 1:
            db.rollback()
            return jsonify({"error": "User unavailable or pending deletion"}), 409
        db.commit()
        return jsonify({"success": True}), 200
    except sqlite3.IntegrityError as exc:
        db.rollback()
        if "UNIQUE constraint failed: users.username" in str(exc):
            return jsonify({"error": "Username already exists"}), 409
        raise
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

@app.route("/api/admin/users/<user_id>/password", methods=["POST"])
@admin_required
def admin_reset_password(user_id):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Invalid input"}), 400
    password = data.get("password")
    if not isinstance(password, str) or not password:
        return jsonify({"error": "Password required"}), 400
    if not 8 <= len(password) <= 256:
        logger.error("Invalid password - bad length")
        return jsonify({"error": "Invalid password length"}), 400
    password_hash = generate_password_hash(data["password"])
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""UPDATE users
        SET password_hash = :password_hash,
            session_version = session_version + 1
        WHERE id = :id
        """, {"id": user_id, "password_hash": password_hash})
        if cur.rowcount == 0:
            db.rollback()
            return jsonify({"error": "User not found"}), 404
        db.commit()
        logger.info(
            "Password reset | admin=%s target=%s",
            g.user["id"], user_id
        )
        return jsonify({"success": True}), 200
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

@app.route("/api/admin/users/<user_id>/revoke", methods=["POST"])
@admin_required
def admin_revoke_sessions(user_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""UPDATE users
            SET session_version = session_version + 1
            WHERE id = :id
            """, {"id": user_id})
        if cur.rowcount == 0:
            db.rollback()
            return jsonify({"error": "Deletion already pending or user gone"}), 409
        db.commit()
        logger.info(
            "Session invalidated | admin=%s target=%s",
            g.user["id"], user_id
        )
        return jsonify({"success": True}), 200
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

@app.route("/api/admin/users/<user_id>", methods=["DELETE"])
@admin_required
def admin_delete_user(user_id):
    if user_id == g.user["id"]:
        return jsonify({"error": "What the fuck are you doing?"}), 403
    user = find_user_by_id(user_id)
    if not user:
        return jsonify({"error": "User not found"}), 404
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""UPDATE users
                SET is_active = 0, deletion_pending = 1,
                    session_version = session_version + 1
                WHERE id = :id AND deletion_pending = 0
                """, {"id": user_id})
        if not cur.rowcount:
            db.rollback()
            return jsonify({"error": "Deletion already pending or user gone"}), 409
        db.commit()
        start_deletion_job(user_id, g.user["id"])
        logger.info(
            "User and data deletion started. | admin=%s target=%s",
            g.user["id"], user_id
        )
        return jsonify({"success": True, "status": "pending"}), 202
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

@app.route("/api/admin/users/<user_id>/deletion", methods=["GET"])
@admin_required
def admin_deletion_status(user_id):
    with _deletion_lock:
        prog = DELETION_PROGRESS.get(user_id)
        if prog is None:
            return jsonify({"error": "Deletion job not found"}), 404
        result = dict(prog)
    return jsonify(result)

@app.route("/api/admin/stats", methods=["GET"])
@admin_required
def admin_stats():
    db=load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""
            SELECT
                COUNT(*) AS total_users,
                COALESCE(SUM(is_active), 0) AS active_users,
                COALESCE(SUM(is_admin), 0) AS admin_users,
                COALESCE(SUM(deletion_pending), 0) AS pending_deletions
            FROM users
        """)
        stats = dict(cur.fetchone())
        cur.execute("""
            SELECT
                COUNT(*) AS total_files,
                COALESCE(SUM(size_bytes), 0) AS total_bytes
            FROM files
        """)
        stats.update(dict(cur.fetchone()))
        cur.execute("""
            SELECT COUNT(*) AS total_chunks FROM chunks
        """)
        stats.update(dict(cur.fetchone()))
        return jsonify(stats)
    finally:
        db.close()

init_db()

if __name__ == "__main__":
    from waitress import serve
    options = {}
    proxy = os.getenv("NIMBUS_TRUSTED_PROXY", "").strip()
    if proxy:
        options.update(trusted_proxy=str(ipaddress.ip_address(proxy)),
                       trusted_proxy_count=1,
                       trusted_proxy_headers={"x-forwarded-for", "x-forwarded-proto"})
    resume_pending_deletions()
    serve(app, host=os.getenv("NIMBUS_HOST", "127.0.0.1"), port=5000,
          threads=8, max_request_body_size=int(os.getenv("NIMBUS_MAX_REQUEST_BYTES", "17179869184")),
          **options)
