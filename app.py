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
from collections import OrderedDict
from urllib.parse import urlparse, parse_qs
from datetime import datetime, UTC
import logging
from logging.handlers import RotatingFileHandler
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag

from flask import Flask, request, jsonify, render_template, Response, send_file
from werkzeug.utils import secure_filename
import requests

try:
    from PIL import Image, ImageOps
    from PIL.ExifTags import TAGS
except ImportError:  # Pillow is required, but fail soft so the server still boots
    Image = None
    TAGS = {}
# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
from dotenv import load_dotenv
load_dotenv()
APP_ROOT = os.path.dirname(os.path.abspath(__file__))
NIMBUS_DATABASE_PATH = os.getenv("NIMBUS_DATABASE_PATH") or os.path.join(APP_ROOT, "nimbus.db")
TEMP_STORAGE = os.path.join(APP_ROOT, "temp_storage")
LOG_DIR = os.path.join(APP_ROOT, "logs")
LOG_LEVEL = os.getenv("NIMBUS_LOG_LEVEL", "INFO").upper()
LOG_SIZE = int(os.getenv("NIMBUS_LOG_SIZE_MB", "10"))
LOG_BACKUPS = int(os.getenv("NIMBUS_LOG_BACKUPS", "5"))
CACHE_MAX_BYTES = int(os.getenv("NIMBUS_CACHE_SIZE_MB", "256")) * 1024 * 1024
THUMBNAIL_SIZE = int(os.getenv("NIMBUS_THUMBNAIL_SIZE", "320"))
THUMBNAIL_QUALITY = int(os.getenv("NIMBUS_THUMBNAIL_QUALITY", "80"))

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

def generate_video_thumbnail():
    pass
# ---------------------------------------------------------------------------
# sqlite database helpers
# ---------------------------------------------------------------------------
def init_db():
    db = load_db_sql()
    cur = db.cursor()
    cur.execute("PRAGMA journal_mode = WAL")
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
    encryption_version INTEGER NOT NULL DEFAULT 0
    )""")
    cur.execute("CREATE TABLE IF NOT EXISTS folders(path TEXT PRIMARY KEY NOT NULL)")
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
        id, filename, relative_path, folder_path, size_bytes, chunk_count, captured_date, uploaded_at, source, encryption_version) VALUES(
        :id, :filename, :relative_path, :folder_path, :size_bytes, :chunk_count, :captured_date, :uploaded_at, :source, :encryption_version)""", record)
        path = normalize_path(record.get("folder_path", ""))
        if path:
            parts = path.split("/")
            prefix = ""
            for part in parts:
                prefix = f"{prefix}/{part}" if prefix else part
                cur.execute("INSERT OR IGNORE INTO folders(path) VALUES(?)", (prefix,))
        chunks = record.get("chunks", [])
        cur.executemany("""INSERT INTO chunks(file_id, chunk_index, message_id, cdn_url, size_bytes) VALUES(:id,:index,:message_id,:cdn_url,:size_bytes)""", ({**chunk,"id": record["id"]} for chunk in chunks))
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def remove_file_record(file_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("DELETE FROM files WHERE id = :id", {"id": file_id})
        db.commit()
        delete_thumbnail(file_id)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def find_file_record(file_id):
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT * FROM files WHERE id = :id", {"id": file_id})
        row = cur.fetchone()
        if row is None:
            return None
        record = dict(row)
        record["is_chunked"] = record["chunk_count"] > 1
        cur.execute("""SELECT chunk_index AS "index", message_id, cdn_url, size_bytes 
        FROM chunks WHERE file_id = :id ORDER BY chunk_index""", {"id": file_id})
        record["chunks"] = [dict(row) for row in cur]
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

def create_folder(raw_path):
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
            cur.execute("INSERT OR IGNORE INTO folders(path) VALUES(?)", (prefix,))
        already_existed = cur.rowcount == 0
        db.commit()
        return prefix, already_existed
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def all_folder_paths():
    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("SELECT path FROM folders ORDER BY path")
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
    parsed = urlparse(url)
    params = parse_qs(parsed.query)
    expiry_time = int(params["ex"][0], 16)
    try:
        if expiry_time+60 > time.time():
            return True
    except (KeyError, ValueError):
        return True
    return False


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
    if len(data)>CACHE_MAX_BYTES:
        logger.info("Chunk larger than cache capacity - skipping")
        return
    with _cache_lock:
        if key in _chunk_cache:
            _chunk_cache[key] = 0
            _cache_size = len(_chunk_cache)
        _chunk_cache[key] = data
        while _cache_size + len(data) > CACHE_MAX_BYTES:
            old_key, old_data = _chunk_cache.popitem(last=False)
            _cache_size -= len(old_data)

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

        print("Expected size:", chunk["size_bytes"])
        print("Received size:", len(data))
        print("HTTP status:", resp.status_code)
        print("Content-Type:", resp.headers.get("Content-Type"))
        print("Content-Length:", resp.headers.get("Content-Length"))
        print("Content-Encoding:", resp.headers.get("Content-Encoding"))
        print("Content-Range:", resp.headers.get("Content-Range"))
        print("CDN hostname:", urlparse(resp.url).hostname)
        print("First 16 bytes:", data[:16].hex())

        if encryption_version == 1:
            data = decrypt_chunk(data, file_id, chunk["index"])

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

def _process_upload_job(upload_id, temp_path, original_name, relative_path, folder_path, source, thumbnail_data=None):
    """Runs in a background thread. Splits the file into chunks, uploads
    each one to Discord, and keeps UPLOAD_PROGRESS[upload_id] current the
    whole way through so the frontend can poll live status + an ETA."""
    chunks_meta = []
    try:
        total_size = os.path.getsize(temp_path)
        total_chunks = max(1, math.ceil(total_size / CHUNK_SIZE))
        captured_date = extract_captured_date(temp_path)

        with open(temp_path, "rb") as f:
            index = 0
            file_id = uuid.uuid4().hex

            while True:
                data = f.read(CHUNK_SIZE)
                if not data:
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

        if not chunks_meta:  # empty-file edge case
            encrypted_data = encrypt_chunk(b"", file_id, index)
            message_id, cdn_url = push_bytes_to_discord(encrypted_data, f"{uuid.uuid4().hex}.bin", upload_id=upload_id)
            chunks_meta.append({
                "index": 1, "message_id": message_id, "cdn_url": cdn_url, "size_bytes": 28
            })

        record = {
            "id": file_id,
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
        add_file_record(record)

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
        cur.execute("SELECT * FROM files ORDER BY uploaded_at DESC")
        results = []
        for row in cur:
            row = dict(row)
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

    thumbnail = request.files.get("thumbnail")
    thumbnail_data = None

    if thumbnail:
        thumbnail_data = thumbnail.read(1024 * 1024 + 1)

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
        UPLOAD_PROGRESS[upload_id] = {
            "status": "in_progress",
            "chunk_index": 0,
            "chunk_total": total_chunks,
            "bytes_uploaded": 0,
            "total_bytes": total_size,
            "error": None,
            "note": None,
            "record": None,
        }

    _purge_old_progress()

    thread = threading.Thread(
        target=_process_upload_job,
        args=(upload_id, temp_path, original_name, relative_path, folder_path, source),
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
    if not prog:
        return jsonify({"error": "Unknown upload_id"}), 404
    return jsonify(prog)


@app.route("/api/files/<file_id>", methods=["DELETE"])
def delete_file(file_id):
    record = find_file_record(file_id)
    if not record:
        return jsonify({"error": "File not found"}), 404

    all_ok = True
    for chunk in record.get("chunks", []):
        if not delete_from_discord(chunk["message_id"]):
            all_ok = False

    if not all_ok:
        return jsonify({"error": "Failed to delete one or more chunks from Discord"}), 502

    remove_file_record(file_id)
    return jsonify({"success": True})


@app.route("/api/files/bulk-delete", methods=["POST"])
def bulk_delete():
    ids = (request.get_json(silent=True) or {}).get("ids", [])
    deleted, failed = [], []

    for file_id in ids:
        record = find_file_record(file_id)
        if not record:
            failed.append(file_id)
            continue
        ok = all(delete_from_discord(c["message_id"]) for c in record.get("chunks", []))
        if ok:
            remove_file_record(file_id)
            deleted.append(file_id)
        else:
            failed.append(file_id)

    return jsonify({"deleted": deleted, "failed": failed})


@app.route("/api/files/<file_id>/download", methods=["GET"])
def download_file(file_id):
    """Reassemble a file's chunks (in order) and stream it back as one
    download with the original filename."""
    record = find_file_record(file_id)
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
    record = find_file_record(file_id)
    if not record or not record.get("chunks"):
        return jsonify({"error": "File not found"}), 404

    chunks = sorted(record["chunks"], key=lambda c: c["index"])
    total_size = sum(c["size_bytes"] for c in chunks)
    content_type = mimetypes.guess_type(record["filename"])[0] or "application/octet-stream"

    range_header = request.headers.get("Range")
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
    records = [find_file_record(i) for i in ids]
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
        cur.execute("SELECT id, filename, size_bytes FROM files WHERE id = :id", {"id": file_id})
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
            full_record = find_file_record(file_id)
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
    response.headers["Cache-Control"] = "private, max-age=86400"
    return response

# ---------------------------------------------------------------------------
# Routes — API: folders
# ---------------------------------------------------------------------------

@app.route("/api/folders", methods=["GET"])
def get_folders():
    return jsonify(all_folder_paths())


@app.route("/api/folders", methods=["POST"])
def post_folder():
    data = request.get_json(silent=True) or {}
    raw_path = data.get("path", "")
    if not normalize_path(raw_path):
        return jsonify({"error": "Folder name is required"}), 400

    result = create_folder(raw_path)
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
    data = request.get_json(silent=True) or {}
    raw_path = normalize_path(data.get("path", ""))
    if not raw_path:
        return jsonify({"error": "Folder path is required"}), 400

    db = load_db_sql()
    try:
        cur = db.cursor()
        cur.execute("""SELECT id FROM files
        WHERE folder_path = :path
        OR instr(folder_path, :prefix) = 1
        """, {"path": raw_path, "prefix": raw_path + "/"})
        target_files = [row["id"] for row in cur.fetchall()]
    finally:
        db.close()

    deleted_ids, failed_ids = [], []
    for file_id in target_files:
        r = find_file_record(file_id)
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
        cur.executemany("""DELETE FROM files WHERE id=:id""", ({"id": file_id} for file_id in deleted_ids))
        if not failed_ids:
            cur.execute("""DELETE FROM folders
            WHERE path = :path
            OR instr(path, :prefix) = 1""", {"path": raw_path, "prefix": raw_path + "/"})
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


if __name__ == "__main__":
    init_db()
    app.run(debug=True, port=5000, threaded=True)
