# ☁️ HardenedNimbus

**Self-hosted, multi-user file storage with a Discord webhook, encrypted chunks and a little SQLite database that knows where everything went.**

HardenedNimbus is a fork of [EncryptWiser/Nimbus](https://github.com/EncryptWiser/Nimbus). It keeps the gallery, nested folders, live previews and two-stage upload bar. Now you can give a friend their own login and storage limit, while both libraries share one Discord channel.

[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Python](https://img.shields.io/badge/python-3.12-blue)](https://www.python.org/)
[![Flask](https://img.shields.io/badge/backend-Flask%20%2B%20Waitress-black)](https://flask.palletsprojects.com/)
[![SQLite](https://img.shields.io/badge/metadata-SQLite-044a64)](#data-model)
[![Frontend](https://img.shields.io/badge/frontend-vanilla%20JS-yellow)](#tech-stack)
[![Docker](https://img.shields.io/badge/Docker-amd64%20%7C%20arm64-2496ed)](#docker-compose)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen)](#contributing)

<img width="1912" height="880" alt="Original Nimbus file browser and gallery" src="https://github.com/user-attachments/assets/01a71114-380e-4e02-b4ab-4f93761f8aa3" />

*The original Nimbus interface. HardenedNimbus adds an account menu, quota meter, sign-in page and admin dashboard.*

## Why HardenedNimbus?

Say you upload a 25 MB video called `beach.mp4`. You see one video, a thumbnail and a play button. Discord gets three randomly named `.bin` attachments. Your server remembers which three, what order they go in and who can open them.

- **One webhook, separate libraries.** Each user gets their own files, folders and upload progress. Two people can both have a folder called `Vacation/Hawaii`.
- **Links expire. Your library shouldn't.** HardenedNimbus stores the Discord message ID alongside the temporary attachment URL. It can ask the webhook for a fresh link when you come back months later.
- **The server does the bookkeeping.** SQLite tracks chunks, ownership, quotas and pending account deletions. You can close the upload drawer and keep browsing.
- **Still easy to hack on.** One Python backend, three HTML templates. No Node.js, build step, external database server or Discord bot.

> [!IMPORTANT]
> Keep independent backups of your files. Recovering a library requires the SQLite database, the original encryption key and access to the Discord attachments. A refreshed link can't bring back a deleted message.

## Features

- 📦 **Automatic chunking** — up to 9,800,000 bytes of file data per chunk. Larger files split and reassemble on demand.
- 🔐 **AES-256-GCM** — the server encrypts each chunk separately and checks its authenticity before returning the plaintext. Thumbnails are encrypted on disk too.
- 📊 **Live upload progress** — browser → server for the first 50%, server → Discord for the rest. The second half tracks actual uploaded bytes and chunk progress.
- 🔁 **Discord recovery** — shared webhook, CDN and global cooldowns, retries for transient errors, and automatic renewal of signed attachment URLs.
- 🖼️ **Gallery** — photos and videos uploaded from the Gallery tab, grouped by date. EXIF comes first, then the file's last-modified time when supplied, then upload time.
- 🎞️ **Thumbnails without FFmpeg** — Pillow makes image previews. For supported videos the browser grabs a frame during upload. Both become WebP thumbnails.
- 🔍 **Live preview** — open a photo or scrub through a video. A byte-range request only needs the chunks overlapping that part of the file.
- 📁 **Real nested folders** — create empty folders, upload a whole directory tree, follow breadcrumbs and delete a folder recursively.
- 🗂️ **All Files** — search across your own uploads from every tab, select several at once, download a ZIP or bulk-delete them.
- 📈 **Storage meter** — see used bytes, space reserved by uploads and what's left. Warning colours kick in at 80% and 95%.
- 👥 **Account management** — create users, edit roles, set quotas, reset passwords, disable accounts and sign out every session for a user.
- 🗑️ **Background account deletion** — track attachment cleanup from the admin panel. Interrupted jobs can restart when the server starts.
- 🎨 **Dark, responsive UI** — vanilla HTML, CSS and JavaScript with a slide-out upload manager, floating action button and mobile account menu.

## Architecture

### System overview

```mermaid
flowchart LR
    subgraph Browser["Browser"]
        UI["Login · Files · Admin"]
    end
    subgraph Server["Your server · app.py"]
        API["Waitress + Flask<br/>Sessions, CSRF, ownership"]
        JOB["Background jobs<br/>Uploads and account deletion"]
        CRYPTO["Chunk encryption<br/>and decryption"]
        DB[("SQLite<br/>nimbus.db")]
        TH["Encrypted WebP<br/>thumbnails"]
        RAM["Decrypted chunk cache<br/>RAM only"]
    end
    subgraph Discord["Discord"]
        WH["Webhook messages"]
        CDN["Attachment CDN"]
    end
    UI <-->|"Pages, API and progress"| API
    API --> JOB
    API <--> DB
    JOB --> DB
    JOB -->|"Split file"| CRYPTO
    CRYPTO -->|"Encrypted .bin"| WH
    WH -->|"Message ID and URL"| JOB
    JOB --> TH
    API --> TH
    API -->|"Refresh URL"| WH
    CDN -->|"Encrypted bytes"| CRYPTO
    CRYPTO --> RAM
    RAM -->|"Preview or download"| API
```

The browser talks to your server for file operations. Only the server needs the webhook token and encryption key. The file list leaves out the chunk records, so browsing a folder doesn't send a pile of Discord links to the browser.

### Upload flow (chunking + live progress)

The browser can finish sending a file well before Discord has received it. That's why a big upload sometimes spends a while at 50%.

```mermaid
sequenceDiagram
    participant B as Browser
    participant F as Flask
    participant J as Upload thread
    participant D as Discord
    participant S as SQLite
    B->>F: POST /api/upload with file and CSRF token
    F->>F: Save temporary file and measure it
    F->>S: Check account and committed usage
    F->>F: Include active reservations under the upload lock
    alt Quota exceeded
        F-->>B: 413 with used, reserved and available bytes
    else Accepted
        F->>J: Reserve bytes and start worker
        F-->>B: 202 with upload ID
        par Transfer
            loop Each chunk up to 9.8 MB
                J->>J: Encrypt with a fresh nonce
                J->>D: POST random .bin attachment with wait=true
                opt Rate limited
                    D-->>J: 429 with retry delay
                    J->>J: Respect cooldown and retry
                end
                D-->>J: Message ID and signed URL
                J->>J: Update uploaded byte count
            end
            J->>S: Commit file, folder paths and chunks
            J->>J: Release reservation and finish thumbnail work
        and Progress
            loop Until done or error
                B->>F: GET /api/upload/status/{id}
                F-->>B: Status, bytes and chunk counts
            end
        end
    end
```

**Why reserve space?** Suppose you have 2 GB left and start two 1.5 GB uploads. The first reserves its space immediately. The second sees only 0.5 GB available. Committing the first file moves those bytes from *reserved* to *used* under the same lock.

### Download and preview flow

```mermaid
flowchart TD
    A["Check owner and select required chunks"] --> B{"Chunk in RAM?"}
    B -->|Yes| R["Return requested bytes"]
    B -->|No| C{"URL missing, malformed<br/>or expires within 60 seconds?"}
    C -->|Yes| D["Get webhook message<br/>Save fresh URL in SQLite"]
    C -->|No| E["Fetch CDN attachment"]
    D --> E
    E -->|"403 or 404, refresh unused"| D
    E -->|"Success"| F["Authenticate and decrypt<br/>Verify plaintext length"]
    F --> G["Cache if it fits"]
    G --> R
    E -->|"Unrecoverable error"| H["Stop the transfer"]
    F -->|"Invalid tag or persistent size mismatch"| H
```

The [signed URL](https://docs.discord.com/developers/reference#signed-attachment-cdn-urls) is disposable. The message ID is the useful bit. On a cache miss the server reads Discord's hexadecimal `ex` timestamp and renews the URL if necessary. A rejected URL gets one refresh opportunity per chunk request.

The in-memory cache evicts the least recently used chunks first. Replacing a key subtracts the old value's byte count before adding the new one. The default budget is **256 MiB of chunk payloads**. Python objects, in-flight requests and ZIP buffers use additional memory.

### Data model

```mermaid
erDiagram
    USERS ||--o{ FILES : owns
    USERS ||--o{ FOLDERS : owns
    FILES ||--o{ CHUNKS : contains
    USERS {
        TEXT id PK
        TEXT username UK
        TEXT password_hash
        INTEGER session_version
        INTEGER quota_bytes
        INTEGER deletion_pending
    }
    FILES {
        TEXT id PK
        TEXT owner_id FK
        TEXT filename
        TEXT folder_path
        INTEGER size_bytes
        INTEGER encryption_version
    }
    FOLDERS {
        TEXT owner_id PK, FK
        TEXT path PK
    }
    CHUNKS {
        TEXT file_id PK, FK
        INTEGER chunk_index PK
        TEXT message_id
        TEXT cdn_url
        INTEGER size_bytes
    }
    LOGIN_ATTEMPTS {
        TEXT id PK
        BLOB account_key
        BLOB ip_key
        REAL attempted
    }
```

Selected columns shown. `login_attempts` stands alone so limits work even for unknown usernames. Files and folders share an owner and path convention. Uploading into `Vacation/Hawaii/Beach` registers all three levels, so they survive after the last file is removed.

## Tech stack

| Layer | Choice | What it does |
|---|---|---|
| Backend | Flask + Waitress | One Python process, eight HTTP threads and background jobs |
| Frontend | Jinja + vanilla HTML/CSS/JS | Three templates, no bundler |
| Authentication | Werkzeug + Flask sessions + Flask-WTF | Password hashes, signed cookies and CSRF protection |
| Metadata | SQLite with WAL and foreign keys | Users, files, folders, chunks and login attempts |
| Storage | Discord webhook + CDN | One message per encrypted attachment |
| Encryption | `cryptography` | AES-256-GCM with file ID and chunk index as associated data |
| Media | Pillow + browser video/canvas APIs | EXIF dates, frame capture and WebP thumbnails |
| Deployment | Python 3.12 or Docker Compose | Native install, local image build or GHCR pull |

## Getting started

### 1. Create a private Discord webhook

In a server you control, create a dedicated private channel. Open **Edit Channel → Integrations → Webhooks → New Webhook**, then copy the webhook URL. One webhook serves the entire instance. People using your copy of HardenedNimbus only need a local account.

### 2. Configure three secrets

From the root of **this fork**, generate two independent keys for a **new** installation. Run this command twice and use a different output for each key.

```bash
python -c "import secrets; print(secrets.token_hex(32))"
```

Create a local `.env` next to `app.py` and replace all three placeholders.

```dotenv
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/WEBHOOK_ID/WEBHOOK_TOKEN
NIMBUS_SECRET_KEY=PASTE_FIRST_RANDOM_VALUE
NIMBUS_ENCRYPTION_KEY=PASTE_SECOND_RANDOM_VALUE
```

> [!WARNING]
> **Moving an existing installation? Keep its encryption key.** Changing the Flask secret signs users out. Changing the encryption key makes old uploads unreadable without the original key. Keep secrets out of Git, Docker images and screenshots.

### 3. Pick a way to run it

#### Native Python

Use Python 3.12, ideally in a virtual environment. The Docker requirements file also contains the dependencies for a native install.

```bash
python -m venv .venv
# Linux / macOS
source .venv/bin/activate
# Windows PowerShell users can activate with .\.venv\Scripts\Activate.ps1

python -m pip install -r requirements-docker.txt
python -m flask --app app create-admin
python app.py
```

The admin command prompts for a username and password. Open **http://127.0.0.1:5000** and sign in. The application creates its SQLite tables on startup.

#### Docker Compose

To build locally from the included Dockerfile, use the same `.env` and run:

```bash
docker compose up -d --build
docker compose exec nimbus python -m flask --app app create-admin
```

The default Compose project publishes port 5000 on loopback and keeps application data in a named volume mounted at `/data`. Use the same project name when upgrading so Compose finds the same volume. See [DOCKER.md](DOCKER.md) for the existing-database import procedure.

#### Pull from GHCR

The included GitHub Actions workflow builds Linux AMD64 and ARM64 images on pushes to `main`. It publishes `latest` and `sha-<full-commit-hash>` tags. After your first successful build, add the lowercase image path to `.env`:

```dotenv
NIMBUS_IMAGE=ghcr.io/your-owner/your-repository:latest
```

```bash
docker compose -f compose.ghcr.yaml pull
docker compose -f compose.ghcr.yaml up -d
docker compose -f compose.ghcr.yaml exec nimbus python -m flask --app app create-admin
```

For a private package, authenticate Docker with GHCR first. On a NAS you can run `python -m flask --app app create-admin` directly in the running container's terminal. Only create the first administrator on a fresh database.

> [!NOTE]
> **Coming from upstream Nimbus?** The original `database.json` is a different format. This fork doesn't automatically import it or encrypt old attachments. Keep the original installation and data until you've verified your new library.

## Using HardenedNimbus

- **Upload** — hit the floating **+** button or **Upload here** inside a folder. **Upload folder** brings in a directory tree on supported browsers.
- **Browse** — **Gallery** shows media uploaded from that tab. **All Files** includes everything you own. **Folders** has breadcrumbs and a **New folder** button.
- **Preview** — open a photo or video in the lightbox. Use the arrow keys to move between items.
- **Select** — check several files or use **Select all**, then download a ZIP or delete them together.
- **Manage users** — administrators can open **Admin panel** from the account menu. Leaving a quota blank means unlimited. Zero blocks uploads. Lowering a quota leaves existing files intact.
- **Delete an account** — type the username to confirm. The worker waits for registered uploads, removes Discord messages and cleans up local records. The account stays disabled if cleanup fails.

## API reference

Routes are relative to the application's origin. Sign in with a session cookie. For `POST`, `PATCH` and `DELETE`, send the page's `<meta name="csrf-token">` value in `X-CSRFToken`. This includes login. Load the dashboard after signing in to get the new session's token.

### Sessions and storage

| Method | Route | Purpose |
|---|---|---|
| `GET` | `/login` | Sign-in page and initial CSRF token |
| `POST` | `/api/login` | JSON fields `username`, `password` and optional `remember_me` |
| `POST` | `/api/logout` | Clear the current browser session |
| `GET` | `/` | File manager |
| `GET` | `/api/storage` | Used, reserved, available and quota bytes, plus `unlimited` |
| `GET` | `/api/files` | Your files, newest first, without chunk URLs |
| `POST` | `/api/upload` | Start a job and return `202` with `upload_id`, `chunk_total` and `total_bytes` |
| `GET` | `/api/upload/status/<upload_id>` | Poll your upload's progress |
| `GET` | `/api/files/<file_id>/thumbnail` | Decrypted WebP thumbnail when available |
| `GET` | `/api/files/<file_id>/preview` | Inline stream, including `206 Partial Content` for byte ranges |
| `GET` | `/api/files/<file_id>/download` | Stream the reassembled file |
| `DELETE` | `/api/files/<file_id>` | Remove the file and its Discord messages |
| `POST` | `/api/files/bulk-download` | Download a ZIP of the supplied `ids` |
| `POST` | `/api/files/bulk-delete` | Delete the supplied `ids` |
| `GET` | `/api/folders` | List your folder paths |
| `POST` | `/api/folders` | Create a folder from a JSON `path` |
| `POST` | `/api/folders/delete` | Recursively remove a folder by `path` |

Uploads use `multipart/form-data`. Send `file` plus optional `relative_path`, `source`, `last_modified` (Unix milliseconds) and `thumbnail` (up to 1 MiB). A `202` means the worker accepted the job. Wait for `done` before treating the file as stored.

### Administration

| Method | Route | Purpose |
|---|---|---|
| `GET` | `/admin` | Admin dashboard |
| `GET` | `/api/admin/stats` | Totals for accounts, files, bytes, chunks and pending deletions |
| `GET` | `/api/admin/users` | Accounts, roles, status, usage and quotas |
| `POST` | `/api/admin/users` | Create a user with optional `is_admin` and `quota_bytes` |
| `PATCH` | `/api/admin/users/<user_id>` | Change username, role, active status or quota |
| `POST` | `/api/admin/users/<user_id>/password` | Set a new password and revoke sessions |
| `POST` | `/api/admin/users/<user_id>/revoke` | Invalidate existing sessions |
| `DELETE` | `/api/admin/users/<user_id>` | Disable the account and queue deletion |
| `GET` | `/api/admin/users/<user_id>/deletion` | Poll the deletion job, including after the account disappears |

## Project structure

```text
HardenedNimbus/
├── app.py                       # Flask routes, workers, SQLite and Discord logic
├── templates/
│   ├── index.html               # Gallery, folders, file manager and upload queue
│   ├── login.html               # Sign-in page
│   └── admin.html               # User management and storage statistics
├── requirements-docker.txt      # Also used for native Python installs
├── Dockerfile
├── compose.yaml                 # Build locally
├── compose.ghcr.yaml            # Pull a published image
├── .github/workflows/ghcr.yml   # Multi-platform image publishing
├── DOCKER.md                    # Deployment and data import notes
├── test_login_limits.py
└── README.md
```

The runtime data directory holds `nimbus.db`, `thumbnails/`, `logs/` and `temp_storage/`. Keep those out of source control.

## Configuration

| Setting | Default | What it controls |
|---|---|---|
| `DISCORD_WEBHOOK_URL` | Required for storage | Webhook used to create, retrieve and delete messages |
| `NIMBUS_SECRET_KEY` | Required | Flask session signing, CSRF and login limit identifiers |
| `NIMBUS_ENCRYPTION_KEY` | Required | 32 bytes encoded as 64 hex characters |
| `NIMBUS_DATA_DIR` | App directory, `/data` in Docker | Base path for local application data |
| `NIMBUS_DATABASE_PATH` | `nimbus.db` under the data directory | SQLite file |
| `NIMBUS_THUMBNAIL_DIR` | `thumbnails` | Encrypted thumbnail directory |
| `NIMBUS_THUMBNAIL_SIZE` / `NIMBUS_THUMBNAIL_QUALITY` | `320` / `80` | Maximum edge in pixels and WebP quality |
| `NIMBUS_CACHE_SIZE_MB` | `256` | Decrypted chunk cache in MiB. Set to `0` to disable |
| `NIMBUS_LOGIN_USER_LIMIT` / `NIMBUS_LOGIN_IP_LIMIT` | `5` / `20` | Per-account and per-IP login attempt limits |
| `NIMBUS_LOGIN_WINDOW_SECONDS` | `300` | Rolling window. Successful logins release their own slots |
| `NIMBUS_USER_DELETE_TIMEOUT` | `30` | Minutes to wait for active uploads before failing account cleanup |
| `NIMBUS_MAX_REQUEST_BYTES` | `17179869184` | Waitress limit for the entire request, including multipart overhead |
| `NIMBUS_HOST` | `127.0.0.1` natively, `0.0.0.0` in Docker | Waitress bind address inside the running environment |
| `NIMBUS_PORT` | `5000` | Published host port in Compose |
| `NIMBUS_HTTPS` | `0` | Set to `1` to require HTTPS for the session cookie |
| `NIMBUS_TRUSTED_PROXY` | Empty | IP of the immediate trusted reverse proxy |
| `NIMBUS_LOG_LEVEL` / `NIMBUS_LOG_SIZE_MB` / `NIMBUS_LOG_BACKUPS` | `INFO` / `10` / `5` | Console and rotating file logs |

`CHUNK_SIZE` and `DISCORD_MAX_RETRIES` are Python constants in `app.py`. Their defaults are 9,800,000 bytes and 6 retries. With Compose, pass any additional application settings explicitly through the service's `environment` block.

## Known limitations

- **One process per library.** Upload reservations, job progress, Discord cooldowns and the chunk cache live in memory. Running multiple workers or replicas splits that state.
- **Large uploads need temporary space.** Waitress can buffer requests and the app saves a temporary copy before checking the quota. The default 16 GiB request ceiling includes form data. A reverse proxy may impose a smaller limit.
- **ZIP downloads use RAM.** The server builds the archive in memory. Download very large files individually.
- **Seeking fetches whole chunks.** Even a short byte range can require downloading and decrypting a full chunk. Video playback and frame capture depend on browser codec support.
- **Interrupted jobs have limits.** A restart loses live progress. Pending account deletions can repeat earlier work. Interrupted uploads can leave temporary files or orphaned Discord messages.
- **The file list loads all your records.** Large libraries may take longer to open. There is no pagination yet.
- **Discord controls availability.** A working webhook, intact messages and reachable attachments are all necessary for recovery.

## Security, privacy & Discord ToS considerations

### What leaves the server?

| Location | What lives there |
|---|---|
| Discord | Randomly named encrypted attachments, their sizes, message IDs and timestamps |
| SQLite | Usernames, password hashes, filenames, paths, dates, ownership, message IDs and signed URLs |
| Server disk | SQLite, encrypted WebP thumbnails, logs and temporary plaintext uploads |
| Server memory | Keys, plaintext during processing and recently decrypted chunks |

**Encryption is server-side.** The server can read your files. Users share the instance's encryption key and the application enforces ownership. The database itself is unencrypted. The browser also loads Font Awesome from a third-party CDN.

Each encrypted attachment adds 28 bytes to the plaintext length — a 12-byte random nonce and a 16-byte authentication tag. The file ID and chunk index are authenticated alongside the data. A chunk copied into the wrong position fails authentication.

### Before sharing an instance

- **Use HTTPS.** Behind a reverse proxy, set `NIMBUS_HTTPS=1` and trust only the verified immediate proxy IP. A shared Docker gateway can represent several clients. Restrict direct access to the backend port.
- **Protect the webhook and the database.** Keep the Discord channel private. Someone with channel access can still remove encrypted messages if their Discord permissions allow it.
- **Back up a consistent SQLite snapshot and keep the encryption key separately.** SQLite uses WAL. Use SQLite's backup API or the procedure in [DOCKER.md](DOCKER.md). Keep copies of important originals independently of Discord.
- **Check the platform rules.** Read Discord's [Terms of Service](https://discord.com/terms) and [Developer Policy](https://discord.com/developers/docs/policies-and-agreements/developer-policy) (this probably breaks them tho lol). Webhooks and the CDN carry no storage or retention guarantee for this project.

## Roadmap

- [x] SQLite metadata, account ownership and storage quotas
- [x] Encrypted chunks and thumbnails
- [x] Authentication, administration, CSRF protection and login rate limits
- [x] Docker Compose and GHCR build workflow
- [ ] Pagination for large libraries
- [ ] Finer-grained deletion checkpoints and orphan cleanup
- [ ] Other shit like drag and drop and cancelling in-progress uploads maybe idk 

## Contributing

1. Fork the repo and create a branch with `git checkout -b feature/my-change`.
2. Try to keep the backend easy to follow and the frontend build-free.
3. Test please.
4. Open a PR describing what changed and how you tested it.

Bug reports are welcome too. Please redact webhook URLs, cookies, passwords, signed attachment links and keys before sharing logs or screenshots.

## License

HardenedNimbus builds on [Nimbus by EncryptWiser](https://github.com/EncryptWiser/Nimbus), released under the [MIT License](LICENSE). Keep the original copyright and license notice with redistributed copies.

---

*HardenedNimbus is an independent community project. It is not affiliated with, endorsed by or sponsored by Discord Inc.*

*also this readme, unlike the vast majority of the code, is ai slop I was tired it's like 2am after christmsas shhh*
