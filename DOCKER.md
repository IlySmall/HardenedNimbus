# HardenedNimbus

Keep one container and one Waitress process. The upload reservations and deletion
workers share in-memory state. Waitress runs eight threads.

## Prepare

Keep your existing .env beside compose.yaml. Compose reads NIMBUS_SECRET_KEY,
NIMBUS_ENCRYPTION_KEY and DISCORD_WEBHOOK_URL from it. Never regenerate the
encryption key for existing files. Back up the key and SQLite database separately.
Keep .env out of Git. The build context excludes it.

Run `docker compose config --quiet` and `docker compose build`.
The named volume starts empty. It persists across container replacements.
Do not use `docker compose down -v` unless you intend to erase it.

## Bring existing data over before starting

Stop the old server after uploads and deletions finish. Keep the original data.
Make a consistent snapshot with Python, substituting your actual database path.
Use a new empty staging directory. In the project directory run

    python -c "import sqlite3,pathlib; pathlib.Path('staging').mkdir(); a=sqlite3.connect('file:nimbus.db?mode=ro',uri=True); b=sqlite3.connect('staging/nimbus.db'); a.backup(b); b.close(); a.close()"

Optionally copy the old thumbnails directory to staging/thumbnails, including
video thumbnails. Import once into a fresh volume using

    docker compose run --rm --no-deps -v ./staging:/import:ro nimbus sh -ec 'test ! -e /data/nimbus.db && test -s /import/nimbus.db && cp -R /import/. /data/'

Check that the command succeeded before starting. The container runs as UID
10001 and needs read access to staging. Pending account deletions resume on
startup. Do not run two servers against the same Discord library.

## Start

    docker compose up -d
    docker compose logs -f nimbus

For a fresh database only, create the first administrator in another terminal
with `docker compose exec nimbus flask --app app create-admin`.
Open http://127.0.0.1:5000 locally. NIMBUS_PORT overrides the host port.
Verify existing accounts and download a sample file before removing staging.

For a separate Caddy container, join the same private Docker network and proxy
to nimbus:5000. For HTTPS set NIMBUS_HTTPS=1 and set NIMBUS_TRUSTED_PROXY to
the exact stable IP of the single trusted proxy as seen by Waitress. Configure
the proxy to overwrite forwarded client and scheme headers. Preserve Host.
Leave trusted proxy empty for direct access. Otherwise different users may share
an IP bucket or a misconfigured proxy may allow spoofed client addresses.

## Limits

Default rolling window is 300 seconds, with 5 attempts per normalized username
and 20 per IP. Successful attempts release their own slots. Failed attempts
survive restarts with the same database and Flask secret. Blocked requests do
not extend the window. An account can be temporarily locked by other clients.
Stale entries are removed at the next login attempt. Tune settings in compose.yaml.
Waitress caps each complete multipart request at 16 GiB by default. Allow
extra free disk space for request buffering and temporary upload files.
