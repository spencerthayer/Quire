# Quire

**Quire** is an open-source, self-hosted RSS/Atom aggregation, full-text article extraction, AI curation, and automated publication platform written in Rust. It runs as a single lightweight container on a home server or Portainer stack, persisting all data and job queues in SQLite without external cloud infrastructure.

---

## Project Overview

Quire turns RSS and Atom feeds into structured, readable publications for e-readers or text-to-speech listening in **ElevenReader**.

### Implementation Status

Quire is developed in incremental phases (see [`docs/roadmap.md`](docs/roadmap.md)):

| Capability | Status | Phase |
|---|---|---|
| Rust HTTP server (`axum`), structured logging, graceful shutdown | **Implemented** | Phase 1 |
| SQLite database (`WAL` mode, foreign keys, automatic migrations) | **Implemented** | Phase 1 |
| Browser interface (`Dashboard`, `Feeds`, `Articles`, `Editions`, `Settings`) | **Implemented** | Phase 1 |
| Feed subscription CRUD (add, edit, enable/disable, delete, SSRF URL validation) | **Implemented** | Phase 1 |
| Three-tier configuration (`env` > SQLite `settings` > defaults) & CSRF protection | **Implemented** | Phase 1 |
| Health check endpoint (`GET /health`) & CLI probe (`quire healthcheck`) | **Implemented** | Phase 1 |
| Multi-stage Docker image, Docker Compose, Portainer stack & GHCR CI/CD | **Implemented** | Phase 1 |
| Asynchronous RSS 2.0, RSS 1.0/RDF & Atom 1.0 fetching (`reqwest` + `feed-rs`) | **Implemented** | Phase 2 |
| Conditional HTTP requests (`ETag` / `Last-Modified` / `304`), retries & backoff | **Implemented** | Phase 2 |
| Canonical URL normalization & cross-feed article deduplication | **Implemented** | Phase 2 |
| Persistent SQLite extraction queue (`article_extraction_jobs`) & crash recovery | **Implemented** | Phase 2 |
| Full-text readability extraction (`dom_smoothie`), HTML sanitization & summary fallback | **Implemented** | Phase 2 |
| Background feed scheduler, manual "Fetch Now", fetch history & article reader UI | **Implemented** | Phase 2 |
| Article library full-text search across titles, authors, and extracted content (FTS5) | **Implemented** | Phase 3 |
| Feed tags and source-priority ordering in the article library | **Implemented** | Phase 3 |
| Configurable article retention and automatic cleanup (off by default) | **Implemented** | Phase 3 |
| AI classification, relevance scoring, summaries, and briefings with spending limits (Ollama / OpenAI-compatible) | **Implemented** | Phase 4 |
| Daily, weekly, and on-demand editions with EPUB 3 and TXT downloads | **Implemented** | Phase 5 |
| Delivery of editions to ElevenReader (experimental, unofficial API) | **Implemented** | Phase 6 |
| Publication profiles with their own schedule, feeds, and limits | **Implemented** | Phase 7 |
| Per-feed keyword, length, and extraction rules | **Implemented** | Phase 7 |
| Activity log, ntfy and webhook notifications, and an optional login | **Implemented** | Phase 7 |
| Full testing and QA under real conditions | Planned | Phase 8 |

> **Note on Current Scope**: Phases 1 to 7 are complete. Quire can build EPUB and TXT editions from several scheduled profiles or on demand, send them to ElevenReader, send notifications, filter feeds by keyword and length, classify, score, and summarize articles with a local or hosted model, write briefings, search the article library, tag and prioritize feeds, delete old articles after a configurable number of days, subscribe to RSS/Atom feeds, poll them automatically or manually, deduplicate entries across feeds, extract and sanitize full article content (with summary fallback), and display articles and fetch diagnostics in the browser.

> **Note on ElevenReader Integration**: ElevenReader does not currently publish an official public REST API for third-party document uploads. Quire's delivery relies on an experimental, undocumented Firebase token refresh and upload workflow that can stop working at any time.

> **Security Notice**: Quire has no login until you set `QUIRE_AUTH_USERNAME` and `QUIRE_AUTH_PASSWORD`. They protect every page except `/health`. The login is a single shared account using HTTP Basic, which sends the password with every request, so use it on a trusted private network or behind a reverse proxy with HTTPS. Do not expose Quire directly to the public internet.

> **Single instance**: Exactly one Quire process may use a data directory. Startup takes an exclusive lock on `{QUIRE_DATA_DIR}/quire.lock` and exits if another process holds it. The lock is released when the process exits, including after a crash. `/data` must be local storage. The lock is not reliable on NFS or SMB.

---

## How Ingestion & Extraction Work

1. **Adding a Feed**: Navigate to `/feeds` and submit the **Add Feed** form with a feed name, RSS/Atom URL, and optional per-feed polling interval or entry limit override.
2. **Manual Fetching**: Click **Fetch Now** on any feed row (or on `/feeds/{id}`), or click **Fetch All Enabled** at the top of `/feeds`. The request validates CSRF, marks the feed due (`next_scheduled_fetch_at = now`, `manual_requested_at = now`), and notifies the background workers. It does not fetch inside the HTTP request. A request is durable: if the process stops before the fetch runs, the next start still sees it. Repeated clicks coalesce into one request. A click while that feed is already running changes nothing, and the UI says the fetch is already running. Manual requests still run when automatic polling is paused.
3. **Automatic Scheduling**: One process runs two dispatchers (feeds and article extraction). Each admits new work only while its in-flight count is below its limit (`QUIRE_FETCH_CONCURRENCY`, `QUIRE_EXTRACTION_CONCURRENCY`). Lowering a limit does not cancel work already running. It stops new claims until the in-flight count drops. Workers wake on a short poll and on notify. Feed discovery is not delayed by an extraction backlog.
4. **Deduplication**: Discovered entries have their links resolved and canonicalized (stripping fragments and tracking parameters like `utm_*` and `fbclid`). Articles are deduplicated by `canonical_url` globally and tracked per feed in `article_feed_sources`. Deleting one feed preserves articles that were also discovered by another feed.
5. **Persistent Extraction Queue**: Newly discovered or updated articles atomically enqueue a job in `article_extraction_jobs` inside the same SQLite transaction. Bounded workers claim jobs with `BEGIN IMMEDIATE`, fetch the article HTML, run `dom_smoothie` readability extraction, sanitize the HTML with `ammonia`, compute a SHA-256 `content_hash`, and store the result. If full-text extraction fails, Quire falls back to the sanitized feed summary (`fallback` status) when available.
6. **Inspecting Articles & Retrying Extraction**: Browse `/articles` (with filters for feed, extraction status, published date, and discovered date) and open `/articles/{id}` to read the sanitized article body or click **Retry Extraction / Refresh Content**.

### Troubleshooting Ingestion Failures

* Visit `/feeds/{id}` to inspect the **Recent Fetch History** table (`HTTP` status code, duration in milliseconds, error category, and message).
* Visit `/` (**Dashboard**) to see **Recent Ingestion Failures** across all feeds and current extraction queue counts.
* If a feed returns `ssrf_blocked`, verify that the feed URL and its redirects point to public internet addresses rather than private LAN or loopback IPs.

---

## Feed Rules

Each feed can have its own rules, on the add and edit forms.

* **Required and blocked keywords**: Checked when an entry is fetched, against its title and the text in the feed. Upper and lower case do not matter, and only whole words match, so `AI` does not match "said". Rejected entries are not stored and count as skipped in the fetch history. An article that another feed also lists is still stored through that feed. After a change, the next fetch looks at all current entries again. Articles that are already stored stay.
* **Minimum length**: Shorter articles stay in the library but are left out of editions, briefings, and automatic AI analysis. Changes apply immediately. Articles extracted before the upgrade to Phase 7 have no word count and always pass until you refresh them.
* **Article text selector**: A CSS selector for sites where the wrong text is extracted. If it matches nothing, the text is detected automatically.
* **Use the text in the feed**: Skips the download, for feeds that contain full articles.

The last two apply to new articles. Click **Retry Extraction / Refresh Content** on an article to apply them to an older one.

---

## AI Analysis & Briefings

AI is off until it is configured. Set the provider, model, and (for hosted providers) token prices on `/settings` or with `QUIRE_AI_*` variables.

* **Automatic analysis**: When turned on, each article from the last 7 days gets a category, topics, a summary, and a relevance score from 0 to 100 against your topic profile. Older articles are only analyzed when you click **Analyze** on the article page.
* **Briefings**: `/briefings` combines up to 20 of the most relevant summaries from the last day or week. Every section links to its sources.
* **Budgets**: Before each request, Quire adds its highest possible cost to what was already spent. If the total exceeds the daily or monthly budget, the request is not sent and processing pauses. The dashboard shows spending based on the prices you entered, so check them against your provider's price list.
* **Ollama in Docker**: Use `http://host.docker.internal:11434` when Ollama runs on the Docker host. Ollama must listen on an address the container can reach (`OLLAMA_HOST=0.0.0.0`).
* **LM Studio, llama.cpp, vLLM**: Choose `openai`, set the base URL, and enter `0` for both prices.
* **Privacy**: Headlines and article text are sent to the configured server. Use a local model to keep them on your network.
* **API key**: The key is only sent to the provider's default address or to a base URL set with `QUIRE_AI_BASE_URL`, never to one entered in the browser.

---

## Editions

An edition collects articles into one EPUB and one plain-text file for reading or listening. Build one at any time on `/editions`, or create profiles on `/profiles` that build them on a schedule.

* **Profiles**: Each profile has its own days, time, feeds (chosen by tag), limits, minimum length, briefing, and ElevenReader delivery. For example, a "Morning Tech" profile on weekdays with the tag `technology`, and a "Weekend Reads" profile on Saturday with at least 1200 words. An article can appear in the editions of several profiles. Schedules saved before Phase 7 become profiles automatically.
* **Selection**: Only articles with full text are used. Articles that AI scored below the minimum relevance are left out, and articles without a score are kept. Each feed and each edition has a maximum number of articles.
* **Order**: Highest relevance first (articles without a score count as 50), then feed priority, then newest.
* **Contents**: A "Quick Skim" list of all articles with links and AI summaries, an optional AI briefing, then the articles. The TXT file contains no web addresses, so it can be read aloud.
* **Schedule**: Each scheduled edition covers the time since the last finished one of its profile. If Quire was off at the scheduled time, it builds the edition when it starts again. It waits up to 30 minutes for articles that are still being extracted or analyzed.
* **Storage**: Files are kept in `/data/editions`. Quire never deletes editions, and the retention policy keeps the articles in them.

---

## ElevenReader Delivery (Experimental)

Quire can upload editions to your ElevenReader library. ElevenLabs offers no official API for this, so it can stop working without notice.

1. Sign in at [elevenreader.io](https://elevenreader.io), open the browser's developer console, and run:

   ```js
   JSON.parse(localStorage.getItem(Object.keys(localStorage).find(k => k.startsWith('firebase:authUser:')))).stsTokenManager.refreshToken
   ```

2. Set the result as `QUIRE_ELEVENREADER_REFRESH_TOKEN` and restart Quire. The token gives full access to your ElevenReader account, so treat it like a password. Quire never stores or displays it.
3. Click **Send** next to an edition on `/editions`, or turn on **Send to ElevenReader when ready** in a profile.

* **Retries**: When ElevenReader is unreachable or busy, Quire tries up to 6 times over about 2.5 hours. If an upload breaks off and may have arrived, Quire does not repeat it, because that could create a duplicate. Check your library, then click **Try Again** if it is missing.
* **Limits**: ElevenReader accepts files of up to 500 pages. Lower the maximum number of articles if an edition is refused.
* **Your responsibility**: ElevenReader's terms allow personal, non-commercial use and require that you have the right to upload the content.

---

## Activity & Notifications

`/activity` lists finished and failed editions, every delivery step, and feeds that fail 3 times in a row or work again. The latest 2,000 events are kept.

To receive them as notifications, set `QUIRE_NOTIFY_URL` and restart Quire. Then click **Send Test Notification** on `/activity`.

* **ntfy**: Use the address of a topic, such as `https://ntfy.sh/your-secret-topic`. On ntfy.sh, anyone who knows the topic name can read it. Set `QUIRE_NOTIFY_TOKEN` for a protected topic.
* **Webhook**: Choose the JSON format. Quire sends a `POST` with `event`, `failure`, `title`, `message`, `edition_id`, and `created_at`.
* **Volume**: Choose **Problems only** in Settings to skip finished and sent editions.
* **Retries**: When the server is unreachable or busy, Quire tries up to 6 times over about 30 minutes. Events from before notifications were set up are not sent.

---

## Configuration Reference

Configuration is resolved in strict priority order: **Environment variables (`QUIRE_*`)** > **SQLite `settings` table (`/settings` UI)** > **Compiled defaults**.

| Variable | Default | Phase Status | Description |
|---|---|---|---|
| `QUIRE_HOST` | `0.0.0.0` | Active (Phase 1) | Bind address for the HTTP server |
| `QUIRE_PORT` | `8080` | Active (Phase 1) | HTTP listen port |
| `QUIRE_LOG_LEVEL` | `info` | Active (Phase 1) | Log filter (`error`, `warn`, `info`, `debug`, `trace`) |
| `QUIRE_DATA_DIR` | `/data` (or `./data` locally) | Active (Phase 1) | Directory for persistent SQLite data and generated files |
| `QUIRE_DATABASE_URL` | `sqlite:///data/quire.db` | Active (Phase 1) | SQLite connection URL |
| `QUIRE_TIMEZONE` | `America/Los_Angeles` | Active (Phase 1) | IANA timezone (locks UI setting when set via env) |
| `QUIRE_FETCH_ENABLED` | `true` | Active (Phase 2) | Enable or pause automatic scheduled feed polling |
| `QUIRE_FETCH_INTERVAL_MINUTES` | `60` | Active (Phase 2) | Default polling interval in minutes (`5..=10080`) |
| `QUIRE_FETCH_MIN_INTERVAL_MINUTES` | `5` | Active (Phase 2) | Minimum allowed polling interval in minutes |
| `QUIRE_FETCH_CONCURRENCY` | `4` | Active (Phase 2) | Maximum concurrent feed HTTP requests (`1..=32`) |
| `QUIRE_EXTRACTION_CONCURRENCY` | `4` | Active (Phase 2) | Maximum concurrent article extractions (`1..=32`) |
| `QUIRE_FEED_REQUEST_TIMEOUT_SECONDS` | `30` | Active (Phase 2) | Timeout in seconds for feed HTTP requests (`5..=300`) |
| `QUIRE_ARTICLE_REQUEST_TIMEOUT_SECONDS` | `45` | Active (Phase 2) | Timeout in seconds for article HTML requests (`5..=300`) |
| `QUIRE_MAX_FEED_RESPONSE_BYTES` | `10485760` (10 MiB) | Active (Phase 2) | Maximum streaming response size for feeds |
| `QUIRE_MAX_ARTICLE_RESPONSE_BYTES` | `15728640` (15 MiB) | Active (Phase 2) | Maximum streaming response size for articles |
| `QUIRE_MAX_FEED_ENTRIES` | `200` | Active (Phase 2) | Maximum entries processed per feed fetch (`1..=5000`) |
| `QUIRE_FETCH_MAX_ATTEMPTS` | `3` | Active (Phase 2) | Bounded retry attempts for transient HTTP errors (`1..=10`) |
| `QUIRE_FETCH_RETRY_INITIAL_SECONDS` | `2` | Active (Phase 2) | Initial retry backoff in seconds |
| `QUIRE_FETCH_RETRY_MAX_SECONDS` | `30` | Active (Phase 2) | Maximum retry backoff in seconds |
| `QUIRE_ARTICLE_RETENTION_DAYS` | `0` (keep forever) | Active (Phase 3) | Permanently delete articles this many days after discovery (`0..=3650`), except those used in an edition or waiting for extraction |
| `QUIRE_AI_ENABLED` | `false` | Active (Phase 4) | Analyze new articles automatically |
| `QUIRE_AI_PROVIDER` | *(empty)* | Active (Phase 4) | `ollama`, `openai` (any OpenAI-compatible server), or `openrouter` |
| `QUIRE_AI_BASE_URL` | provider's address | Active (Phase 4) | Model server address |
| `QUIRE_AI_MODEL` | *(empty)* | Active (Phase 4) | Model name |
| `QUIRE_AI_API_KEY` | *(empty)* | Active (Phase 4) | Secret API key (environment only; never displayed) |
| `QUIRE_AI_TOPIC_PROFILE` | *(empty)* | Active (Phase 4) | Your interests in plain words; empty skips relevance scoring |
| `QUIRE_AI_INPUT_PRICE` | *(empty)*; `0` for Ollama | Active (Phase 4) | US dollars per million input tokens |
| `QUIRE_AI_OUTPUT_PRICE` | *(empty)*; `0` for Ollama | Active (Phase 4) | US dollars per million output tokens |
| `QUIRE_AI_DAILY_BUDGET_USD` | `1` | Active (Phase 4) | Daily spending limit (UTC); `0` allows only free models |
| `QUIRE_AI_MONTHLY_BUDGET_USD` | `10` | Active (Phase 4) | Monthly spending limit (UTC); `0` allows only free models |
| `QUIRE_ELEVENREADER_REFRESH_TOKEN` | *(empty)* | Active (Phase 6) | Secret Firebase refresh token (environment only; never displayed) |
| `QUIRE_ELEVENREADER_FORMAT` | `epub` | Active (Phase 6) | File to send: `epub` or `txt` |
| `QUIRE_AUTH_USERNAME` | *(empty)* | Active (Phase 7) | User name of the login; must be set together with the password |
| `QUIRE_AUTH_PASSWORD` | *(empty)* | Active (Phase 7) | Secret password of the login (environment only; never displayed) |
| `QUIRE_NOTIFY_URL` | *(empty)* | Active (Phase 7) | Secret ntfy topic or webhook address (environment only; never displayed) |
| `QUIRE_NOTIFY_TOKEN` | *(empty)* | Active (Phase 7) | Secret access token for the notification server (environment only; never displayed) |
| `QUIRE_NOTIFY_EVENTS` | `all` | Active (Phase 7) | `all`, or `failures` for problems only |
| `QUIRE_NOTIFY_FORMAT` | `ntfy` | Active (Phase 7) | `ntfy` or `json` |

---

## Local Development & Testing

```bash
# Run locally with SQLite stored in ./data/quire.db
QUIRE_DATA_DIR=./data QUIRE_DATABASE_URL=sqlite://./data/quire.db cargo run

# Check formatting, linting, tests, and release build
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo build --release
```

---

## Docker Compose & Portainer Deployment

### Build and Run Locally

```bash
docker compose config
docker compose build
docker compose up -d
```

### Deploying in Portainer

1. In Portainer, navigate to **Stacks** → **Add stack**.
2. Deploy using `ghcr.io/spencerthayer/quire:latest` (or an immutable commit SHA tag `ghcr.io/spencerthayer/quire:sha-<commit>`):

```yaml
services:
  quire:
    image: ghcr.io/spencerthayer/quire:latest
    container_name: quire
    restart: unless-stopped
    ports:
      - "${QUIRE_PORT:-8080}:8080"
    environment:
      QUIRE_HOST: "0.0.0.0"
      QUIRE_PORT: "8080"
      QUIRE_DATA_DIR: "/data"
      QUIRE_DATABASE_URL: "sqlite:///data/quire.db"
      QUIRE_LOG_LEVEL: "${QUIRE_LOG_LEVEL:-info}"
      QUIRE_TIMEZONE: "${QUIRE_TIMEZONE:-America/Los_Angeles}"
      QUIRE_AUTH_USERNAME: "${QUIRE_AUTH_USERNAME:-}"
      QUIRE_AUTH_PASSWORD: "${QUIRE_AUTH_PASSWORD:-}"
    volumes:
      - quire_data:/data
    healthcheck:
      test:
        - CMD
        - /app/quire
        - healthcheck
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 30s

volumes:
  quire_data:
```

All SQLite database files (`/data/quire.db`, `/data/quire.db-wal`, `/data/quire.db-shm`) and generated editions (`/data/editions`) persist in the `quire_data` volume across container restarts and recreations. Back up `/data/quire.db` periodically using standard SQLite backup tools or volume snapshots.

---

## License

Released under the [MIT License](LICENSE).
