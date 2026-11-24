# System Architecture

## Overview

`Job-Posting-Alerts` is an autonomous telemetry and monitoring system designed to track the health, volume, and schema validity of structured job listings on search engines (such as Google for Jobs).

The system operates on a core rule: **alert on change, not on state**. Rather than spamming alerts with raw counts, it computes historical deltas between consecutive runs to detect drops, crawl stalls, and schema discrepancies before listings disappear from search.

---

## Data Pipeline Flow

```text
[ External Job Feeds / Sitemaps ]
               │
               ▼
   [ xml.py (Feed Ingest) ]
   - Checks HTTP Last-Modified headers
   - Enforces distributed lock in MongoDB
   - Updates feed_timings & feed_timings_history
               │
               ▼
 [ Alerts/posting_alerts.py (Delta Engine) ]
   - Reads active domain records from MongoDB
   - Compares current hour vs. previous hour/day
   - Categorizes trends (↑ increase, ↓ drop, → steady)
               │
               ▼
     [ Notification Dispatch ]
   - Telegram Bot API (HTML-formatted summaries)
   - Dispatches critical drop alerts to admin chat
   - Sends daily executive rollups to team channels
```

---

## Core Components

### 1. Differential Alerting Engine (`Alerts/posting_alerts.py`)
- **Delta Detection**: Compares current count against historical thresholds. Drops exceeding tolerance triggers high-priority alerts.
- **Concurrent Workers**: Uses Python `ThreadPoolExecutor` with a pool of workers to fetch domain metrics concurrently with strict timeout boundaries.
- **Telegram HTML Formatter**: Formats concise, human-readable notifications with direction arrows (`↑`, `↓`, `→`) and normalized numerical formatting (`14.5k`).

### 2. Feed Timing & Sync Lock (`xml.py`)
- **HTTP Header Inspection**: Sends lightweight `HEAD` requests to partner feed URLs to check `Last-Modified` timestamps before downloading large XML files.
- **Distributed Concurrency Lock**: Uses MongoDB atomic operations (`ReturnDocument`) to prevent simultaneous runners from processing the same feed twice.
- **Timezone Normalization**: Automatically converts and aligns UTC timestamps to Indian Standard Time (IST) for operational reporting.

### 3. GitHub Actions Workflows
- **`posting_alerts.yml`**: Scheduled runner invoking `Alerts/posting_alerts.py`.
- **`xml.yml`**: Scheduled runner executing feed timing verification via `xml.py`.
