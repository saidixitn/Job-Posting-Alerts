# Job Posting Alerts

> Autonomous monitoring bot and differential telemetry engine tracking structured job postings, schema validity, and Google for Jobs indexing health.

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue?style=flat-square&logo=python&logoColor=white)](https://python.org)
[![MongoDB](https://img.shields.io/badge/MongoDB-Atlas%20%2F%20Local-green?style=flat-square&logo=mongodb&logoColor=white)](https://mongodb.com)
[![Telegram](https://img.shields.io/badge/Alerts-Telegram%20Bot-2CA5E0?style=flat-square&logo=telegram&logoColor=white)](https://telegram.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-gray?style=flat-square)](LICENSE)

---

## What is this?

**Job Posting Alerts** is an automated monitoring system that tracks millions of structured job postings across multiple domains. It regularly inspects job feeds, verifies that search engine schemas (JSON-LD / Schema.org) are valid, and alerts operations teams via Telegram if listings drop or fail.

### Why was it built?

Search engines like **Google for Jobs** rely on strict structured data rules to index job opportunities. If a feed encounters a bug, a server timeout, or schema corruption, thousands of jobs can quietly drop out of search results overnight.

Most monitoring systems either:
1. Don't check until someone notices traffic dropping weeks later, or
2. Send noisy, spammy alerts every hour with raw numbers that everyone learns to ignore.

This project was built around a single engineering philosophy: **alert on change, not on state**. By computing the delta between consecutive runs, it only notifies the team when a meaningful drop or critical schema error actually occurs.

---

## How it Works

```text
[ Job Feeds & Sitemaps ]
          │
          ▼
[ xml.py: HTTP Header Inspection & Lock ]
          │
          ▼
[ Alerts/posting_alerts.py: Differential Analysis ]
          │
          ▼
[ Telegram Bot Notification: Dispatches alerts with issue context ]
```

1. **Lightweight Feed Polling (`xml.py`)**: Sends fast HTTP `HEAD` requests to check `Last-Modified` headers without downloading gigabytes of unchanged files.
2. **Atomic Locking**: Uses MongoDB to ensure multiple scheduled runners never process the same feed simultaneously.
3. **Differential Detection (`Alerts/posting_alerts.py`)**: Fetches active posting counts concurrently using thread pools, compares them against previous historical baselines, and flags negative trends.
4. **Actionable Alerts**: Formats HTML messages with trend indicators (`↑` increase, `↓` drop, `→` steady) and sends them directly to Telegram channels or admins.

---

## Repository Structure

```text
Job-Posting-Alerts/
├── Alerts/
│   ├── posting_alerts.py       # Main differential alert evaluation engine
│   ├── requirements.txt        # Python dependency manifest
│   └── test.py                 # Test runner & formatting verifier
├── .github/
│   └── workflows/
│       ├── posting_alerts.yml  # Scheduled GitHub Actions cron for alerts
│       └── xml.yml             # Scheduled GitHub Actions cron for XML feeds
├── docs/
│   ├── ARCHITECTURE.md         # Detailed pipeline & data flow architecture
│   └── SETUP.md                # Step-by-step local & cloud deployment guide
├── xml.py                      # Feed timing, header check, and lock manager
├── .env.example                # Sanitized configuration template
├── .gitignore                  # Git hygiene rules (secrets & caches ignored)
└── README.md                   # Project overview & documentation
```

---

## Quick Start

### 1. Installation

```bash
git clone https://github.com/saidixitn/Job-Posting-Alerts.git
cd Job-Posting-Alerts

python3 -m venv .venv
source .venv/bin/activate
pip install -r Alerts/requirements.txt
```

### 2. Configuration

Copy the example environment template and add your credentials:

```bash
cp .env.example .env
```

| Variable | Description |
| :--- | :--- |
| `LOCAL_MONGO_URI` | MongoDB connection URI for posting history & chat IDs |
| `MONGO_URI` | MongoDB connection URI for XML feed timestamp tracking |
| `TELEGRAM_BOT_TOKEN` | Bot API token obtained from Telegram @BotFather |

### 3. Execution

```bash
# Run the alert evaluation engine
python3 Alerts/posting_alerts.py

# Run the feed timestamp checker
python3 xml.py
```

For complete deployment details and database schema specifications, see [**docs/SETUP.md**](docs/SETUP.md) and [**docs/ARCHITECTURE.md**](docs/ARCHITECTURE.md).

---

## License

This project is licensed under the MIT License.
