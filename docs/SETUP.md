# Setup & Configuration Guide

This guide walks you through setting up `Job-Posting-Alerts` locally and configuring it for automated execution via GitHub Actions.

---

## 1. Prerequisites

- Python 3.10 or higher
- A running MongoDB instance (Local or MongoDB Atlas)
- A Telegram Bot Token (from [@BotFather](https://t.me/botfather))

---

## 2. Local Environment Setup

1. **Clone the repository:**
   ```bash
   git clone https://github.com/saidixitn/Job-Posting-Alerts.git
   cd Job-Posting-Alerts
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r Alerts/requirements.txt
   ```

4. **Configure environment variables:**
   Copy the example environment template:
   ```bash
   cp .env.example .env
   ```
   Open `.env` and fill in your values:
   - `LOCAL_MONGO_URI`: Connection string to your local or remote MongoDB instance.
   - `TELEGRAM_BOT_TOKEN`: Token obtained from Telegram @BotFather.

---

## 3. Database Schema Requirements

The alerting engine expects the following MongoDB collections:

### Database: `domain_postings`
- **Collection: `chat_ids`**
  Stores Telegram recipients for notifications:
  ```json
  {
    "chat_id": 123456789,
    "role": "admin",
    "name": "Ops Lead"
  }
  ```

### Database: `xml_timings`
- **Collection: `feed_timings`**
  Tracks feed URLs, last modified timestamps, and processing status.
- **Collection: `feed_timings_history`**
  Audit log of historical feed modifications over time.
- **Collection: `feed_update_lock`**
  Atomic locks preventing concurrent duplicate feed runs.

---

## 4. Running Locally

Test the alerting engine:
```bash
python3 Alerts/test.py
```

Run the production alert evaluation:
```bash
python3 Alerts/posting_alerts.py
```

Run the XML feed timestamp checker:
```bash
python3 xml.py
```

---

## 5. GitHub Actions Secrets Configuration

If you run this repository via GitHub Actions, add these repository secrets in **Settings > Secrets and variables > Actions**:

| Secret Name | Description |
| :--- | :--- |
| `LOCAL_MONGO_URI` | Production MongoDB connection string |
| `MONGO_URI` | MongoDB connection string for XML feed tracking |
| `TELEGRAM_BOT_TOKEN` | Telegram Bot token for sending alerts |
