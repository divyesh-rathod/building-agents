# Gmail to Calendar Sync Agent (LangGraph)

A local-first LangGraph agent that reads Gmail for meeting/interview emails and syncs them to Google Calendar. Timezone: America/Montreal. Uses Gemini (billing enabled) for relative time resolution ("next week same day 5pm", etc.). Rate-limited to avoid 429.

## Step-by-Step Setup

### 1. Enable Gemini API

1. Go to [Google Cloud Console](https://console.cloud.google.com/)
2. Create or select a project
3. Enable **Generative Language API** (Gemini API)
4. Create an API key: **APIs & Services** → **Credentials** → **Create Credentials** → **API key**
5. (Optional) Enable billing for higher quotas

### 2. Set environment variables (Git Bash)

```bash
export GEMINI_API_KEY="your-gemini-api-key"
export TIMEZONE="America/Montreal"
export GMAIL_NEWER_THAN_DAYS=30
export CAL_WINDOW_PAST_DAYS=10
export CAL_WINDOW_FUTURE_DAYS=365
export BATCH_SIZE=5
export MAX_LLM_CALLS=10
# Optional: override full Gmail query
# export GMAIL_QUERY='newer_than:30d (filename:ics OR "text/calendar" OR "meet.google.com" OR "zoom.us" OR "teams.microsoft.com")'
```

### 3. Install dependencies

```bash
python -m pip install -r requirements.txt
```

### 4. Verify Gemini access

```bash
python -c "import os; from langchain_google_genai import ChatGoogleGenerativeAI; llm=ChatGoogleGenerativeAI(model='gemini-2.0-flash', temperature=0, api_key=os.environ['GEMINI_API_KEY']); print(llm.invoke('ping').content[:50])"
```

Expected: `ping` or similar short response.

### 5. Enable Gmail + Calendar APIs

1. Enable **Gmail API** and **Google Calendar API** in the same project
2. Create OAuth 2.0 Desktop credentials; download as `credentials.json`

### 6. Run

**Quick run (Windows Git Bash):**

```bash
export TIMEZONE="America/Montreal"
export GMAIL_NEWER_THAN_DAYS=30
export CAL_WINDOW_PAST_DAYS=10
export CAL_WINDOW_FUTURE_DAYS=365
export BATCH_SIZE=5
export MAX_LLM_CALLS=10
python main.py --once
```

```bash
# Daemon (poll every 120 seconds)
python main.py --daemon --interval 120

# Dry-run (log decisions, no calendar inserts)
python main.py --once --dry-run
```

## Debug commands

```bash
python main.py --print-candidates
python main.py --show-db
python main.py --unprocess <message_id>
python main.py --clear-db --force
```

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GEMINI_API_KEY` | (required) | API key for Gemini |
| `GEMINI_MODEL` | gemini-2.0-flash | Model name |
| `TIMEZONE` | America/Montreal | Timezone for calendar window and events |
| `CAL_WINDOW_PAST_DAYS` | 10 | Calendar window: time_min = now − N days |
| `CAL_WINDOW_FUTURE_DAYS` | 365 | Calendar window: time_max = now + N days |
| `GMAIL_NEWER_THAN_DAYS` | 30 | Gmail query: `newer_than:Nd` (no upper bound) |
| `GMAIL_QUERY` | built from above | Override full Gmail search query |
| `BATCH_SIZE` | 5 | Process emails in batches of N |
| `MAX_LLM_CALLS` / `MAX_LLM_CALLS_PER_RUN` | 3 | Max Gemini calls per run |
| `LLM_MIN_INTERVAL_MS` | 350 | Min interval between Gemini calls (ms); 429 uses exponential backoff |

## CLI options

| Option | Description |
|--------|-------------|
| `--once` | Run one sync cycle |
| `--daemon --interval N` | Poll every N seconds |
| `--show-db` | Print SQLite tables summary |
| `--print-candidates` | Print Gmail message IDs |
| `--unprocess <id>` | Remove from processed; allow reprocessing |
| `--clear-db --force` | Clear processed_messages, message_event_map, runs |
| `--delete-event <id>` | Delete one calendar event |
| `--delete-all-events-in-db` | Delete all mapped events from calendar |
| `--max-llm-calls N` | Override max Gemini calls per run |
| `--dry-run` | Don't insert/update calendar; log decisions only |

## 429 handling

- On Gemini 429: exponential backoff (2^attempt s, max 3 retries), then defer message (not marked processed)
- Run-level cap: `MAX_LLM_CALLS` / `MAX_LLM_CALLS_PER_RUN`; when hit, remaining messages use regex/dateparser only
- Sleep `LLM_MIN_INTERVAL_MS` between Gemini calls
