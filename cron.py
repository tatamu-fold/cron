#!/usr/bin/env python3
"""Cron dispatcher running inside GitHub Actions (standard library only).

Reads cron.tab (UTC), triggers workflows via workflow_dispatch until the next
time its own cron.tab line matches, then triggers itself and exits.

    python cron.py          # run
    python cron.py --check  # validate cron.tab, show next run times
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

API = "https://api.github.com"
CRONTAB = os.getenv("CRONTAB", "cron.tab")
REPO = os.getenv("GITHUB_REPOSITORY", "me/cron")          # owner/repo
OWNER = REPO.split("/")[0]
# e.g. me/cron/.github/workflows/cron.yml@refs/heads/main
SELF_FILE = os.getenv("GITHUB_WORKFLOW_REF", "x/cron.yml@x").split("@")[0].split("/")[-1]
SELF_REF = os.getenv("GITHUB_REF_NAME", "main")
MAX_CATCH_UP = timedelta(minutes=30)
MAX_WINDOW = timedelta(hours=5, minutes=30)   # hosted jobs are killed at 6h
MINUTE = timedelta(minutes=1)


def log(msg):
    print(f"{datetime.now(timezone.utc):%F %T}Z {msg}", flush=True)


# ---------- cron parsing ----------

def parse_field(text, low, high):
    values = set()
    for part in text.split(","):
        rng, slash, step = part.partition("/")
        step = int(step) if slash else 1
        if rng == "*":
            start, end = low, high
        elif "-" in rng:
            start, end = map(int, rng.split("-"))
        else:
            start = int(rng)
            end = high if slash else start
        if step < 1 or not low <= start <= end <= high:
            raise ValueError(f"bad cron field: {text!r}")
        values.update(range(start, end + 1, step))
    return values


class Job:
    def __init__(self, line):
        parts = line.split()
        if len(parts) != 6:
            raise ValueError("expected 5 cron fields + target")
        self.minute = parse_field(parts[0], 0, 59)
        self.hour = parse_field(parts[1], 0, 23)
        self.day = parse_field(parts[2], 1, 31)
        self.month = parse_field(parts[3], 1, 12)
        self.weekday = {d % 7 for d in parse_field(parts[4], 0, 7)}  # 0 and 7 = Sunday
        self.either_day = not parts[2].startswith("*") and not parts[4].startswith("*")

        target, _, self.ref = parts[5].partition("@")
        path = target.split("/")
        if len(path) == 2:                 # repo/workflow.yml
            path.insert(0, OWNER)
        if len(path) != 3 or not all(path):
            raise ValueError("target must be [owner/]repo/workflow.yml[@ref]")
        self.repo = f"{path[0]}/{path[1]}"
        self.workflow = path[2]
        self.name = f"{self.repo}/{self.workflow}"
        self.is_self = self.repo.lower() == REPO.lower() and self.workflow == SELF_FILE

    def matches(self, t):
        if t.minute not in self.minute or t.hour not in self.hour or t.month not in self.month:
            return False
        dom = t.day in self.day
        dow = t.isoweekday() % 7 in self.weekday
        return (dom or dow) if self.either_day else (dom and dow)

    def next_after(self, t, limit=timedelta(days=366)):
        probe, stop = t + MINUTE, t + limit
        while probe <= stop:
            if self.matches(probe):
                return probe
            probe += MINUTE
        return None


def load_jobs():
    jobs, errors = [], []
    with open(CRONTAB, encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                jobs.append(Job(line))
            except ValueError as e:
                errors.append(f"cron.tab line {number}: {e} -> {line}")
    return jobs, errors


# ---------- HTTP ----------

def github(method, path, body=None):
    req = urllib.request.Request(
        API + path,
        method=method,
        data=json.dumps(body).encode() if body else None,
        headers={
            "Authorization": f"Bearer {os.environ['DISPATCH_TOKEN']}",
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "User-Agent": "cron-cron",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as res:
        raw = res.read()
        return json.loads(raw) if raw else {}


def notify(text):
    token, chat = os.getenv("TG_BOT_TOKEN"), os.getenv("TG_CHAT_ID")
    if not token or not chat:
        log("Telegram not configured, alert skipped")
        return
    data = {"chat_id": chat, "text": text[:4000]}
    if os.getenv("TG_THREAD_ID"):
        data["message_thread_id"] = os.environ["TG_THREAD_ID"]
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        urllib.request.urlopen(url, urllib.parse.urlencode(data).encode(), timeout=30).close()
    except Exception as e:  # an alert failure must never stop the cron
        log(f"Telegram failed: {type(e).__name__}")   # don't print URL (has token)


def dispatch(job, inputs=None, attempts=3):
    """Start a workflow. Returns True/False, never raises."""
    error = ""
    for attempt in range(1, attempts + 1):
        try:
            ref = job.ref or github("GET", f"/repos/{job.repo}")["default_branch"]
            body = {"ref": ref}
            if inputs:
                body["inputs"] = inputs
            workflow = urllib.parse.quote(job.workflow)
            github("POST", f"/repos/{job.repo}/actions/workflows/{workflow}/dispatches", body)
            log(f"triggered {job.name}@{ref}")
            return True
        except urllib.error.HTTPError as e:
            error = f"HTTP {e.code}: {e.read().decode(errors='replace')[:300]}"
            if e.code < 500 and e.code != 429:
                break                       # config error, retrying won't help
        except Exception as e:
            error = f"{type(e).__name__}: {e}"
        log(f"attempt {attempt} for {job.name} failed: {error}")
        if attempt < attempts:
            time.sleep(10 * attempt)
    log(f"FAILED {job.name}: {error}")
    notify(f"❌ Could not trigger {job.name}\n{error}\n"
           f"{datetime.now(timezone.utc):%F %H:%M} UTC")
    return False


# ---------- main loop ----------

def floor_minute(t):
    return t.replace(second=0, microsecond=0)


def start_time(now):
    """Resume from the handoff time so boundary-minute jobs aren't lost."""
    since = os.getenv("SINCE", "").strip()
    if since:
        try:
            t = datetime.fromisoformat(since.replace("Z", "+00:00"))
            if t.tzinfo is None:
                t = t.replace(tzinfo=timezone.utc)
            return max(floor_minute(t.astimezone(timezone.utc)), floor_minute(now - MAX_CATCH_UP))
        except ValueError:
            log(f"ignoring bad SINCE value: {since!r}")
    return floor_minute(now)


def sleep_until(t):
    while (left := (t - datetime.now(timezone.utc)).total_seconds()) > 0:
        time.sleep(min(left, 30))


def main():
    jobs, errors = load_jobs()
    selves = [j for j in jobs if j.is_self]
    others = [j for j in jobs if not j.is_self]
    now = datetime.now(timezone.utc)

    if "--check" in sys.argv:
        for e in errors:
            print("ERROR", e)
        for j in jobs:
            print(f"{j.name:45} next: {j.next_after(floor_minute(now))}"
                  f"{'  (self)' if j.is_self else ''}")
        return 1 if errors or not selves else 0

    for e in errors:
        log(e)
        notify(f"⚠️ {e}")
    if not selves:
        notify(f"🛑 cron stopped: cron.tab has no line for {REPO}/{SELF_FILE}")
        return 1

    tick = start_time(now)
    ends = [t for j in selves if (t := j.next_after(tick))]
    end = min(ends) if ends else tick + MAX_WINDOW
    end = min(end, floor_minute(now) + MAX_WINDOW)
    log(f"window {tick:%F %H:%M} -> {end:%F %H:%M} UTC, {len(others)} jobs")

    with ThreadPoolExecutor(max_workers=8) as pool:   # slow retries don't block ticks
        while tick < end:
            sleep_until(tick)
            for job in others:
                if job.matches(tick):
                    pool.submit(dispatch, job)
            tick += MINUTE
        sleep_until(end)

    # hand off to the next run; it starts once this one exits (concurrency group)
    me = selves[0]
    me.ref = me.ref or SELF_REF
    return 0 if dispatch(me, {"since": end.isoformat()}, attempts=5) else 1


if __name__ == "__main__":
    sys.exit(main())
