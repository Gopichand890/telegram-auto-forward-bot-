"""Small pure helpers for the Telegram auto-forwarder bot.

Kept separate from bot.py so they can be tested without Telegram.
"""

import json
import os
import re
import tempfile

USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{3,31}$")


def clamp_speed(value, default=10):
    """Posts per minute, kept in a 1..30 range."""
    try:
        speed = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(30, speed))


def interval_seconds(posts_per_minute):
    return 60.0 / clamp_speed(posts_per_minute)


def parse_chat_input(text):
    """Parse what the user typed for a source/destination chat.

    Returns a dict like {"kind": "username", "ref": "mychannel",
    "message_id": 123 or None} or {"kind": "id", "ref": -100123...},
    or None if it does not look like a chat reference.

    Accepted:
      @mychannel
      mychannel
      https://t.me/mychannel
      https://t.me/mychannel/123        (message link, id kept)
      https://t.me/c/1234567890/55      (private channel/group link)
      -1001234567890                    (numeric chat id)
    Invite links (t.me/+xxxx) are returned as kind="invite" with the
    invite hash, so the caller can check whether the user has already
    joined that private channel/group.
    """
    if not text:
        return None
    value = text.strip().strip("<>").strip()
    if not value:
        return None

    # Numeric chat id, e.g. -1001234567890
    if re.fullmatch(r"-?\d{5,}", value):
        return {"kind": "id", "ref": int(value), "message_id": None}

    # @username
    if value.startswith("@") and USERNAME_RE.match(value[1:]):
        return {"kind": "username", "ref": value[1:], "message_id": None}

    # Links
    link = re.sub(r"^https?://", "", value, flags=re.IGNORECASE)
    link = re.sub(r"^(t\.me|telegram\.me)/", "", link, flags=re.IGNORECASE)
    if link != value or "/" in value:
        parts = [p for p in link.split("/") if p != ""]
        if not parts:
            return None
        if parts[0].startswith("+") and len(parts[0]) > 1:
            return {"kind": "invite", "ref": parts[0][1:], "message_id": None}
        if parts[0] == "joinchat" and len(parts) >= 2:
            return {"kind": "invite", "ref": parts[1], "message_id": None}
        if parts[0] == "c" and len(parts) >= 2 and parts[1].isdigit():
            message_id = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else None
            return {
                "kind": "id",
                "ref": int("-100" + parts[1]),
                "message_id": message_id,
            }
        if USERNAME_RE.match(parts[0]):
            message_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
            return {"kind": "username", "ref": parts[0], "message_id": message_id}
        return None

    # Bare username
    if USERNAME_RE.match(value):
        return {"kind": "username", "ref": value, "message_id": None}
    return None


def load_state(path):
    """Load saved jobs/settings; return a fresh state if none/corrupt."""
    default = {"speed": 10, "next_job_id": 1, "jobs": []}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
            return default
        data.setdefault("speed", 10)
        data.setdefault("next_job_id", 1)
        data["speed"] = clamp_speed(data["speed"])
        return data
    except (OSError, ValueError):
        return default


def save_state(path, state):
    """Write state atomically so a crash mid-write cannot corrupt it."""
    folder = os.path.dirname(os.path.abspath(path))
    os.makedirs(folder, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=folder, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def new_job(job_id, source, destination):
    """source/destination: dicts with peer/title/username from bot.py."""
    return {
        "id": job_id,
        "source": source,
        "destination": destination,
        "mode": "copy",          # copy = no "Forwarded from" tag
        "filter": "photos_videos",  # photos_videos | all | media | text
        "captions": False,       # False = strip captions from posts
        "live": False,           # auto-forward new posts
        "status": "idle",        # idle | running_old | paused_old
        "old_checkpoint_id": 0,  # last old-post id already handled
        "old_target_id": 0,      # newest id included in the old-post run
        "live_last_id": 0,       # last new-post id already handled
        "pending_live_ids": [],  # new posts waiting behind an old-post run
        "forwarded": 0,
        "skipped": 0,
        "failed": 0,
        "failed_ids": [],
        "last_error": "",
        "current": "",           # what is being sent right now
        "restricted": False,     # source blocks server-side copy
    }
