"""
Telegram Auto-Forwarder Bot (personal use)

Forward posts from channels/groups you have joined to a channel/group
where your own account can post - including ALL old posts, in order,
at 10 posts per minute (adjustable 1-30).

How it works:
  - The BOT is only your control panel. You talk to it in private chat
    with buttons: Add forwarding, My forwardings, Start/Pause, Status.
  - Your own Telegram user session reads the source (you must already
    be a member) and posts to the destination (you must be able to
    post there - admin for a channel). The bot itself does NOT need
    to be added as admin anywhere.
  - By default only photos and videos are forwarded (no text posts,
    files, audio or stickers) and their captions are removed.
  - Copy mode (default) posts without the "Forwarded from" tag. If the
    source blocks forwarding, the file is downloaded and re-uploaded.
  - Progress is saved after every post, so pausing, stopping or
    restarting never re-sends posts you already forwarded.

Only forward content you own or have permission to repost. Never share
your SESSION_STRING - it is equivalent to being logged in as you.
"""

import asyncio
import hashlib
import json
import os
import shutil
import tempfile
import time

from dotenv import load_dotenv
from telethon import Button, TelegramClient, events, utils
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl import functions as tl_functions
from telethon.tl import types as tl_types
from telethon.tl.functions.bots import SetBotCommandsRequest
from telethon.tl.functions.messages import CheckChatInviteRequest
from telethon.tl.types import (
    Channel,
    Chat,
    ChatInviteAlready,
    InputPeerChannel,
    InputPeerChat,
    InputPeerUser,
    BotCommand,
    BotCommandScopeDefault,
    MessageMediaDocument,
    MessageMediaPhoto,
    User,
)

from helpers import (
    clamp_speed,
    interval_seconds,
    load_state,
    new_job,
    parse_chat_input,
    save_state,
)

load_dotenv()


def env_int(name, default):
    try:
        return int(os.getenv(name, "") or default)
    except ValueError:
        return default


VERSION = "2027-01-01-preview1"
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID = os.getenv("API_ID", "").strip()
API_HASH = os.getenv("API_HASH", "").strip()
SESSION_STRING = os.getenv("SESSION_STRING", "").strip()
OWNER_ID = os.getenv("OWNER_ID", "").strip()
MAX_FILE_MB = env_int("MAX_FILE_MB", 1900)
# If one post makes no download/upload progress for this long, skip it
# and continue with the next post instead of stopping forever.
STALL_SECONDS = max(30, env_int("STALL_SECONDS", 120))
STATE_FILE = os.getenv("STATE_FILE", "").strip() or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "data", "state.json"
)

missing = [
    name
    for name, value in [
        ("BOT_TOKEN", BOT_TOKEN),
        ("API_ID", API_ID),
        ("API_HASH", API_HASH),
        ("SESSION_STRING", SESSION_STRING),
        ("OWNER_ID", OWNER_ID),
    ]
    if not value
]
if missing:
    raise SystemExit(
        "Missing in .env: " + ", ".join(missing)
        + "\nRun START_HERE.bat (Windows) to set up, or see README.md."
    )

API_ID = int(API_ID)
OWNER_ID = int(OWNER_ID)

bot = TelegramClient("bot_session", API_ID, API_HASH)
user = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)

state = load_state(STATE_FILE)
if not state["jobs"] and os.getenv("STATE_JSON", "").strip():
    # First cloud run: import forwarding progress from the computer
    # copy (data/state.json pasted into the STATE_JSON variable) so
    # checkpoints continue instead of restarting and duplicating.
    try:
        imported = json.loads(os.environ["STATE_JSON"])
        if isinstance(imported, dict) and isinstance(
            imported.get("jobs"), list
        ) and imported["jobs"]:
            state = imported
            state.setdefault("speed", 30)
            state.setdefault("next_job_id", 1)
            save_state(STATE_FILE, state)
            print(f"Imported {len(state['jobs'])} forwarding(s) "
                  "from STATE_JSON")
    except ValueError:
        print("STATE_JSON is not valid JSON; starting fresh")
state.setdefault("max_mb", 0)  # 0 = no size limit; else skip bigger files
for _job in state["jobs"]:
    _job.setdefault("captions", False)
    _job["current"] = ""  # clear any stale "sending..." from last run
if "POSTS_PER_MINUTE" in os.environ:
    state["speed"] = clamp_speed(env_int("POSTS_PER_MINUTE", 10))

# job_id -> asyncio.Task for the old-post runner / live worker
old_tasks = {}
live_tasks = {}
# owner conversation state for the guided "Add forwarding" flow
conversation = {}
# job_id -> (chat_id, message_id) of the live progress message
progress_messages = {}


def save():
    save_state(STATE_FILE, state)


def get_job(job_id):
    for job in state["jobs"]:
        if job["id"] == job_id:
            return job
    return None


def is_allowed(sender_id):
    return sender_id == OWNER_ID


# ---------------------------------------------------------------- rate limit
class RateLimiter:
    """Spaces post STARTS 60/speed seconds apart, across ALL
    forwardings combined. Sends themselves may overlap (parallel
    download/upload), so one slow video does not block the rest,
    while the start rate never exceeds the set speed."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_start = 0.0

    async def wait_turn(self, should_stop):
        """Wait for the next slot. Returns False if should_stop() fired."""
        await self.lock.acquire()
        try:
            while True:
                if should_stop():
                    self.lock.release()
                    return False
                wait = self.next_start - time.monotonic()
                if wait <= 0:
                    break
                await asyncio.sleep(min(wait, 0.5))
            start = time.monotonic()
            self.next_start = start + interval_seconds(state["speed"])
            self.lock.release()
            return True
        except BaseException:
            self.lock.release()
            raise

    def done(self):
        if self.lock.locked():
            self.lock.release()


limiter = RateLimiter()


# ---------------------------------------------------------------- peers
def entity_to_peer(entity):
    """Store enough to rebuild an InputPeer after a restart."""
    if isinstance(entity, Channel):
        peer = {"type": "channel", "id": entity.id,
                "access_hash": entity.access_hash}
    elif isinstance(entity, Chat):
        peer = {"type": "chat", "id": entity.id, "access_hash": None}
    elif isinstance(entity, User):
        peer = {"type": "user", "id": entity.id,
                "access_hash": entity.access_hash}
    else:
        peer = {"type": "channel", "id": utils.get_peer_id(entity),
                "access_hash": getattr(entity, "access_hash", None)}
    return {
        "peer": peer,
        "chat_id": utils.get_peer_id(entity),
        "title": utils.get_display_name(entity) or str(entity.id),
        "username": getattr(entity, "username", None),
        "noforwards": bool(getattr(entity, "noforwards", False)),
        "broadcast": bool(getattr(entity, "broadcast", False)),
    }


def peer_to_input(peer):
    if peer["type"] == "channel":
        return InputPeerChannel(peer["id"], peer["access_hash"] or 0)
    if peer["type"] == "chat":
        return InputPeerChat(peer["id"])
    return InputPeerUser(peer["id"], peer["access_hash"] or 0)


async def resolve_chat(text):
    """Resolve user input to (entity, message_id). Raises ValueError
    with a plain-language reason the user can act on."""
    parsed = parse_chat_input(text)
    if parsed is None:
        raise ValueError(
            "That does not look like a channel/group. Send @username, "
            "a t.me link, or the numeric chat ID."
        )
    if parsed["kind"] == "invite":
        # Private channel/group invite link. If the owner has already
        # joined, Telegram tells us which chat it is; if not, we ask
        # them to join first (we never join on their behalf).
        try:
            result = await user(CheckChatInviteRequest(parsed["ref"]))
        except Exception:
            raise ValueError(
                "That invite link did not work. Check the link, or send "
                "me a link to one of that channel/group's posts instead."
            )
        if isinstance(result, ChatInviteAlready):
            return result.chat, None
        raise ValueError(
            "You have not joined that channel/group yet. Open the "
            "invite link, join it with your own account, then send "
            "the same link to me again."
        )
    try:
        entity = await user.get_entity(parsed["ref"])
    except Exception:
        # Private chats may need the dialog list loaded first.
        try:
            await user.get_dialogs()
            entity = await user.get_entity(parsed["ref"])
        except Exception:
            raise ValueError(
                "I could not find that chat. Check the @username/link, "
                "and make sure your own account has joined it."
            )
    if isinstance(entity, User):
        raise ValueError("That is a person, not a channel/group.")
    return entity, parsed["message_id"]


async def check_can_read(entity):
    try:
        await user.get_messages(entity, limit=1)
    except Exception:
        raise ValueError(
            "Your account cannot read that chat. Join it first, then try again."
        )


async def check_can_post(entity):
    """Best-effort check that the owner's account can post there."""
    me = await user.get_me()
    try:
        perms = await user.get_permissions(entity, me.id)
    except Exception:
        return  # cannot tell; the first real post will show it
    if getattr(entity, "broadcast", False):
        if not (perms.is_creator or perms.is_admin):
            raise ValueError(
                "Your account is not an admin of that destination channel, "
                "so it cannot post there. Make your account an admin "
                "(the bot does not need to be admin), then try again."
            )
    elif getattr(perms, "is_banned", False):
        raise ValueError(
            "Your account is banned/restricted in that destination group, "
            "so it cannot post there."
        )


# ---------------------------------------------------------------- sending
def is_service(message):
    return message is None or getattr(message, "action", None) is not None


FILTER_LABELS = {
    "photos_videos": "photos+videos only",
    "all": "all posts",
    "media": "media only",
    "text": "text only",
}


def is_photo_or_video(message):
    # Animated stickers and GIFs are video documents in Telegram, so
    # message.video is set for them too; exclude them explicitly.
    if getattr(message, "sticker", None) or getattr(message, "gif", None):
        return False
    return bool(
        getattr(message, "photo", None)
        or getattr(message, "video", None)
        or getattr(message, "video_note", None)
    )


def eligible_messages(job, messages):
    """For photos+videos mode, keep only the photo/video items of a
    post/album; text, files, audio, stickers and GIFs are dropped."""
    if job.get("filter") == "photos_videos":
        return [m for m in messages if is_photo_or_video(m)]
    return messages


def passes_filter(job, messages):
    if job["filter"] == "all":
        return True
    if job["filter"] == "photos_videos":
        return any(is_photo_or_video(m) for m in messages)
    has_media = any(m.media for m in messages)
    if job["filter"] == "media":
        return has_media
    return not has_media  # text only


def caption_of(messages):
    for m in messages:
        if (m.text or "").strip():
            return m.text[:1024], m.entities
    return None, None


class StalledPostError(TimeoutError):
    """One post made no progress for too long; skip it and continue."""


def new_progress():
    return {"last": time.monotonic(), "bytes": 0}


def progress_callback(progress):
    def callback(current, total):
        if current > progress["bytes"]:
            progress["bytes"] = current
            progress["last"] = time.monotonic()
            job = progress.get("job")
            if not progress.get("started_at"):
                progress["started_at"] = time.monotonic()
            if job is not None and time.monotonic() - progress.get(
                "shown_at", 0
            ) > 5:
                progress["shown_at"] = time.monotonic()
                phase = progress.get("phase", "sending")
                done_mb = current / (1024 * 1024)
                total_mb = (total or 0) / (1024 * 1024)
                job["current"] = (
                    f"{phase} message {progress.get('message_id', '')}: "
                    f"{done_mb:.0f}"
                    + (f"/{total_mb:.0f}" if total_mb >= 1 else "")
                    + " MB"
                    + speed_suffix(progress)
                )
    return callback


async def run_with_stall_timeout(coro, progress, stall_seconds=None):
    """Run coro; cancel it if progress stops for stall_seconds.

    A big video that is steadily downloading/uploading is left alone
    however long it takes - only a truly stuck post is cancelled.
    """
    stall = stall_seconds or STALL_SECONDS
    progress["last"] = time.monotonic()
    progress["bytes"] = 0
    task = asyncio.ensure_future(coro)
    try:
        while not task.done():
            done, _ = await asyncio.wait({task}, timeout=5)
            if done:
                break
            if time.monotonic() - progress["last"] > stall:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                raise StalledPostError(
                    f"no progress for {stall}s - post skipped so "
                    "forwarding can continue"
                )
        return task.result()
    except asyncio.CancelledError:
        task.cancel()
        raise


DOWNLOAD_SEGMENTS = max(1, env_int("DOWNLOAD_SEGMENTS", 8))
DOWNLOAD_CHUNK = 512 * 1024
PARALLEL_POSTS = max(1, env_int("PARALLEL_POSTS", 3))


def speed_suffix(progress):
    started = progress.get("started_at")
    if not started:
        return ""
    elapsed = time.monotonic() - started
    if elapsed < 2 or progress["bytes"] <= 0:
        return ""
    mbps = progress["bytes"] / (1024 * 1024) / elapsed
    return f" at {mbps:.1f} MB/s"


def note_downloaded(progress, amount, total):
    if not progress.get("started_at"):
        progress["started_at"] = time.monotonic()
    progress["bytes"] += amount
    progress["last"] = time.monotonic()
    job = progress.get("job")
    if job is not None and time.monotonic() - progress.get(
        "shown_at", 0
    ) > 5:
        progress["shown_at"] = time.monotonic()
        done_mb = progress["bytes"] / (1024 * 1024)
        total_mb = (total or 0) / (1024 * 1024)
        job["current"] = (
            f"downloading message {progress.get('message_id', '')}: "
            f"{done_mb:.0f}"
            + (f"/{total_mb:.0f}" if total_mb >= 1 else "")
            + " MB (fast parallel download)"
            + speed_suffix(progress)
        )


async def download_segmented(message, path, size, progress):
    """Download one large file as parallel segments: much faster
    than a single stream on most connections."""
    segments = DOWNLOAD_SEGMENTS
    align = 1024 * 1024
    seg_size = max(align, (size // segments // align) * align)
    ranges = []
    offset = 0
    while offset < size:
        ranges.append((offset, min(seg_size, size - offset)))
        offset += seg_size
    with open(path, "wb") as fh:
        fh.truncate(size)

    async def fetch(off, length):
        written = 0
        with open(path, "r+b") as fh:
            fh.seek(off)
            async for chunk in user.iter_download(
                message.media,
                offset=off,
                limit=length,
                chunk_size=DOWNLOAD_CHUNK,
            ):
                fh.write(chunk)
                written += len(chunk)
                note_downloaded(progress, len(chunk), size)
        if written != length:
            raise IOError(
                f"segment at {off}: got {written} of {length} bytes"
            )

    await asyncio.gather(*(fetch(off, length) for off, length in ranges))
    if os.path.getsize(path) != size:
        raise IOError("downloaded size does not match the original")


async def download_message(message, folder, progress=None):
    name = getattr(getattr(message, "file", None), "name", None)
    if name:
        filename = os.path.basename(name)
    else:
        ext = getattr(getattr(message, "file", None), "ext", None) or ".bin"
        filename = f"telegram_{message.id}{ext}"
    path = os.path.join(folder, filename)
    progress = progress or new_progress()
    size = getattr(getattr(message, "file", None), "size", None)
    if (
        DOWNLOAD_SEGMENTS > 1
        and isinstance(message.media, MessageMediaDocument)
        and size
        and size >= 5 * 1024 * 1024
    ):
        try:
            await run_with_stall_timeout(
                download_segmented(message, path, size, progress),
                progress,
            )
            return path
        except (asyncio.CancelledError, StalledPostError, FloodWaitError):
            raise
        except Exception:
            # Segmented path failed: fall back to one stream.
            progress["bytes"] = 0
    await run_with_stall_timeout(
        user.download_media(
            message, file=path,
            progress_callback=progress_callback(progress),
        ),
        progress,
    )
    return path


def original_attributes(message):
    """Keep the source video/audio metadata (duration, width, height)
    when re-uploading. Without this Telethon sends duration=0, 1x1,
    which shows as a blank preview with 0:00 in Telegram."""
    doc = getattr(getattr(message, "media", None), "document", None)
    attrs = list(getattr(doc, "attributes", None) or [])
    for attr in attrs:
        if isinstance(attr, tl_types.DocumentAttributeVideo):
            attr.supports_streaming = True
    return attrs or None


async def download_thumbnail(message, folder):
    """Download the source post's own preview image, if it has one."""
    doc = getattr(getattr(message, "media", None), "document", None)
    if not doc or not getattr(doc, "thumbs", None):
        return None
    path = os.path.join(folder, f"thumb_{message.id}.jpg")
    try:
        result = await user.download_media(message, file=path, thumb=-1)
    except Exception:
        return None
    if result and os.path.isfile(path) and 0 < os.path.getsize(path) <= 200_000:
        return path
    return None


async def send_album_preserving(dest, messages, paths, thumbs,
                                caption, entities, progress):
    """Send an album keeping each video's duration/size/preview.
    Telethon's built-in album sender drops attributes and thumbs,
    so build the multi-media request ourselves."""
    media = []
    for index, (message, path, thumb) in enumerate(
            zip(messages, paths, thumbs)):
        force_doc = (
            isinstance(message.media, MessageMediaDocument)
            and not (message.video or message.audio or message.voice
                     or message.gif or message.sticker)
        )
        _handle, uploaded, _is_image = await user._file_to_media(
            path,
            force_document=force_doc,
            attributes=original_attributes(message),
            thumb=thumb,
            supports_streaming=bool(message.video),
            progress_callback=progress_callback(progress),
        )
        result = await user(tl_functions.messages.UploadMediaRequest(
            dest, media=uploaded))
        if getattr(result, "photo", None) is not None:
            fm = utils.get_input_media(result.photo)
        else:
            fm = utils.get_input_media(
                result.document,
                supports_streaming=bool(message.video))
        media.append(tl_types.InputSingleMedia(
            fm,
            message=caption if index == 0 else "",
            entities=entities if index == 0 else None,
        ))
    await user(tl_functions.messages.SendMultiMediaRequest(
        dest, multi_media=media))


async def send_manual(job, messages, strip_caption=False):
    """Download + re-upload. Used when the source blocks forwarding,
    and to remove captions (a native copy/forward keeps them)."""
    dest = peer_to_input(job["destination"]["peer"])
    if strip_caption:
        caption, entities = None, None
    else:
        caption, entities = caption_of(messages)

    if len(messages) == 1 and not messages[0].media:
        text = messages[0].text or ""
        if not text.strip():
            raise ValueError("empty message")
        await user.send_message(
            dest, text, formatting_entities=messages[0].entities,
            link_preview=True,
        )
        return

    for m in messages:
        size = getattr(getattr(m, "file", None), "size", None)
        if size and size > MAX_FILE_MB * 1024 * 1024:
            raise ValueError(
                f"file is {size // (1024 * 1024)} MB, over the "
                f"{MAX_FILE_MB} MB limit"
            )
        if not isinstance(m.media, (MessageMediaPhoto, MessageMediaDocument)):
            raise ValueError("this post type cannot be copied manually")

    tmpdir = tempfile.mkdtemp(prefix="tg_forward_")
    try:
        progress = new_progress()
        progress.update(job=job, phase="downloading",
                        message_id=messages[0].id)
        paths = list(await asyncio.gather(*(
            download_message(m, tmpdir, progress) for m in messages
        )))
        thumbs = list(await asyncio.gather(*(
            download_thumbnail(m, tmpdir) for m in messages
        )))
        progress.update(
            phase="uploading", bytes=0, started_at=None,
            last=time.monotonic(), shown_at=0,
        )
        first = messages[0]
        force_doc = any(
            isinstance(m.media, MessageMediaDocument)
            and not (m.video or m.audio or m.voice or m.gif or m.sticker)
            for m in messages
        )
        if len(paths) > 1:
            await run_with_stall_timeout(
                send_album_preserving(
                    dest, messages, paths, thumbs,
                    caption, entities, progress),
                progress,
            )
        else:
            await run_with_stall_timeout(
                user.send_file(
                    dest,
                    paths[0],
                    caption=caption,
                    formatting_entities=entities,
                    force_document=force_doc,
                    attributes=original_attributes(first),
                    thumb=thumbs[0],
                    supports_streaming=bool(first.video),
                    voice_note=bool(first.voice),
                    video_note=bool(first.video_note),
                    part_size_kb=512,
                    progress_callback=progress_callback(progress),
                ),
                progress,
            )
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


async def send_captionless(job, messages):
    """Send photo/video posts with NO caption and no forwarded tag."""
    dest = peer_to_input(job["destination"]["peer"])
    if len(messages) == 1 and not messages[0].media:
        await send_manual(job, messages, strip_caption=True)
        return
    if job.get("restricted"):
        # Known restricted source: go straight to download+upload,
        # no wasted failed copy attempt on every post.
        await send_manual(job, messages, strip_caption=True)
        return
    media = [m.media for m in messages]
    progress = new_progress()
    progress.update(job=job, phase="sending", message_id=messages[0].id)
    try:
        await run_with_stall_timeout(
            user.send_file(
                dest,
                media if len(media) > 1 else media[0],
                caption=None,
                force_document=False,
                supports_streaming=any(
                    getattr(m, "video", None) for m in messages
                ),
                video_note=bool(getattr(messages[0], "video_note", None))
                if len(messages) == 1 else False,
                progress_callback=progress_callback(progress),
            ),
            progress,
        )
    except FloodWaitError:
        raise
    except Exception:
        # Restricted source (or a stalled server-side copy):
        # remember it, then download and re-upload without caption.
        job["restricted"] = True
        save()
        await send_manual(job, messages, strip_caption=True)


async def send_once(job, messages):
    if not job.get("captions", False):
        await send_captionless(job, messages)
        return
    dest = peer_to_input(job["destination"]["peer"])
    source = peer_to_input(job["source"]["peer"])
    if job["mode"] == "forward":
        await run_with_stall_timeout(
            user.forward_messages(dest, messages, from_peer=source),
            new_progress(),
        )
        return
    if job.get("restricted"):
        await send_manual(job, messages)
        return
    # Copy mode: server-side copy without the "Forwarded from" tag.
    try:
        await run_with_stall_timeout(
            user.forward_messages(
                dest, messages, from_peer=source, drop_author=True
            ),
            new_progress(),
        )
    except FloodWaitError:
        raise
    except Exception:
        # Restricted channel/group, or a post type that cannot be
        # copied server-side: remember it and download instead.
        job["restricted"] = True
        save()
        await send_manual(job, messages)


def duplicate_keys(messages):
    """Fingerprint each post so the same photo/video/text is not
    sent twice to the same destination, even from different sources."""
    keys = []
    for m in messages:
        media = getattr(m, "media", None)
        photo = getattr(media, "photo", None)
        doc = getattr(media, "document", None)
        if photo is not None and getattr(photo, "id", None):
            keys.append(f"photo:{photo.id}")
        elif doc is not None and getattr(doc, "id", None):
            keys.append(f"doc:{doc.id}:{getattr(doc, 'size', 0)}")
        elif (m.text or "").strip():
            norm = " ".join((m.text or "").lower().split())
            keys.append("text:" + hashlib.sha1(norm.encode()).hexdigest())
    return keys


def seen_for(job):
    seen = state.setdefault("seen_media", {})
    return seen.setdefault(str(job["destination"]["chat_id"]), [])



async def send_post(job, messages, should_stop):
    """Send one post (or album) at the set rate, with retries.

    Returns "sent", "skipped", "failed" or "stopped".
    """
    messages = [m for m in messages if not is_service(m)]
    messages = eligible_messages(job, messages)
    if not messages or not passes_filter(job, messages):
        return "skipped"
    if len(messages) == 1 and not messages[0].media \
            and not (messages[0].text or "").strip():
        return "skipped"
    max_mb = state.get("max_mb", 0)
    if max_mb:
        for m in messages:
            size = getattr(getattr(m, "file", None), "size", None)
            if size and size > max_mb * 1024 * 1024:
                job["last_error"] = (
                    f"Skipped message {m.id}: {size // (1024 * 1024)} MB "
                    f"is over your {max_mb} MB limit (/maxsize 0 = off)"
                )
                save()
                return "skipped"

    dup_keys = duplicate_keys(messages)
    if state.get("skip_duplicates", True) and dup_keys:
        seen = seen_for(job)
        if all(k in seen for k in dup_keys):
            job["last_error"] = (
                f"Skipped duplicate message {messages[0].id}: "
                "already in the destination (/duplicates off = allow)")
            save()
            return "skipped"
    job["current"] = f"waiting to send message {messages[0].id}"
    if not await limiter.wait_turn(should_stop):
        job["current"] = ""
        return "stopped"
    total_mb = sum(
        getattr(getattr(m, "file", None), "size", 0) or 0 for m in messages
    ) / (1024 * 1024)
    kind = "album" if len(messages) > 1 else (
        "video" if getattr(messages[0], "video", None) else "photo"
    )
    job["current"] = (
        f"sending {kind} message {messages[0].id}"
        + (f" ({total_mb:.0f} MB)" if total_mb >= 1 else "")
    )
    save()
    try:
        attempt = 0
        while True:
            if should_stop():
                return "stopped"
            try:
                await send_once(job, messages)
                if dup_keys:
                    seen = seen_for(job)
                    for k in dup_keys:
                        if k not in seen:
                            seen.append(k)
                    del seen[:-30000]
                    save()
                return "sent"
            except FloodWaitError as exc:
                wait = exc.seconds + 5
                job["last_error"] = (
                    f"Telegram flood limit: waiting {wait}s, then continuing."
                )
                job["current"] = (
                    f"flood limit - waiting {wait}s before message "
                    f"{messages[0].id}"
                )
                save()
                if wait > 30:
                    await notify(
                        f"⏳ Telegram asked me to slow down on "
                        f"“{job['source']['title']}” → "
                        f"“{job['destination']['title']}”. "
                        f"Waiting {wait} seconds, then I continue automatically."
                    )
                await asyncio.sleep(wait)
            except StalledPostError as exc:
                job["last_error"] = (
                    f"Skipped stuck message {messages[0].id}: {exc}"
                )
                save()
                await notify(
                    f"⏭️ One post in “{job['source']['title']}” was stuck "
                    f"(message {messages[0].id}), so I skipped it and "
                    "continued forwarding the next posts."
                )
                return "failed"
            except ValueError as exc:
                # Unsupported post type / file too large: retrying will
                # not help, skip it straight away.
                job["last_error"] = f"{type(exc).__name__}: {exc}"
                save()
                return "failed"
            except Exception as exc:
                attempt += 1
                job["last_error"] = f"{type(exc).__name__}: {exc}"
                if attempt >= 3:
                    return "failed"
                await asyncio.sleep(5 * attempt)
    finally:
        job["current"] = ""
        save()


async def notify(text, buttons=None):
    try:
        return await bot.send_message(OWNER_ID, text, buttons=buttons)
    except Exception:
        return None


# ---------------------------------------------------------------- runners
def job_summary(job):
    src = job["source"]["title"]
    dst = job["destination"]["title"]
    status = {
        "idle": "idle",
        "running_old": "forwarding old posts ▶️",
        "paused_old": "paused ⏸",
    }.get(job["status"], job["status"])
    live = "on" if job["live"] else "off"
    mode = "copy (no tag)" if job["mode"] == "copy" else "forward (with tag)"
    lines = [
        f"#{job['id']}  {src}  →  {dst}",
        f"Status: {status}   New posts auto-forward: {live}",
        f"Mode: {mode}   Filter: "
        f"{FILTER_LABELS.get(job['filter'], job['filter'])}   "
        f"Captions: {'on' if job.get('captions') else 'off (removed)'}",
        f"Forwarded: {job['forwarded']}   Skipped: {job['skipped']}   "
        f"Failed: {job['failed']}",
    ]
    if job["status"] in ("running_old", "paused_old") or job["old_target_id"]:
        lines.append(
            f"Old posts: up to message {job['old_checkpoint_id']} "
            f"of {job['old_target_id']}"
        )
    if job.get("current"):
        lines.append(f"Now: {job['current']}")
    if job["pending_live_ids"]:
        lines.append(
            f"New posts waiting: {len(job['pending_live_ids'])}"
        )
    if job["last_error"]:
        lines.append(f"Last note: {job['last_error']}")
    return "\n".join(lines)


def progress_buttons(job):
    return [[
        Button.inline("⏸ Pause", data=f"pause:{job['id']}".encode()),
        Button.inline("⏹ Stop", data=f"stop:{job['id']}".encode()),
        Button.inline("📋 My forwardings", data=b"list"),
    ]]


async def update_progress(job, heading, force=False):
    text = f"{heading}\n\n{job_summary(job)}\n\nSpeed: {state['speed']} posts/minute"
    existing = progress_messages.get(job["id"])
    if existing and not force:
        try:
            await bot.edit_message(existing[0], existing[1], text,
                                   buttons=progress_buttons(job))
            return
        except Exception:
            pass
    msg = await notify(text, buttons=progress_buttons(job))
    if msg:
        progress_messages[job["id"]] = (msg.chat_id, msg.id)


async def run_old(job):
    """Forward old posts oldest-first up to old_target_id."""
    job["status"] = "running_old"
    save()
    await update_progress(job, "▶️ Forwarding old posts…", force=True)
    source = peer_to_input(job["source"]["peer"])
    buffer = []
    last_progress = time.monotonic()
    sent_since_progress = 0

    def should_stop():
        # Pause is handled by wait_if_paused(); only Stop/Delete ends
        # the run, so Resume works instantly on the same runner.
        return job["status"] == "idle" or get_job(job["id"]) is None

    async def wait_if_paused():
        announced = False
        while job["status"] == "paused_old" and get_job(job["id"]) is not None:
            if not announced:
                announced = True
                await update_progress(
                    job, "⏸ Paused. Your place is saved.", force=True
                )
            await asyncio.sleep(1)
        if announced and job["status"] == "running_old":
            await update_progress(job, "▶️ Forwarding old posts…", force=True)
        return not should_stop()

    # Up to PARALLEL_POSTS posts download/upload at the same time;
    # results are recorded in order so the checkpoint never jumps
    # ahead of an unfinished post.
    pending = []

    async def record(messages, result):
        nonlocal last_progress, sent_since_progress
        if result == "sent":
            job["forwarded"] += 1
            sent_since_progress += 1
        elif result == "skipped":
            job["skipped"] += 1
        elif result == "failed":
            job["failed"] += 1
            job["failed_ids"] = (job["failed_ids"] + [m.id for m in messages])[-50:]
        if result != "stopped":
            job["old_checkpoint_id"] = max(
                job["old_checkpoint_id"], max(m.id for m in messages)
            )
            job["_read_retries"] = 0
            save()
        if sent_since_progress >= 10 or time.monotonic() - last_progress > 30:
            sent_since_progress = 0
            last_progress = time.monotonic()
            await update_progress(job, "▶️ Forwarding old posts…")
        return result != "stopped"

    async def drain_oldest():
        messages, task = pending.pop(0)
        return await record(messages, await task)

    async def drain_all():
        ok = True
        while pending:
            if not await drain_oldest():
                ok = False
        return ok

    async def flush(messages):
        if not messages:
            return True
        if not await wait_if_paused():
            return False
        pending.append((
            list(messages),
            asyncio.create_task(send_post(job, list(messages), should_stop)),
        ))
        if len(pending) >= PARALLEL_POSTS:
            return await drain_oldest()
        return True

    try:
        iterator = user.iter_messages(
            source,
            reverse=True,
            min_id=job["old_checkpoint_id"],
            max_id=job["old_target_id"] + 1,
        ).__aiter__()
        completed = False
        while True:
            try:
                message = await asyncio.wait_for(
                    iterator.__anext__(), timeout=180
                )
            except StopAsyncIteration:
                completed = True
                break
            except TimeoutError:
                raise ConnectionError(
                    "Telegram stopped responding while reading old posts"
                )
            if not await wait_if_paused():
                break
            if is_service(message):
                if buffer and not await flush(buffer):
                    buffer = []
                    break
                buffer = []
                if not await drain_all():
                    break
                job["old_checkpoint_id"] = max(
                    job["old_checkpoint_id"], message.id
                )
                job["skipped"] += 1
                save()
                continue
            grouped = getattr(message, "grouped_id", None)
            if buffer and (not grouped
                           or grouped != getattr(buffer[0], "grouped_id", None)):
                if not await flush(buffer):
                    buffer = []
                    break
                buffer = []
            buffer.append(message)
            if not grouped:
                if not await flush(buffer):
                    buffer = []
                    break
                buffer = []
        if completed and buffer and not should_stop():
            # Reached the end: flush the last album.
            await flush(buffer)
            buffer = []
        await drain_all()

        if get_job(job["id"]) is None:
            return
        if job["status"] == "paused_old":
            save()
            await update_progress(job, "⏸ Paused. Your place is saved.", force=True)
            return
        if job["status"] != "running_old":
            save()
            await update_progress(
                job, "⏹ Stopped. Your place is saved - resume anytime.",
                force=True,
            )
            return
        job["status"] = "idle"
        job["old_checkpoint_id"] = max(
            job["old_checkpoint_id"], job["old_target_id"]
        )
        save()
        await update_progress(job, "✅ Old posts done!", force=True)
        ensure_live_worker(job)
    except asyncio.CancelledError:
        for _messages, task in pending:
            task.cancel()
        if get_job(job["id"]) is not None and job["status"] == "running_old":
            job["status"] = "paused_old"
            save()
        raise
    except Exception as exc:
        for _messages, task in pending:
            task.cancel()
        job["last_error"] = f"{type(exc).__name__}: {exc}"
        retries = job.get("_read_retries", 0)
        if (
            isinstance(exc, (ConnectionError, TimeoutError, OSError))
            and job["status"] == "running_old"
            and retries < 3
        ):
            job["_read_retries"] = retries + 1
            job["current"] = "reconnecting to Telegram..."
            save()
            await notify(
                f"🔄 Connection problem on forwarding #{job['id']} "
                f"({job['last_error']}). Reconnecting and resuming "
                "from the saved place automatically..."
            )
            try:
                await user.disconnect()
            except Exception:
                pass
            try:
                await user.connect()
            except Exception:
                pass

            async def restart_later():
                await asyncio.sleep(10)
                if get_job(job["id"]) is not None and \
                        job["status"] == "running_old":
                    start_old(job)

            asyncio.create_task(restart_later())
            return
        job["status"] = "paused_old"
        job["current"] = ""
        save()
        await notify(
            f"⚠️ Forwarding #{job['id']} paused because of an error:\n"
            f"{job['last_error']}\n\nYour place is saved. Tap Resume to continue.",
            buttons=[[Button.inline("▶️ Resume",
                                     data=f"resume:{job['id']}".encode())]],
        )
    finally:
        old_tasks.pop(job["id"], None)


def start_old(job):
    if job["id"] in old_tasks and not old_tasks[job["id"]].done():
        # Runner is alive (possibly paused): just flip it back on.
        job["status"] = "running_old"
        save()
        return True
    old_tasks[job["id"]] = asyncio.create_task(run_old(job))
    return True


async def latest_message_id(job):
    source = peer_to_input(job["source"]["peer"])
    messages = await user.get_messages(source, limit=1)
    if not messages:
        return 0
    message = messages[0] if isinstance(messages, list) else messages
    return message.id if message else 0


async def prepare_old(job, kind):
    """kind: all | last100 | continue | restart. Sets checkpoint/target."""
    latest = await latest_message_id(job)
    if kind == "restart":
        job["old_checkpoint_id"] = 0
    elif kind == "last100":
        source = peer_to_input(job["source"]["peer"])
        recent = await user.get_messages(source, limit=100)
        recent = [m for m in (recent if isinstance(recent, list) else [recent]) if m]
        if recent:
            job["old_checkpoint_id"] = max(0, min(m.id for m in recent) - 1)
    elif kind == "all" and job["old_checkpoint_id"] >= latest:
        job["old_checkpoint_id"] = 0
    # "continue" keeps the saved checkpoint as-is.
    job["old_target_id"] = latest
    save()
    return latest


async def run_live(job):
    """Forward queued new posts, in order, once old posts are done."""
    try:
        while get_job(job["id"]) is not None and job["pending_live_ids"]:
            if job["status"] in ("running_old", "paused_old"):
                await asyncio.sleep(2)
                continue
            # Give an album a moment to arrive completely.
            await asyncio.sleep(2)
            ids = sorted(job["pending_live_ids"])
            source = peer_to_input(job["source"]["peer"])
            fetched = await user.get_messages(source, ids=ids[:20])
            if not isinstance(fetched, list):
                fetched = [fetched]
            messages = [m for m in fetched if m]
            if not messages:
                job["pending_live_ids"] = [
                    i for i in job["pending_live_ids"] if i not in ids[:20]
                ]
                save()
                continue
            first_group = getattr(messages[0], "grouped_id", None)
            if first_group:
                batch = [m for m in messages
                         if getattr(m, "grouped_id", None) == first_group]
            else:
                batch = [messages[0]]

            def should_stop():
                return get_job(job["id"]) is None or not job["live"]

            result = await send_post(job, batch, should_stop)
            if result == "stopped":
                return
            batch_ids = {m.id for m in batch}
            job["pending_live_ids"] = [
                i for i in job["pending_live_ids"] if i not in batch_ids
            ]
            job["live_last_id"] = max(job["live_last_id"], max(batch_ids))
            if result == "sent":
                job["forwarded"] += 1
            elif result == "skipped":
                job["skipped"] += 1
            else:
                job["failed"] += 1
                job["failed_ids"] = (job["failed_ids"] + list(batch_ids))[-50:]
            save()
    finally:
        live_tasks.pop(job["id"], None)


def ensure_live_worker(job):
    if job["pending_live_ids"] and job["id"] not in live_tasks:
        live_tasks[job["id"]] = asyncio.create_task(run_live(job))


@user.on(events.NewMessage)
async def on_source_message(event):
    for job in list(state["jobs"]):
        if not job["live"]:
            continue
        if event.chat_id != job["source"]["chat_id"]:
            continue
        message_id = event.message.id
        if message_id <= job["live_last_id"]:
            continue
        if message_id <= job["old_target_id"] and job["status"] != "idle":
            continue  # the old-post run will cover it, in order
        if message_id not in job["pending_live_ids"]:
            job["pending_live_ids"].append(message_id)
            save()
            ensure_live_worker(job)


# ---------------------------------------------------------------- bot UI
HELP = (
    "I forward posts from channels/groups you joined to a channel/group "
    "where your account can post - including old posts, in order.\n\n"
    "Easiest way: tap ➕ Add forwarding and follow the 2 steps.\n\n"
    "Commands:\n"
    "/add @source @destination - quick add\n"
    "/list - my forwardings (start / pause / settings)\n"
    "/status - what is running now\n"
    "/speed 20 - posts per minute (1-30, now {speed})\n"
    "/maxsize 50 - skip files over 50 MB (0 = off)\n"
    "/pauseall - pause all old-post forwarding\n"
    "/resumeall - resume all paused forwarding\n"
    "/newposts on - new posts auto-forward ON for all (off = stop)\n"
    "/stats - total forwarded / skipped / failed\n"
    "/duplicates on - skip same post twice (off = allow)\n"
    "/menu - main menu buttons\n"
    "/cancel - cancel adding a forwarding\n\n"
    "Good to know:\n"
    "• You must have joined the source. For a destination channel, "
    "your account must be an admin there. I (the bot) do not need "
    "to be admin anywhere.\n"
    "• By default I forward ONLY photos and videos - no text posts, "
    "files, audio or stickers - and I remove their captions. Change "
    "this per forwarding in 📋 My forwardings (Filter / Captions).\n"
    "• Copy mode posts without the “Forwarded from” tag. If the source "
    "blocks forwarding, I download and re-upload, which is slower.\n"
    "• Your place is saved after every post. Pause, stop or restart "
    "anytime - I never re-send finished posts.\n"
    "• Only forward content you own or have permission to repost."
)


def main_menu():
    return [
        [Button.inline("➕ Add forwarding", data=b"add")],
        [Button.inline("📋 My forwardings", data=b"list"),
         Button.inline("📊 Status", data=b"status")],
        [Button.inline("⚙️ Speed", data=b"settings"),
         Button.inline("❓ Help", data=b"help")],
    ]


def reply_keyboard():
    """Persistent bottom buttons, like other bots show."""
    return [
        [Button.text("➕ Add forwarding", resize=True, persistent=True)],
        [Button.text("📋 My forwardings", resize=True, persistent=True),
         Button.text("📊 Status", resize=True, persistent=True)],
        [Button.text("📈 Stats", resize=True, persistent=True),
         Button.text("🆕 New posts", resize=True, persistent=True)],
        [Button.text("⏸ Pause all", resize=True, persistent=True),
         Button.text("▶️ Resume all", resize=True, persistent=True)],
        [Button.text("⚙️ Speed", resize=True, persistent=True),
         Button.text("❓ Help", resize=True, persistent=True)],
    ]


def job_buttons(job):
    jid = job["id"]
    rows = []
    if job["status"] == "running_old":
        rows.append([
            Button.inline("⏸ Pause old posts", data=f"pause:{jid}".encode()),
            Button.inline("⏹ Stop", data=f"stop:{jid}".encode()),
        ])
    elif job["status"] == "paused_old":
        rows.append([
            Button.inline("▶️ Resume old posts", data=f"resume:{jid}".encode()),
            Button.inline("⏹ Stop", data=f"stop:{jid}".encode()),
        ])
    else:
        rows.append([
            Button.inline("▶️ Forward old posts", data=f"oldmenu:{jid}".encode()),
        ])
    rows.append([
        Button.inline(
            "🟢 New posts: ON" if job["live"] else "⚪ New posts: OFF",
            data=f"live:{jid}".encode(),
        ),
        Button.inline(
            "Mode: Copy" if job["mode"] == "copy" else "Mode: Forward",
            data=f"mode:{jid}".encode(),
        ),
    ])
    rows.append([
        Button.inline(
            f"Filter: {FILTER_LABELS.get(job['filter'], job['filter'])}",
            data=f"filter:{jid}".encode(),
        ),
        Button.inline(
            "Captions: ON" if job.get("captions") else "Captions: OFF",
            data=f"captions:{jid}".encode(),
        ),
    ])
    rows.append([
        Button.inline("🗑 Delete", data=f"delete:{jid}".encode()),
        Button.inline("⬅️ Back", data=b"list"),
    ])
    return rows


def old_menu_buttons(job):
    jid = job["id"]
    rows = [
        [Button.inline("📚 All old posts (from the beginning)",
                       data=f"oldall:{jid}".encode())],
        [Button.inline("🕐 Last 100 old posts",
                       data=f"old100:{jid}".encode())],
    ]
    if 0 < job["old_checkpoint_id"] < job["old_target_id"]:
        rows.append([Button.inline(
            "▶️ Continue from where I stopped",
            data=f"oldcontinue:{jid}".encode(),
        )])
    rows.append([Button.inline("⬅️ Back", data=f"job:{jid}".encode())])
    return rows


async def show_list(event, edit=True):
    if not state["jobs"]:
        text = ("No forwardings yet.\n\nTap ➕ Add forwarding - it takes "
                "2 steps: source, then destination.")
        buttons = main_menu()
    else:
        text = "\n\n".join(job_summary(j) for j in state["jobs"])
        text += f"\n\nSpeed: {state['speed']} posts/minute"
        buttons = [
            [Button.inline(f"⚙️ #{j['id']} {j['source']['title']} → "
                           f"{j['destination']['title']}",
                           data=f"job:{j['id']}".encode())]
            for j in state["jobs"]
        ] + [[Button.inline("➕ Add forwarding", data=b"add"),
              Button.inline("⬅️ Menu", data=b"menu")]]
    if edit:
        await event.edit(text, buttons=buttons)
    else:
        await event.respond(text, buttons=buttons)


async def create_job(source_entity, dest_entity):
    if utils.get_peer_id(source_entity) == utils.get_peer_id(dest_entity):
        raise ValueError("Source and destination are the same chat.")
    for job in state["jobs"]:
        if (job["source"]["chat_id"] == utils.get_peer_id(source_entity)
                and job["destination"]["chat_id"] == utils.get_peer_id(dest_entity)):
            raise ValueError(
                f"That forwarding already exists as #{job['id']}. "
                "Open 📋 My forwardings to start it."
            )
    job = new_job(
        state["next_job_id"],
        entity_to_peer(source_entity),
        entity_to_peer(dest_entity),
    )
    state["next_job_id"] += 1
    state["jobs"].append(job)
    save()
    return job


def created_text(job):
    note = ""
    if job["source"]["noforwards"]:
        note = ("\n\nNote: this source blocks forwarding, so I will "
                "download and re-upload each post. Large videos will "
                "take longer than the set speed.")
    return (
        f"✅ Forwarding #{job['id']} created!\n\n{job_summary(job)}{note}\n\n"
        "What should I do first?"
    )


def created_buttons(job):
    jid = job["id"]
    return [
        [Button.inline("📚 Forward ALL old posts",
                       data=f"oldall:{jid}".encode())],
        [Button.inline("🕐 Forward last 100 old posts",
                       data=f"old100:{jid}".encode())],
        [Button.inline("🆕 Only new posts from now",
                       data=f"onlynew:{jid}".encode())],
        [Button.inline("Later - show my forwardings", data=b"list")],
    ]


@bot.on(events.NewMessage(pattern=r"^/(start|menu)\b"))
async def start(event):
    if not is_allowed(event.sender_id):
        await event.respond("This is a private bot.")
        return
    conversation.pop(event.sender_id, None)
    await event.respond("⌨️ Bottom buttons are ON - tap any button below.",
                        buttons=reply_keyboard())
    await event.respond(
        "👋 Telegram Auto-Forwarder\n\n"
        f"I forward old + new posts at {state['speed']} posts/minute, "
        "in order, and I remember where I stopped.\n\n"
        "Tap ➕ Add forwarding to begin.",
        buttons=main_menu(),
    )


@bot.on(events.NewMessage(pattern=r"^/help\b"))
async def help_cmd(event):
    if not is_allowed(event.sender_id):
        return
    await event.respond(HELP.format(speed=state["speed"]), buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/list\b"))
async def list_cmd(event):
    if not is_allowed(event.sender_id):
        return
    await show_list(event, edit=False)


@bot.on(events.NewMessage(pattern=r"^/status\b"))
async def status_cmd(event):
    if not is_allowed(event.sender_id):
        return
    if not state["jobs"]:
        await event.respond("Nothing set up yet.", buttons=main_menu())
        return
    text = "\n\n".join(job_summary(j) for j in state["jobs"])
    await event.respond(
        f"📊 Status\n\n{text}\n\nSpeed: {state['speed']} posts/minute"
        f"\nVersion: {VERSION}",
        buttons=main_menu(),
    )


@bot.on(events.NewMessage(pattern=r"^/maxsize(?:\s+(\d+))?\s*$"))
async def maxsize_cmd(event):
    if not is_allowed(event.sender_id):
        return
    value = event.pattern_match.group(1)
    if value is not None:
        state["max_mb"] = max(0, min(1900, int(value)))
        save()
    if state.get("max_mb"):
        text = (
            f"Skipping files over {state['max_mb']} MB. "
            "Send /maxsize 0 to turn this off and forward everything."
        )
    else:
        text = (
            "No size limit: every file forwards, even very big videos. "
            "Send /maxsize 50 to skip files over 50 MB for speed."
        )
    await event.respond(text, buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/speed(?:\s+(\d+))?\s*$"))
async def speed_cmd(event):
    if not is_allowed(event.sender_id):
        return
    value = event.pattern_match.group(1) if event.pattern_match else None
    if value:
        state["speed"] = clamp_speed(int(value))
        save()
    await event.respond(
        f"Speed is {state['speed']} posts/minute "
        f"(1 post every {interval_seconds(state['speed']):.0f} seconds). "
        "Send /speed 20 to change it (1-30).",
        buttons=main_menu(),
    )


@bot.on(events.NewMessage(pattern=r"^/pauseall\b"))
async def pauseall_cmd(event):
    if not is_allowed(event.sender_id):
        return
    n = 0
    for job in state["jobs"]:
        if job["status"] == "running_old":
            job["status"] = "paused_old"
            n += 1
    save()
    await event.respond(
        f"⏸ Paused {n} running forwarding(s). Your place is saved. "
        "Send /resumeall to continue.", buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/resumeall\b"))
async def resumeall_cmd(event):
    if not is_allowed(event.sender_id):
        return
    n = 0
    for job in state["jobs"]:
        if job["status"] == "paused_old":
            start_old(job)
            n += 1
    await event.respond(
        f"▶️ Resumed {n} paused forwarding(s).", buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/newposts(?:\s+(on|off))?\s*$"))
async def newposts_cmd(event):
    if not is_allowed(event.sender_id):
        return
    arg = event.pattern_match.group(1)
    if arg is None:
        lines = [f"#{j['id']} {j['source']['title']}: "
                 f"{'ON' if j['live'] else 'OFF'}" for j in state["jobs"]]
        await event.respond(
            "🆕 New posts auto-forward:\n" + ("\n".join(lines) or "No forwardings yet.")
            + "\n\nSend /newposts on or /newposts off to set ALL.",
            buttons=main_menu())
        return
    on = arg == "on"
    for job in state["jobs"]:
        job["live"] = on
        if on and not job["live_last_id"]:
            job["live_last_id"] = await latest_message_id(job)
        if not on:
            job["pending_live_ids"] = []
    save()
    if on:
        for job in state["jobs"]:
            ensure_live_worker(job)
    await event.respond(
        f"🆕 New posts auto-forward {'ON' if on else 'OFF'} for all "
        f"{len(state['jobs'])} forwarding(s).", buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/stats\b"))
async def stats_cmd(event):
    if not is_allowed(event.sender_id):
        return
    f = sum(j["forwarded"] for j in state["jobs"])
    sk = sum(j["skipped"] for j in state["jobs"])
    fa = sum(j["failed"] for j in state["jobs"])
    running = sum(1 for j in state["jobs"] if j["status"] == "running_old")
    paused = sum(1 for j in state["jobs"] if j["status"] == "paused_old")
    live = sum(1 for j in state["jobs"] if j["live"])
    await event.respond(
        f"📈 Total stats\n\nForwardings: {len(state['jobs'])} "
        f"(running {running}, paused {paused}, new-posts ON {live})\n"
        f"Forwarded: {f}\nSkipped: {sk}\nFailed: {fa}\n"
        f"Speed: {state['speed']} posts/minute"
        + (f"\nSkipping files over {state['max_mb']} MB" if state.get("max_mb") else "")
        + f"\nVersion: {VERSION}",
        buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/duplicates(?:\s+(on|off))?\s*$"))
async def duplicates_cmd(event):
    if not is_allowed(event.sender_id):
        return
    arg = event.pattern_match.group(1)
    if arg:
        state["skip_duplicates"] = arg == "on"
        save()
    total = sum(len(v) for v in state.get("seen_media", {}).values())
    await event.respond(
        "♻️ Duplicate detection is "
        + ("ON: same photo/video/text will not be sent twice to the "
           "same destination, even from different sources."
           if state.get("skip_duplicates", True)
           else "OFF: duplicates are allowed.")
        + f"\nRemembered posts: {total}"
        + "\nSend /duplicates on or /duplicates off to change.",
        buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/cancel\b"))
async def cancel_cmd(event):
    if not is_allowed(event.sender_id):
        return
    conversation.pop(event.sender_id, None)
    await event.respond("Cancelled.", buttons=main_menu())


@bot.on(events.NewMessage(pattern=r"^/add(?:\s+(.+))?$"))
async def add_cmd(event):
    if not is_allowed(event.sender_id):
        return
    args = (event.pattern_match.group(1) or "").split()
    if len(args) != 2:
        conversation[event.sender_id] = {"step": "source"}
        await event.respond(
            "Step 1 of 2: send the SOURCE channel/group.\n\n"
            "Send its @username, a t.me link to any of its posts, or its "
            "invite link (t.me/+...) if you already joined it. "
            "Your account must have joined it.\n\nSend /cancel to stop."
        )
        return
    try:
        source_entity, _ = await resolve_chat(args[0])
        await check_can_read(source_entity)
        dest_entity, _ = await resolve_chat(args[1])
        await check_can_post(dest_entity)
        job = await create_job(source_entity, dest_entity)
    except ValueError as exc:
        await event.respond(f"⚠️ {exc}", buttons=main_menu())
        return
    await event.respond(created_text(job), buttons=created_buttons(job))


async def entity_from_forward(event):
    fwd = getattr(event.message, "fwd_from", None)
    from_id = getattr(fwd, "from_id", None) if fwd else None
    if from_id is None:
        return None
    try:
        entity = await user.get_entity(from_id)
    except Exception:
        return None
    return None if isinstance(entity, User) else entity


@bot.on(events.NewMessage)
async def conversation_handler(event):
    if not is_allowed(event.sender_id):
        return
    text = (event.text or "").strip()
    if text.startswith("/"):
        return
    if text == "➕ Add forwarding":
        conversation[event.sender_id] = {"step": "source"}
        await event.respond(
            "Step 1 of 2: send the SOURCE channel/group.\n\n"
            "Send its @username, a t.me link to any of its posts, or its "
            "invite link (t.me/+...) if you already joined it. "
            "Your account must have joined it.\n\nSend /cancel to stop.")
        return
    if text == "📋 My forwardings":
        await show_list(event, edit=False)
        return
    if text == "📊 Status":
        await status_cmd(event)
        return
    if text == "📈 Stats":
        await stats_cmd(event)
        return
    if text == "⏸ Pause all":
        await pauseall_cmd(event)
        return
    if text == "▶️ Resume all":
        await resumeall_cmd(event)
        return
    if text == "🆕 New posts":
        lines = [f"#{j['id']} {j['source']['title']}: "
                 f"{'ON' if j['live'] else 'OFF'}" for j in state["jobs"]]
        await event.respond(
            "🆕 New posts auto-forward:\n"
            + ("\n".join(lines) or "No forwardings yet.")
            + "\n\nSend /newposts on or /newposts off to set ALL.",
            buttons=main_menu())
        return
    if text == "⚙️ Speed":
        await speed_cmd(event)
        return
    if text == "❓ Help":
        await help_cmd(event)
        return
    convo = conversation.get(event.sender_id)
    if not convo:
        await event.respond(
            "Tap ➕ Add forwarding, or send /help.", buttons=main_menu()
        )
        return

    try:
        entity = await entity_from_forward(event)
        if entity is None:
            if not text:
                raise ValueError(
                    "Send the @username or t.me link as text, or forward "
                    "me a post from that channel/group."
                )
            entity, _ = await resolve_chat(text.split()[0])

        if convo["step"] == "source":
            await check_can_read(entity)
            convo["source"] = entity
            convo["step"] = "destination"
            await event.respond(
                f"✅ Source: {utils.get_display_name(entity)}\n\n"
                "Step 2 of 2: send the DESTINATION channel/group - "
                "where the posts should go.\n\n"
                "Send its @username, a t.me link, or its invite link "
                "(t.me/+...) if you already joined it. For a channel, "
                "your account must be an admin there.\n\n"
                "Send /cancel to stop."
            )
            return

        await check_can_post(entity)
        job = await create_job(convo["source"], entity)
        conversation.pop(event.sender_id, None)
        await event.respond(created_text(job), buttons=created_buttons(job))
    except ValueError as exc:
        await event.respond(
            f"⚠️ {exc}\n\nTry again, or send /cancel."
        )


@bot.on(events.CallbackQuery)
async def callbacks(event):
    if not is_allowed(event.sender_id):
        await event.answer("This is a private bot.", alert=True)
        return
    data = event.data.decode("utf-8", "ignore")
    action, _, arg = data.partition(":")
    job = get_job(int(arg)) if arg.isdigit() else None

    try:
        if action == "menu":
            await event.edit(
                "👋 Telegram Auto-Forwarder\n\n"
                f"Speed: {state['speed']} posts/minute.",
                buttons=main_menu(),
            )
        elif action == "help":
            await event.edit(
                HELP.format(speed=state["speed"]), buttons=main_menu()
            )
        elif action == "add":
            conversation[event.sender_id] = {"step": "source"}
            await event.edit(
                "Step 1 of 2: send the SOURCE channel/group.\n\n"
                "Send its @username, a t.me link to any of its posts, or its "
            "invite link (t.me/+...) if you already joined it. "
                "Your account must have joined it.\n\nSend /cancel to stop."
            )
        elif action == "list":
            await show_list(event, edit=True)
        elif action == "status":
            if not state["jobs"]:
                await event.edit("Nothing set up yet.", buttons=main_menu())
            else:
                text = "\n\n".join(job_summary(j) for j in state["jobs"])
                await event.edit(
                    f"📊 Status\n\n{text}\n\n"
                    f"Speed: {state['speed']} posts/minute"
                    f"\nVersion: {VERSION}",
                    buttons=main_menu(),
                )
        elif action == "settings":
            rows = [[
                Button.inline(
                    f"{'✅ ' if state['speed'] == n else ''}{n}/min",
                    data=f"speed:{n}".encode(),
                )
                for n in (10, 20, 25, 30)
            ], [Button.inline("⬅️ Menu", data=b"menu")]]
            await event.edit(
                f"⚙️ Speed: {state['speed']} posts/minute "
                f"(1 post every {interval_seconds(state['speed']):.0f} "
                "seconds), across all forwardings.\n\n"
                "20/minute is a good fast speed. Faster can hit "
                "Telegram flood limits.",
                buttons=rows,
            )
        elif action == "speed" and arg.isdigit():
            state["speed"] = clamp_speed(int(arg))
            save()
            await event.answer(f"Speed set to {state['speed']} posts/minute.")
            await callbacks_settings_refresh(event)
        elif job is None:
            await event.answer("That forwarding no longer exists.", alert=True)
        elif action == "job":
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "oldmenu":
            await event.edit(
                f"Forward old posts for #{job['id']} "
                f"({job['source']['title']} → {job['destination']['title']})"
                f"\n\nAt {state['speed']} posts/minute. "
                "Your place is saved after every post.",
                buttons=old_menu_buttons(job),
            )
        elif action in ("oldall", "old100", "oldcontinue"):
            kind = {"oldall": "all", "old100": "last100",
                    "oldcontinue": "continue"}[action]
            if kind == "all" and job["forwarded"] and \
                    job["old_checkpoint_id"] >= job["old_target_id"] > 0:
                await event.edit(
                    "⚠️ You already forwarded old posts for this job. "
                    "Starting again from the beginning will send "
                    "duplicates to the destination.\n\nContinue anyway?",
                    buttons=[[
                        Button.inline("Yes, restart from beginning",
                                      data=f"oldrestart:{job['id']}".encode()),
                        Button.inline("No, go back",
                                      data=f"job:{job['id']}".encode()),
                    ]],
                )
                return
            await prepare_old(job, kind)
            if job["old_checkpoint_id"] >= job["old_target_id"]:
                await event.edit(
                    "Nothing to forward - there are no old posts "
                    "beyond where you already reached.",
                    buttons=job_buttons(job),
                )
                return
            start_old(job)
            await event.answer("Started forwarding old posts.")
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "oldrestart":
            await prepare_old(job, "restart")
            start_old(job)
            await event.answer("Restarting from the beginning.")
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "onlynew":
            job["live"] = True
            job["live_last_id"] = await latest_message_id(job)
            job["old_checkpoint_id"] = max(
                job["old_checkpoint_id"], job["live_last_id"]
            )
            job["old_target_id"] = max(
                job["old_target_id"], job["live_last_id"]
            )
            save()
            await event.edit(
                f"🟢 Done! New posts in “{job['source']['title']}” will "
                f"now forward automatically to "
                f"“{job['destination']['title']}” at "
                f"{state['speed']} posts/minute.\n\n"
                "Old posts were not forwarded. You can still forward "
                "them later from 📋 My forwardings.",
                buttons=main_menu(),
            )
        elif action == "pause":
            if job["status"] == "running_old":
                job["status"] = "paused_old"
                save()
            await event.answer("Pausing after the current post…")
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "resume":
            if job["status"] == "paused_old":
                start_old(job)
            await event.answer("Resuming…")
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "stop":
            if job["status"] in ("running_old", "paused_old"):
                job["status"] = "idle"
                save()
                ensure_live_worker(job)
            await event.answer("Stopped. Your place is saved.")
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "live":
            job["live"] = not job["live"]
            if job["live"] and not job["live_last_id"]:
                job["live_last_id"] = await latest_message_id(job)
            if not job["live"]:
                job["pending_live_ids"] = []
            save()
            if job["live"]:
                ensure_live_worker(job)
            await event.answer(
                "New posts auto-forward: ON" if job["live"]
                else "New posts auto-forward: OFF"
            )
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "mode":
            job["mode"] = "forward" if job["mode"] == "copy" else "copy"
            save()
            await event.answer(
                "Copy mode: no “Forwarded from” tag."
                if job["mode"] == "copy"
                else "Forward mode: shows “Forwarded from”."
            )
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "filter":
            order = ["photos_videos", "all", "media", "text"]
            current = job["filter"] if job["filter"] in order else "photos_videos"
            job["filter"] = order[(order.index(current) + 1) % len(order)]
            save()
            await event.answer(
                f"Filter: {FILTER_LABELS[job['filter']]}"
            )
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "captions":
            job["captions"] = not job.get("captions", False)
            save()
            await event.answer(
                "Captions ON: original captions are kept."
                if job["captions"]
                else "Captions OFF: captions are removed."
            )
            await event.edit(job_summary(job), buttons=job_buttons(job))
        elif action == "delete":
            await event.edit(
                f"Delete forwarding #{job['id']} "
                f"({job['source']['title']} → {job['destination']['title']})?\n\n"
                "Posts already forwarded stay in the destination. "
                "The saved position will be lost.",
                buttons=[[
                    Button.inline("Yes, delete",
                                  data=f"confirmdelete:{job['id']}".encode()),
                    Button.inline("No, go back",
                                  data=f"job:{job['id']}".encode()),
                ]],
            )
        elif action == "confirmdelete":
            job["status"] = "idle"
            job["live"] = False
            state["jobs"] = [j for j in state["jobs"] if j["id"] != job["id"]]
            save()
            task = old_tasks.pop(job["id"], None)
            if task and not task.done():
                task.cancel()
            await event.answer("Deleted.")
            await show_list(event, edit=True)
        else:
            await event.answer()
    except Exception as exc:
        await event.answer(f"Error: {type(exc).__name__}: {exc}", alert=True)


async def callbacks_settings_refresh(event):
    rows = [[
        Button.inline(
            f"{'✅ ' if state['speed'] == n else ''}{n}/min",
            data=f"speed:{n}".encode(),
        )
        for n in (10, 20, 25, 30)
    ], [Button.inline("⬅️ Menu", data=b"menu")]]
    await event.edit(
        f"⚙️ Speed: {state['speed']} posts/minute "
        f"(1 post every {interval_seconds(state['speed']):.0f} seconds), "
        "across all forwardings.",
        buttons=rows,
    )


async def main():
    await user.connect()
    if not await user.is_user_authorized():
        raise SystemExit(
            "SESSION_STRING is not authorized. Run START_HERE.bat again "
            "after deleting .env, to log in fresh."
        )
    me = await user.get_me()
    print(f"User session OK: {me.first_name} (@{me.username})")
    # Load dialogs so private channels/groups resolve after a restart.
    try:
        await user.get_dialogs()
    except Exception:
        pass

    await bot.start(bot_token=BOT_TOKEN)
    bot_me = await bot.get_me()
    print(f"Bot running: @{bot_me.username}  (version {VERSION})")
    print(
        f"Speed {state['speed']} posts/minute, "
        f"{len(state['jobs'])} forwarding(s) saved."
    )


    # Blue Menu button (bottom-left) with all commands.
    try:
        await bot(SetBotCommandsRequest(
            scope=BotCommandScopeDefault(), lang_code="",
            commands=[
                BotCommand("menu", "Main menu buttons"),
                BotCommand("add", "Add forwarding (source then destination)"),
                BotCommand("list", "My forwardings - start / pause / settings"),
                BotCommand("status", "What is running now"),
                BotCommand("stats", "Total forwarded / skipped / failed"),
                BotCommand("pauseall", "Pause all old-post forwarding"),
                BotCommand("resumeall", "Resume all paused forwarding"),
                BotCommand("newposts", "New posts auto-forward on/off for all"),
                BotCommand("speed", "Posts per minute, e.g. /speed 30"),
                BotCommand("maxsize", "Skip big files, e.g. /maxsize 50 (0=off)"),
                BotCommand("duplicates", "Duplicate detection on/off"),
                BotCommand("cancel", "Cancel adding a forwarding"),
                BotCommand("help", "How to use this bot"),
            ]))
        print("Menu commands set.")
    except Exception as exc:
        print(f"Could not set menu commands: {exc}")

    # Resume work that was running when the bot last stopped.
    for job in state["jobs"]:
        if job["status"] == "running_old":
            start_old(job)
        ensure_live_worker(job)

    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
