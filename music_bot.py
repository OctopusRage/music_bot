#!/usr/bin/env python3
"""
Dissonance Music Bot — plays YouTube audio in voice channels.

Usage:
  1. Create a bot via the API and get the token
  2. Invite the bot to a guild
  3. Set environment variables and run:
     BOT_TOKEN=bot_xxx SERVER_URL=http://localhost:4000 python music_bot.py

Environment variables:
  BOT_TOKEN          — Bot token (required)
  SERVER_URL         — Server URL (default: http://localhost:4000)
  TEXT_CHANNEL_ID    — Only listen for commands in this channel (optional)
  VOICE_CHANNEL_ID   — Always join this voice channel (optional, default: first found)

Chat commands:
  !play <youtube_url>   — Join voice and play audio
  !stop                 — Stop playing and leave voice
  !skip                 — Skip current track
  !queue                — Show current queue
  !np                   — Now playing
  !bind                 — Only respond in the current channel
  !unbind               — Respond in all channels again

Requires: ffmpeg, yt-dlp (pip install yt-dlp)
"""

import asyncio
import json
import logging
import os
import signal
import socket as sock_module
import struct
import subprocess
import sys
import time
from collections import deque
from urllib.parse import urlparse

import requests
import websockets

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("music_bot")

# ── Config ──────────────────────────────────────────────────────────────────

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
SERVER_URL = os.environ.get("SERVER_URL", "http://localhost:4000").rstrip("/")
WS_URL = SERVER_URL.replace("http://", "ws://").replace("https://", "wss://") + "/socket/websocket"
TEXT_CHANNEL_ID = int(os.environ["TEXT_CHANNEL_ID"]) if os.environ.get("TEXT_CHANNEL_ID") else None
VOICE_CHANNEL_ID = int(os.environ["VOICE_CHANNEL_ID"]) if os.environ.get("VOICE_CHANNEL_ID") else None

OPUS_FRAME_DURATION_MS = 20
OPUS_SAMPLE_RATE = 48000
OPUS_CHANNELS = 2
# Bytes per 20ms Opus frame
OPUS_FRAME_SAMPLES = OPUS_SAMPLE_RATE * OPUS_FRAME_DURATION_MS // 1000

# ── REST API helpers ────────────────────────────────────────────────────────

def api_get(path):
    r = requests.get(f"{SERVER_URL}{path}", headers={"Authorization": f"Bot {BOT_TOKEN}"})
    r.raise_for_status()
    return r.json().get("data", r.json())

def api_post(path, data=None):
    r = requests.post(f"{SERVER_URL}{path}", json=data or {},
                       headers={"Authorization": f"Bot {BOT_TOKEN}"})
    r.raise_for_status()
    return r.json().get("data", r.json())

# ── Phoenix Channel Protocol ───────────────────────────────────────────────

class PhoenixChannel:
    """Minimal Phoenix Channel client over WebSocket."""

    def __init__(self):
        self.ws = None
        self.ref = 0
        self.joined_topics = {}
        self._handlers = {}
        self._join_futures = {}

    async def connect(self, url, params=None):
        qs = "&".join(f"{k}={v}" for k, v in (params or {}).items())
        full_url = f"{url}?{qs}" if qs else url
        self.ws = await websockets.connect(full_url)
        log.info(f"WebSocket connected to {urlparse(full_url).hostname}")

    async def join(self, topic, payload=None):
        self.ref += 1
        ref = str(self.ref)
        msg = json.dumps({"topic": topic, "event": "phx_join", "payload": payload or {}, "ref": ref})
        future = asyncio.get_event_loop().create_future()
        self._join_futures[ref] = future
        await self.ws.send(msg)
        result = await asyncio.wait_for(future, timeout=10)
        self.joined_topics[topic] = True
        log.info(f"Joined {topic}")
        return result

    async def push(self, topic, event, payload=None):
        self.ref += 1
        msg = json.dumps({"topic": topic, "event": event, "payload": payload or {}, "ref": str(self.ref)})
        await self.ws.send(msg)

    def on(self, topic, event, handler):
        self._handlers[(topic, event)] = handler

    async def send_heartbeat(self):
        while True:
            await asyncio.sleep(30)
            try:
                self.ref += 1
                msg = json.dumps({"topic": "phoenix", "event": "heartbeat", "payload": {}, "ref": str(self.ref)})
                await self.ws.send(msg)
            except Exception:
                break

    async def listen(self):
        async for raw in self.ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            topic = msg.get("topic")
            event = msg.get("event")
            payload = msg.get("payload", {})
            ref = msg.get("ref")

            # Handle join replies
            if event == "phx_reply" and ref in self._join_futures:
                future = self._join_futures.pop(ref)
                if not future.done():
                    future.set_result(payload)
                continue

            # Handle phx_error
            if event == "phx_error":
                log.error(f"Channel error on {topic}: {payload}")
                continue

            # Dispatch to handlers (as tasks to avoid deadlocking the listen loop)
            handler = self._handlers.get((topic, event))
            if handler:
                try:
                    result = handler(payload)
                    if asyncio.iscoroutine(result):
                        asyncio.create_task(result)
                except Exception as e:
                    log.error(f"Handler error for {topic}/{event}: {e}")

    async def close(self):
        if self.ws:
            await self.ws.close()


# ── YouTube Audio Extraction ───────────────────────────────────────────────

def get_youtube_audio_url(url):
    """Use yt-dlp to get the best audio stream URL."""
    try:
        result = subprocess.run(
            ["yt-dlp", "-f", "bestaudio", "-g", "--no-playlist", url],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode == 0:
            return result.stdout.strip()
        log.error(f"yt-dlp error: {result.stderr}")
    except FileNotFoundError:
        log.error("yt-dlp not found. Install with: pip install yt-dlp")
    except subprocess.TimeoutExpired:
        log.error("yt-dlp timed out")
    return None

def search_youtube(query):
    """Search YouTube via yt-dlp and return the first result URL and title."""
    try:
        result = subprocess.run(
            ["yt-dlp", f"ytsearch1:{query}", "--get-url", "--get-title",
             "-f", "bestaudio", "--no-playlist"],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode == 0:
            lines = result.stdout.strip().split("\n")
            if len(lines) >= 2:
                return {"title": lines[0], "url": lines[1]}
        log.error(f"yt-dlp search error: {result.stderr}")
    except FileNotFoundError:
        log.error("yt-dlp not found. Install with: pip install yt-dlp")
    except subprocess.TimeoutExpired:
        log.error("yt-dlp search timed out")
    return None

def get_youtube_title(url):
    """Get video title via yt-dlp."""
    try:
        result = subprocess.run(
            ["yt-dlp", "--get-title", "--no-playlist", url],
            capture_output=True, text=True, timeout=15
        )
        if result.returncode == 0:
            return result.stdout.strip()
    except Exception:
        pass
    return url


# ── Opus Streaming via ffmpeg ──────────────────────────────────────────────

async def stream_opus_frames(audio_url):
    """
    Use ffmpeg to decode audio and output raw Opus frames.
    Yields (opus_frame_bytes) for each 20ms frame.
    """
    cmd = [
        "ffmpeg", "-reconnect", "1", "-reconnect_streamed", "1",
        "-i", audio_url,
        "-f", "opus",
        "-acodec", "libopus",
        "-ar", str(OPUS_SAMPLE_RATE),
        "-ac", str(OPUS_CHANNELS),
        "-b:a", "128k",
        "-frame_duration", str(OPUS_FRAME_DURATION_MS),
        "-vbr", "on",
        "-application", "audio",
        "-packet_loss", "3",
        "-f", "ogg",  # OGG container with Opus
        "pipe:1"
    ]

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL
    )

    try:
        async for frame in read_ogg_opus_frames(proc.stdout):
            yield frame
    finally:
        proc.kill()
        await proc.wait()


async def read_ogg_opus_frames(stream):
    """Parse OGG container to extract raw Opus frames."""
    buf = b""

    while True:
        chunk = await stream.read(16384)
        if not chunk:
            break
        buf += chunk

        while True:
            # Find OGG page sync
            idx = buf.find(b"OggS")
            if idx == -1 or len(buf) < idx + 27:
                break

            # Parse OGG page header
            header = buf[idx:idx + 27]
            num_segments = header[26]

            if len(buf) < idx + 27 + num_segments:
                break

            segment_table = buf[idx + 27:idx + 27 + num_segments]
            data_size = sum(segment_table)
            page_size = 27 + num_segments + data_size

            if len(buf) < idx + page_size:
                break

            data = buf[idx + 27 + num_segments:idx + page_size]
            buf = buf[idx + page_size:]

            # Skip header pages (OpusHead, OpusTags)
            if data.startswith(b"OpusHead") or data.startswith(b"OpusTags"):
                continue

            # Extract individual Opus frames from segments
            offset = 0
            frame = b""
            for seg_size in segment_table:
                frame += data[offset:offset + seg_size]
                offset += seg_size
                # A segment < 255 means end of packet
                if seg_size < 255 and frame:
                    yield frame
                    frame = b""
            if frame:
                yield frame


# ── Music Bot ──────────────────────────────────────────────────────────────

def make_rtp_header(seq, timestamp, ssrc):
    """Build a 12-byte RTP header: V=2, P=0, X=0, CC=0, M=0, PT=111."""
    return struct.pack('>BBHII', 0x80, 111, seq % 0x10000,
                       timestamp % 0x100000000, ssrc)


class MusicBot:
    def __init__(self):
        self.channel = PhoenixChannel()
        self.guild_ids = []
        self.guild_voice_channels = {}  # guild_id -> [channel_id, ...]
        self.text_channel_topics = {}  # channel_id -> topic
        self.text_channel_guild = {}  # channel_id -> guild_id
        self.voice_topic = None
        self.voice_channel_id = None
        self.queue = deque()
        self.now_playing = None
        self.playing = False
        self.stop_event = asyncio.Event()
        self.play_task = None
        self.bot_user = None
        self.bound_channel_id = None  # if set, only respond in this channel
        # UDP voice state
        self.udp_sock = None
        self.udp_host = None
        self.udp_port = None
        self.udp_ssrc = None
        self.udp_seq = 0
        self.udp_ts = 0

    async def start(self):
        if not BOT_TOKEN:
            log.error("BOT_TOKEN not set")
            sys.exit(1)

        # Get bot's own info
        guilds = api_get("/api/guilds")
        if not guilds:
            log.error("Bot is not in any guilds. Invite it first.")
            sys.exit(1)

        log.info(f"Bot is in {len(guilds)} guild(s)")

        # Connect WebSocket
        await self.channel.connect(WS_URL, {"bot_token": BOT_TOKEN})

        # Start heartbeat and listener (listener must run before joins so replies are received)
        asyncio.create_task(self.channel.send_heartbeat())
        self._listen_task = asyncio.create_task(self.channel.listen())

        # Join guild channels and text channels
        for guild in guilds:
            guild_id = guild["id"]
            self.guild_ids.append(guild_id)

            # Join guild channel for events
            guild_topic = f"guild:{guild_id}"
            await self.channel.join(guild_topic)
            self.channel.on(guild_topic, "bot_interaction", self.handle_interaction)
            self.channel.on(guild_topic, "channel_created", self._make_channel_created_handler(guild_id))

            # Get text channels and join them
            guild_detail = api_get(f"/api/guilds/{guild_id}")
            channels = guild_detail.get("channels", [])

            voice_channel_ids = []
            for ch in channels:
                if ch["type"] == "text":
                    # If TEXT_CHANNEL_ID is set, only join that channel
                    if TEXT_CHANNEL_ID and ch["id"] != TEXT_CHANNEL_ID:
                        continue
                    topic = f"text:{ch['id']}"
                    try:
                        await self.channel.join(topic)
                        self.text_channel_topics[ch["id"]] = topic
                        self.text_channel_guild[ch["id"]] = guild_id
                        self.channel.on(topic, "new_message", self._make_message_handler(guild_id, ch["id"]))
                    except Exception as e:
                        log.warning(f"Could not join text:{ch['id']}: {e}")
                elif ch["type"] == "voice":
                    voice_channel_ids.append(ch["id"])

            self.guild_voice_channels[guild_id] = voice_channel_ids

        log.info("Music bot is ready! Listening for commands...")
        await self._listen_task

    def _make_channel_created_handler(self, guild_id):
        async def handler(payload):
            ch_type = payload.get("type")
            ch_id = payload.get("id")
            if ch_type == "text" and ch_id:
                if TEXT_CHANNEL_ID and ch_id != TEXT_CHANNEL_ID:
                    return
                topic = f"text:{ch_id}"
                try:
                    await self.channel.join(topic)
                    self.text_channel_topics[ch_id] = topic
                    self.channel.on(topic, "new_message", self._make_message_handler(guild_id, ch_id))
                    log.info(f"Auto-joined new text channel {ch_id}")
                except Exception as e:
                    log.warning(f"Could not join new text:{ch_id}: {e}")
        return handler

    def _make_message_handler(self, guild_id, channel_id):
        async def handler(payload):
            await self.handle_message(guild_id, channel_id, payload)
        return handler

    async def handle_message(self, guild_id, channel_id, payload):
        content = payload.get("content", "")
        author = payload.get("author", {})

        # Ignore own messages
        if author.get("bot"):
            return

        # !bind and !unbind work from any channel
        if content == "!bind":
            self.bound_channel_id = channel_id
            await self.send_message(channel_id, "Commands bound to this channel.")
            return
        elif content == "!unbind":
            self.bound_channel_id = None
            await self.send_message(channel_id, "Commands unbound. Listening in all channels.")
            return

        # If bound, ignore commands from other channels
        if self.bound_channel_id and channel_id != self.bound_channel_id:
            return

        user_id = author.get("id")

        if content.startswith("!play "):
            url = content[6:].strip()
            await self.cmd_play(guild_id, channel_id, url, user_id=user_id)
        elif content == "!stop":
            await self.cmd_stop(channel_id)
        elif content == "!skip":
            await self.cmd_skip(channel_id)
        elif content == "!queue":
            await self.cmd_queue(channel_id)
        elif content == "!np":
            await self.cmd_now_playing(channel_id)

    async def handle_interaction(self, payload):
        """Handle slash command interactions."""
        if payload.get("command") == "play" and payload.get("args"):
            guild_id = payload["guild_id"]
            channel_id = payload["channel_id"]
            await self.cmd_play(guild_id, channel_id, payload["args"])

    async def send_message(self, channel_id, content):
        """Send a message to a text channel via REST API."""
        try:
            api_post(f"/api/channels/{channel_id}/messages", {"content": content})
        except Exception as e:
            log.error(f"Failed to send message: {e}")

    def find_user_voice_channel(self, guild_id, user_id):
        """Find which voice channel a user is in. Returns channel_id or None."""
        for vc_id in self.guild_voice_channels.get(guild_id, []):
            try:
                states = api_get(f"/api/channels/{vc_id}/voice-states")
                for vs in states:
                    if vs.get("user", {}).get("id") == user_id:
                        return vc_id
            except Exception:
                continue
        return None

    async def cmd_play(self, guild_id, channel_id, url, user_id=None):
        # Check if user is in a voice channel
        if user_id:
            user_vc = self.find_user_voice_channel(guild_id, user_id)
            if not user_vc:
                await self.send_message(channel_id, "You need to be in a voice channel to use this command.")
                return
            # If bot is not in voice or in a different channel, switch to user's channel
            if self.voice_channel_id != user_vc:
                if self.voice_topic:
                    await self.leave_voice()
                self.voice_channel_id = user_vc
                log.info(f"Targeting user's voice channel: {user_vc}")

        # Search by title if not a URL
        if not ("youtube.com" in url or "youtu.be" in url or url.startswith("http")):
            await self.send_message(channel_id, f"Searching: **{url}**...")
            result = search_youtube(url)
            if not result:
                await self.send_message(channel_id, "No results found.")
                return
            title = result["title"]
            url = result["url"]
        else:
            title = get_youtube_title(url)

        self.queue.append({"url": url, "title": title, "channel_id": channel_id})
        await self.send_message(channel_id, f"Queued: **{title}**")

        if not self.playing:
            await self.play_next(guild_id, channel_id)

    async def cmd_stop(self, channel_id):
        self.queue.clear()
        self.stop_event.set()
        if self.play_task:
            self.play_task.cancel()
        self.playing = False
        self.now_playing = None
        await self.leave_voice()
        await self.send_message(channel_id, "Stopped and left voice.")

    async def cmd_skip(self, channel_id):
        if self.playing:
            self.stop_event.set()
            await self.send_message(channel_id, "Skipping...")
        else:
            await self.send_message(channel_id, "Nothing is playing.")

    async def cmd_queue(self, channel_id):
        if not self.queue and not self.now_playing:
            await self.send_message(channel_id, "Queue is empty.")
            return
        lines = []
        if self.now_playing:
            lines.append(f"Now playing: **{self.now_playing['title']}**")
        for i, item in enumerate(self.queue):
            lines.append(f"{i + 1}. {item['title']}")
        await self.send_message(channel_id, "\n".join(lines))

    async def cmd_now_playing(self, channel_id):
        if self.now_playing:
            await self.send_message(channel_id, f"Now playing: **{self.now_playing['title']}**")
        else:
            await self.send_message(channel_id, "Nothing is playing.")

    async def play_next(self, guild_id, channel_id):
        if not self.queue:
            self.playing = False
            self.now_playing = None
            await self.leave_voice()
            return

        track = self.queue.popleft()
        self.now_playing = track
        self.playing = True
        self.stop_event.clear()

        await self.send_message(track["channel_id"], f"Now playing: **{track['title']}**")

        # Join voice if not already
        if not self.voice_topic:
            await self.join_voice()

        if not self.udp_sock:
            await self.send_message(track["channel_id"], "Cannot play: UDP voice not available on server.")
            self.playing = False
            self.now_playing = None
            self.queue.clear()
            return

        # Start streaming
        self.play_task = asyncio.create_task(
            self._stream_track(guild_id, track)
        )

    async def join_voice(self):
        if not self.voice_channel_id:
            log.error("No voice channel available")
            return

        topic = f"voice:{self.voice_channel_id}"
        try:
            result = await self.channel.join(topic)
            self.voice_topic = topic

            # Check for UDP voice transport
            response = result.get("response", {})
            udp_info = response.get("udp")
            if udp_info:
                self.udp_host = udp_info["host"]
                self.udp_port = udp_info["port"]
                self.udp_ssrc = udp_info["ssrc"]
                self.udp_seq = 0
                self.udp_ts = 0
                self.udp_sock = sock_module.socket(sock_module.AF_INET, sock_module.SOCK_DGRAM)
                log.info(f"Joined voice channel {self.voice_channel_id} (UDP mode: {self.udp_host}:{self.udp_port}, SSRC={self.udp_ssrc})")
            else:
                log.error(f"Server did not provide UDP voice endpoint — UDP_VOICE_PORT not set on server?")
                await self.channel.push(topic, "phx_leave", {})
                self.voice_topic = None
        except Exception as e:
            log.error(f"Failed to join voice: {e}")

    async def leave_voice(self):
        if self.voice_topic:
            try:
                await self.channel.push(self.voice_topic, "phx_leave", {})
            except Exception:
                pass
            self.voice_topic = None

        # Clean up UDP socket
        if self.udp_sock:
            self.udp_sock.close()
            self.udp_sock = None
            self.udp_host = None
            self.udp_port = None
            self.udp_ssrc = None

    async def _stream_track(self, guild_id, track):
        """Stream a track's audio as Opus frames over WebSocket."""
        try:
            audio_url = get_youtube_audio_url(track["url"])
            if not audio_url:
                await self.send_message(track["channel_id"], f"Failed to get audio for: {track['title']}")
                await self.play_next(guild_id, track["channel_id"])
                return

            log.info(f"Streaming: {track['title']}")
            frame_duration = OPUS_FRAME_DURATION_MS / 1000.0
            next_time = time.monotonic()

            async for opus_frame in stream_opus_frames(audio_url):
                if self.stop_event.is_set():
                    break

                # Send RTP packet over UDP
                header = make_rtp_header(self.udp_seq, self.udp_ts, self.udp_ssrc)
                self.udp_sock.sendto(header + opus_frame, (self.udp_host, self.udp_port))
                self.udp_seq += 1
                self.udp_ts += OPUS_FRAME_SAMPLES

                # Pace at 20ms per frame
                next_time += frame_duration
                sleep_for = next_time - time.monotonic()
                if sleep_for > 0:
                    await asyncio.sleep(sleep_for)

            log.info(f"Finished: {track['title']}")

        except asyncio.CancelledError:
            log.info(f"Cancelled: {track['title']}")
        except Exception as e:
            log.error(f"Stream error: {e}")
            await self.send_message(track["channel_id"], f"Error playing: {track['title']}")

        # Play next in queue
        if not self.stop_event.is_set():
            await self.play_next(guild_id, track["channel_id"])


# ── Main ───────────────────────────────────────────────────────────────────

async def main():
    bot = MusicBot()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown(bot)))

    try:
        await bot.start()
    except websockets.ConnectionClosed:
        log.info("WebSocket disconnected")
    except KeyboardInterrupt:
        pass
    finally:
        await bot.channel.close()

async def shutdown(bot):
    log.info("Shutting down...")
    bot.stop_event.set()
    if bot.play_task:
        bot.play_task.cancel()
    await bot.leave_voice()
    await bot.channel.close()
    sys.exit(0)

if __name__ == "__main__":
    asyncio.run(main())
