# Dissonance Music Bot

A sample music bot that plays YouTube audio in voice channels.

## Prerequisites

- Python 3.10+
- ffmpeg (system package)
- yt-dlp (`pip install yt-dlp`)

## Setup

```bash
# Install dependencies
pip install -r requirements.txt

# Create a bot account (use your user's JWT token)
curl -X POST http://localhost:4000/api/bots \
  -H "Authorization: Bearer YOUR_JWT" \
  -H "Content-Type: application/json" \
  -d '{"username": "musicbot", "display_name": "Music Bot"}'

# Save the token from the response

# Invite the bot to your guild
curl -X POST http://localhost:4000/api/guilds/GUILD_ID/bots/BOT_USER_ID \
  -H "Authorization: Bearer YOUR_JWT"
```

## Run

```bash
BOT_TOKEN=bot_xxxxx SERVER_URL=http://localhost:4000 python music_bot.py
```

## Commands

| Command | Description |
|---------|-------------|
| `!play <youtube_url>` | Queue and play a YouTube video's audio |
| `!stop` | Stop playback, clear queue, leave voice |
| `!skip` | Skip current track |
| `!queue` | Show current queue |
| `!np` | Show now playing |

## How It Works

1. Bot connects via WebSocket using the Phoenix Channel protocol
2. Joins all guild and text channels to listen for commands
3. On `!play`, uses yt-dlp to resolve the YouTube audio URL
4. Uses ffmpeg to decode audio → Opus frames (48kHz, 20ms)
5. Sends Opus frames as base64 via `audio_frame` WebSocket messages
6. Server's VirtualPeer wraps Opus into RTP and forwards through the SFU
