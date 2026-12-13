<h1 align="center">Stream Usage for Dispatcharr</h1>

<p align="center">Track streaming traffic by user and channel in Dispatcharr.</p>

<p align="center">
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/github/license/funkasaur/dispatcharr-stream-usage"></a>
  <a href="https://github.com/funkasaur/dispatcharr-stream-usage/commits/"><img alt="Last commit" src="https://img.shields.io/github/last-commit/funkasaur/dispatcharr-stream-usage"></a>
  <a href="https://github.com/funkasaur/dispatcharr-stream-usage/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/funkasaur/dispatcharr-stream-usage"></a>
</p>

## Overview

A [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin that records how much streaming traffic your
server moves: bytes sent to viewers (out) and bytes pulled from providers (in), by user and by channel, per hour,
day, week and month, plus watch time per user and channel. History is kept in a small SQLite database, so it survives restarts and container updates.

Useful when a VPS plan has a bandwidth cap, or to see who and what uses the most traffic.

## Features

- Samples upstream and downstream byte counters.
- Counts watch time per user and channel.
- Keeps aggregate history in SQLite and exposes Prometheus metrics.
- Estimates monthly cap usage and sends optional alerts when the cap state changes.

## Repository structure

```text
dispatcharr-stream-usage/
├── stream_usage/  # Plugin source, manifest and logo
├── build.py       # Versioned plugin ZIP builder
└── tests/         # Offline unit tests
```

## What it counts

Every poll (60 s by default) the plugin reads Dispatcharr's live byte counters from Redis and adds what changed
since the previous poll:

| Source | Direction | Attributed to |
|---|---|---|
| Live proxy clients | out | the Dispatcharr user (or `anonymous`) and the channel |
| Live proxy channel buffers | in | the channel |
| VOD connections | out | the user and the title |
| Catch-up (timeshift) sessions | out | the user if exactly one user watched, else `shared` |

The numbers are sampled, not packet-exact: traffic of a session that starts and ends between two polls is missed,
and the first poll after install or reset only sets a baseline. In testing, totals agreed with the host's own
network counters (vnStat) and Dispatcharr's proxy byte counter within about 4%. Host traffic that doesn't go through
the proxy (M3U/EPG downloads, Redirect stream profiles, backups) is not counted.

**Watch time** (0.3.0): every poll, each viewer session that moved bytes since the previous poll adds the seconds
since that poll (or since the session started, for a new one) to its user and channel. A paused session that moved
nothing adds nothing, and one poll adds at most two poll intervals, so a stopped worker doesn't credit the whole gap.
Every catch-up viewer gets the time, even when the bytes go to `shared`. Watch time counts from the upgrade on.
HLS clients count as watching while the proxy keeps touching them (`last_active`), but Dispatcharr 0.34 doesn't
count the bytes of HLS segments per client, so per-user bytes for HLS viewers stay at zero; their channel's
inbound bytes are still counted.

Set **Minimum watch seconds** to count only viewers who reach a minimum per session. When a viewer qualifies,
all time accumulated for that viewer in the session is credited to the current poll's hour and day. A viewer who
leaves before qualifying loses the pending seconds. Each catch-up viewer qualifies independently.

## Monthly cap

Set **Monthly cap (GB)** to track sampled streaming bytes against a limit in decimal GB. The estimate starts at
the beginning of each calendar month in the configured time zone. It covers the selected traffic directions.
HLS outbound bytes and non-proxy traffic are excluded, so the VPS provider's billed usage can be higher.

The Usage API returns `cap` when enabled. It contains `limit_bytes`, `warn_bytes`, `used_bytes`, `percent`,
`projected_bytes`, `state`, and `state_code`. The projection uses the elapsed share of the local calendar month
and is `null` during the first 24 elapsed hours. The highest applicable state is reported.

| State | Code | Condition |
|---|---|---|
| `over` | 3 | Used bytes meet or exceed the limit. |
| `warn` | 2 | Used bytes meet or exceed the warning threshold. |
| `pace` | 1 | Projected bytes exceed the limit. |
| `ok` | 0 | Usage is below those thresholds. |

## Install

1. Install **Stream Usage** from the Dispatcharr plugin registry, or download `stream_usage-<version>.zip` from the
   [latest release](https://github.com/funkasaur/dispatcharr-stream-usage/releases) and import it under
   Dispatcharr → Plugins (build it yourself with `python3 build.py`, which writes `dist/stream_usage-<version>.zip`).
2. Approve the requested capabilities and enable **Stream Usage**.
3. Press **Apply schedule** (and again after changing *Poll seconds* or *Enable polling*).

Requires Dispatcharr 0.34.0 or later (0.1.0 also ran on 0.33). Requested capabilities:

| Capability | Why |
|---|---|
| Run background tasks | The poll runs on Dispatcharr's Celery beat schedule. |
| Use live proxy internals | Reads the proxy's per-session byte counters from Redis. |
| Access user account data | Maps session user IDs to usernames. |
| Run host processes | Only the **Reload Dispatcharr** action, which finds the uwsgi process to reload. |
| Make outbound network requests | Sends optional cap and test alerts to the configured destinations. |

## Settings

| Setting | Default | Meaning |
|---|---|---|
| Enable polling | on | Turns the scheduled poll on or off (press Apply schedule after changing). |
| Poll seconds | 60 | Poll interval, 15-3600 s. |
| Timezone | blank | IANA zone for "today" and "this month". Blank = Dispatcharr's System Settings time zone, else UTC. |
| Hourly retention days | 62 | How long per-hour rows (and the hour/today/week periods) are kept. |
| Daily retention days | 400 | How long per-day rows are kept. |
| Top users and channels | 5 | How many users/channels the summaries and the Exporter payload list (max 100). |
| Publish for Exporter | off | Writes a summary to Redis for [Dispatcharr Exporter](https://github.com/swvn-dispatch/dispatcharr-exporter) (see below). |
| Monthly cap (GB) (`monthly_cap_gb`) | 0 | Monthly allowance in decimal GB (1 GB = 1 billion bytes). 0 disables the cap. |
| Cap warning percent (`cap_warn_percent`) | 80 | Percentage of the limit that triggers the warning state. |
| Cap traffic direction (`cap_direction`) | both | Count outbound (`out`), inbound (`in`), or both (`both`). |
| Minimum watch seconds (`min_watch_seconds`) | 0 | Seconds a viewer must accumulate per session before watch time counts. 0 credits time on every qualifying poll. |
| Notification URLs (`notify_urls`) | blank | Whitespace-separated destinations in a masked field. |
| Server label (`server_label`) | blank | Name included in alerts. Blank uses the hostname. |

## Notifications

Separate URLs with spaces in the settings form or with any whitespace in an API request. Percent-encode spaces
inside a URL as `%20`, and percent-encode reserved characters in credentials. Use **Test alert** to check delivery.
Cap alerts include the server label, state, usage, limit, percentage, and projection when available. Each destination
gets alerts when its state changes, including a clear when the state returns to `ok`. Failed destinations are retried
at most once every 10 minutes while they still need the transition.

| Service | URL format |
|---|---|
| Telegram | `tgram://<bot_token>/<chat_id>[/<chat_id>...]` |
| Discord | `discord://<webhook_id>/<webhook_token>` |
| Slack | `slack://<T>/<B>/<token>` |
| ntfy | `ntfy://[user:pass@]host/topic` for HTTP, `ntfys://[user:pass@]host/topic` for HTTPS, or `ntfy://topic` for ntfy.sh over HTTPS |
| Gotify | `gotify://host/<token>` for HTTP or `gotifys://host/<token>` for HTTPS |
| Pushover | `pover://<user_key>@<app_token>` |
| JSON webhook | `json://host/path` for HTTP or `jsons://host/path` for HTTPS. Sends `title`, `body`, and `type`. |
| SMTP | `mailto://user:pass@smtp-host[:port]?to=a@example.com,b@example.com&security=starttls`. Security can be `starttls` (default), `ssl`, or `none`. Omit `user:pass@` for a relay that accepts mail without login. |

## Actions

- **Show usage**: last hour, today, last 7 days and this month, plus the top users and channels this month and the
  monthly cap summary when enabled.
- **Usage API**: the same as JSON, with watch seconds (`watch`) per user and channel and a `users` map of every
  user's bytes out and watch seconds for today and this month. Pass `{"hours": N}` (up to 1488) for an hourly series
  with `out`, `in`, and `watch` in each bucket.
- **Status**: last poll time, live sessions, poll duration and database size.
- **Test alert**: sends one test message to each configured destination and reports any delivery errors.
- **Apply schedule**: creates or updates the periodic poll task.
- **Reset counters**: deletes all collected history.
- **Reload Dispatcharr**: sends SIGHUP to the uWSGI master so a newly imported version is picked up by the workers.

Reading the JSON from a script:

```
curl -s -X POST -H "Authorization: ApiKey <admin key>" -H "Content-Type: application/json" \
  -d '{"action":"usage","params":{"hours":24}}' https://<your dispatcharr>/api/plugins/plugins/stream_usage/run/
```

## Prometheus

With *Publish for Exporter* on, each poll stores a compact JSON summary in the Redis key
`stream_usage:prometheus:latest`. An Exporter build with the Stream Usage integration turns it into:

- `dispatcharr_usage_bytes_total{direction}`
- `dispatcharr_usage_user_bytes_total{username,direction}`
- `dispatcharr_usage_channel_bytes_total{channel,direction}`
- `dispatcharr_usage_period_bytes{period,direction}`
- `dispatcharr_usage_last_poll_timestamp_seconds`

User and channel series are capped at *Top users and channels*; the rest is summed into `other`, and once `other`
carries bytes the listed names stay fixed so every counter only goes up.

The Redis payload keeps `v: 1`. Its additions are lifetime watch seconds in `totals.watch`, per-user
`{username, seconds}` entries in `users.watch`, per-channel `{channel, seconds}` entries in `channels.watch`, and
the `cap` object when enabled. Watch lists have their own pinned labels. Period totals report bytes out and in.
If the UTF-8 payload exceeds 60 KiB, it omits both watch lists. If it still exceeds 64 KiB, it falls back to
the 0.3.0 payload. Exporter 3.4.0 continues to read the byte metrics from the same fields.

## Notes

- The poll task runs on the `dvr` Celery queue. On Dispatcharr 0.33 the default worker rejects plugin tasks as
  unregistered ([#1460](https://github.com/Dispatcharr/Dispatcharr/issues/1460)); the `dvr` worker works on both
  0.33 and 0.34.
- Usernames and channel names appear in the plugin output and the Exporter metrics. Keep `/metrics` private.

## Storage

Dispatcharr stores `usage.sqlite3` under `/data/plugins/_data/stream-usage/` for a registry install or
`/data/plugins/_data/stream_usage/` for a ZIP import.

Starting in 0.3.1, state lives only in Dispatcharr's plugin data folder. To keep state from an earlier
version, disable the plugin and, if the directory above is still empty, copy the contents of
`/data/plugin_data/stream_usage/` into it. Never copy over a directory that already has state. Without the manual copy,
the plugin starts fresh. After installing and enabling the plugin, restart the
Dispatcharr container so the Celery worker registers plugin tasks.

## Development

```
python3 -m unittest discover -s tests   # no Django or Redis needed
python3 build.py
```

## License

MIT
