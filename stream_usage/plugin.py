"""Persistent sampled traffic accounting for Dispatcharr streams."""
import datetime as dt
import json
import logging
import math
import os
import sqlite3
import time
import uuid
from collections import defaultdict
from decimal import Decimal
from zoneinfo import ZoneInfo

from celery import shared_task

# --- notifier: begin ---
import base64
import hashlib
import json as _notify_json
import smtplib
import ssl
from email.message import EmailMessage
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit
from urllib.request import Request, urlopen


_NOTIFY_SERVICES = {
    'tgram': 'telegram', 'discord': 'discord', 'slack': 'slack',
    'ntfy': 'ntfy', 'ntfys': 'ntfy', 'gotify': 'gotify', 'gotifys': 'gotify',
    'pover': 'pushover', 'json': 'json', 'jsons': 'json', 'mailto': 'email',
}


def _notify_origin(authority, transport):
    authority = unquote(authority)
    if any(c in '/?#@' or c.isspace() or ord(c) < 32 for c in authority):
        raise ValueError
    origin = urlsplit(f'{transport}://{authority}')
    if not origin.hostname or origin.port == 0:
        raise ValueError
    return origin._replace(netloc=origin.netloc.lower())


def _notify_path(path):
    return '/'.join(quote(unquote(part), safe='') for part in path.split('/'))


def _notify_addresses(scheme, value):
    service = _NOTIFY_SERVICES[scheme]
    if service in ('telegram', 'discord', 'slack'):
        parts = tuple(unquote(part) for part in value.split('/'))
        if not all(parts):
            raise ValueError
        if service == 'telegram' and len(parts) >= 2:
            token, *chats = parts
            chats = tuple(dict.fromkeys(chats))
            return (token, *sorted(chats)), [(token, chat) for chat in chats]
        if (service == 'discord' and len(parts) == 2) or (service == 'slack' and len(parts) == 3):
            return parts, [parts]
        raise ValueError
    if service == 'pushover':
        user, sep, token = value.partition('@')
        if not (user and sep and token) or '/' in value or '@' in token:
            raise ValueError
        parts = unquote(user), unquote(token)
    elif service == 'email':
        server, sep, options = value.partition('?')
        auth, at, authority = server.rpartition('@')
        user, colon, password = auth.partition(':')
        query = parse_qs(options, keep_blank_values=True)
        security, = query.get('security', ['starttls'])
        recipients, = query.get('to', [''])
        recipients = tuple(address.strip() for address in recipients.split(','))
        if (not sep or (at and not (user and colon))
                or security not in ('starttls', 'ssl', 'none')
                or not all('@' in address and '\n' not in address and '\r' not in address for address in recipients)):
            raise ValueError
        origin = _notify_origin(authority, 'smtp')
        port = origin.port or {'starttls': 587, 'ssl': 465, 'none': 25}[security]
        parts = origin.hostname, port, unquote(user), unquote(password), recipients, security
    else:
        transport = 'https' if scheme.endswith('s') else 'http'
        authority, slash, path = value.partition('/')
        if scheme == 'ntfy' and not slash and authority:
            transport, authority, slash, path = 'https', 'ntfy.sh', '/', authority
        if not slash or (not path and service != 'json'):
            raise ValueError
        auth, at, host = authority.rpartition('@')
        if at and service != 'ntfy':
            raise ValueError
        origin = _notify_origin(host, transport).geturl()
        if service == 'ntfy':
            user, colon, password = auth.partition(':')
            if '/' in path or (at and not (user and colon)):
                raise ValueError
            parts = origin + '/' + _notify_path(path), unquote(user), unquote(password)
        elif service == 'gotify':
            if '/' in path:
                raise ValueError
            parts = origin + '/message', unquote(path)
        else:
            # Keep the webhook path and query semantics, including escaped delimiters.
            parts = (origin + '/' + quote(path, safe="/%:@!$&'()*+,;=?[]"),)
    return parts, [parts]


def parse_urls(urls_text):
    targets, errors = [], []
    if not isinstance(urls_text, str):
        return targets, ['target 1: invalid target'] if urls_text is not None else errors
    for ordinal, url in enumerate(urls_text.split(), 1):
        scheme, sep, value = url.partition('://')
        scheme = scheme.lower()
        service = _NOTIFY_SERVICES.get(scheme) if sep else None
        if service is None:
            errors.append(f'target {ordinal}: unsupported scheme')
            continue
        label = f'target {ordinal} ({service})'
        try:
            normalized, destinations = _notify_addresses(scheme, value)
        except ValueError:
            errors.append(f'{label}: invalid target')
            continue
        fingerprint = hashlib.sha256(_notify_json.dumps([service, normalized]).encode()).hexdigest()
        for destination in destinations:
            key = fingerprint
            if service == 'telegram':
                key = hashlib.sha256(f'{fingerprint}:{destination[1]}'.encode()).hexdigest()
            targets.append((key, service, label, destination))
    return targets, errors


def _notify_post(url, body, timeout, headers=None):
    if headers is None:
        headers = {'Content-Type': 'application/json'}
        body = _notify_json.dumps(body).encode()
    request = Request(url, data=body, method='POST')
    # Keep authentication headers on the original request if the endpoint redirects.
    for name, value in headers.items():
        request.add_unredirected_header(name, value)
    with urlopen(request, timeout=timeout, context=ssl.create_default_context()):
        pass


def _notify_email(address, subject, text, timeout):
    host, port, user, password, recipients, security = address
    msg = EmailMessage()
    msg['From'] = user or 'dispatcharr@localhost'
    msg['To'] = ', '.join(recipients)
    msg['Subject'] = subject
    msg.set_content(text)
    if security == 'ssl':
        connection = smtplib.SMTP_SSL(host, port, timeout=timeout, context=ssl.create_default_context())
    else:
        connection = smtplib.SMTP(host, port, timeout=timeout)
    with connection as smtp:
        if security == 'starttls':
            smtp.starttls(context=ssl.create_default_context())
        if user:
            smtp.login(user, password)
        try:
            refused = smtp.send_message(msg)
        except smtplib.SMTPRecipientsRefused as error:
            refused = error.recipients
        if refused:
            code, _ = next(iter(refused.values()))
            raise smtplib.SMTPResponseException(code, b'')


def _notify_send(target, subject, text, timeout):
    _, service, _, address = target
    message = f'{subject}\n{text}' if subject else text
    if service == 'telegram':
        token, chat = address
        url = f'https://api.telegram.org/bot{quote(token, safe=":")}/sendMessage'
        for start in range(0, max(1, len(message)), 3900):
            _notify_post(url, {'chat_id': chat, 'text': message[start:start + 3900]}, timeout)
    elif service == 'discord':
        url = 'https://discord.com/api/webhooks/' + '/'.join(quote(part, safe='') for part in address)
        for start in range(0, max(1, len(message)), 1900):
            _notify_post(url, {'content': message[start:start + 1900]}, timeout)
    elif service == 'slack':
        url = 'https://hooks.slack.com/services/' + '/'.join(quote(part, safe='') for part in address)
        _notify_post(url, {'text': message}, timeout)
    elif service == 'ntfy':
        url, user, password = address
        headers = {'Content-Type': 'text/plain; charset=utf-8', 'Title': ' '.join(subject.splitlines()).encode()}
        if user:
            headers['Authorization'] = b'Basic ' + base64.b64encode(f'{user}:{password}'.encode())
        _notify_post(url, text.encode(), timeout, headers)
    elif service == 'gotify':
        url, token = address
        headers = {'Content-Type': 'application/json', 'X-Gotify-Key': token}
        _notify_post(url, _notify_json.dumps({'title': subject, 'message': text}).encode(), timeout, headers)
    elif service == 'pushover':
        user, token = address
        body = urlencode({'user': user, 'token': token, 'title': subject, 'message': text}).encode()
        _notify_post('https://api.pushover.net/1/messages.json', body, timeout,
                     {'Content-Type': 'application/x-www-form-urlencoded'})
    elif service == 'json':
        _notify_post(address[0], {'title': subject, 'body': text, 'type': 'info'}, timeout)
    elif service == 'email':
        _notify_email(address, subject, text, timeout)


def _notify_target(target, subject, text, timeout=20):
    try:
        _notify_send(target, subject, text, timeout)
        return None
    except HTTPError as error:
        reason = f'HTTP {error.code}' if isinstance(error.code, int) and 100 <= error.code <= 599 else 'connection failed'
    except smtplib.SMTPResponseException as error:
        code = error.smtp_code
        reason = f'SMTP error {code}' if isinstance(code, int) and 100 <= code <= 599 else 'connection failed'
    except Exception as error:
        # urllib wraps some transport errors in URLError. Inspect the type only.
        cause = getattr(error, 'reason', error)
        if isinstance(cause, TimeoutError):
            reason = 'timed out'
        elif isinstance(cause, ssl.SSLError):
            reason = 'TLS error'
        else:
            reason = 'connection failed'
    return f'{target[2]}: {reason}'


def notify(urls_text, subject, text, timeout=20):
    targets, errors = parse_urls(urls_text)
    for target in targets:
        error = _notify_target(target, subject, text, timeout)
        if error:
            errors.append(error)
    return errors
# --- notifier: end ---

KEY = 'stream_usage'
TASK = 'stream_usage.poll'
DB_NAME = 'usage.sqlite3'
REDIS_KEY = 'stream_usage:prometheus:latest'
LOCK_KEY = 'stream_usage:poll:lock'
LOCK_SECONDS = 600   # a poll that loses the lock rolls back instead of committing (see _owns)
NOTIFY_LOCK_KEY = 'stream_usage:notify:lock'
NOTIFY_LOCK_SECONDS = 120
NOTIFY_RETRY_SECONDS = 600
logger = logging.getLogger(__name__)
FIELDS = [
    {'id': 'poll_enabled', 'label': 'Enable polling', 'type': 'boolean', 'default': True},
    {'id': 'poll_seconds', 'label': 'Poll seconds', 'type': 'number', 'default': 60},
    {'id': 'timezone', 'label': 'Timezone', 'type': 'string', 'default': '',
     'help_text': 'IANA name, e.g. Europe/Berlin. Blank uses Dispatcharr\'s System Settings time zone, else UTC.'},
    {'id': 'hourly_days', 'label': 'Hourly retention days', 'type': 'number', 'default': 62},
    {'id': 'daily_days', 'label': 'Daily retention days', 'type': 'number', 'default': 400},
    {'id': 'top_n', 'label': 'Top users and channels', 'type': 'number', 'default': 5},
    {'id': 'publish_exporter', 'label': 'Publish for Exporter', 'type': 'boolean', 'default': False},
    {'id': 'monthly_cap_gb', 'label': 'Monthly cap (GB)', 'type': 'number', 'default': 0,
     'help_text': 'Sampled streaming traffic in decimal GB. 0 disables the cap.'},
    {'id': 'cap_warn_percent', 'label': 'Cap warning percent', 'type': 'number', 'default': 80},
    {'id': 'cap_direction', 'label': 'Cap traffic direction', 'type': 'select', 'default': 'both',
     'options': [{'value': 'both', 'label': 'Both'}, {'value': 'out', 'label': 'Outbound'},
                 {'value': 'in', 'label': 'Inbound'}]},
    {'id': 'min_watch_seconds', 'label': 'Minimum watch seconds', 'type': 'number', 'default': 0},
    {'id': 'notify_urls', 'label': 'Notification URLs', 'type': 'string', 'input_type': 'password', 'default': '',
     'help_text': 'Separate URLs with spaces. Formats: tgram://, discord://, slack://, ntfy[s]://, '
                  'gotify[s]://, pover://, json[s]://, mailto://. See the README for syntax.'},
    {'id': 'server_label', 'label': 'Server label', 'type': 'string', 'default': '',
     'help_text': 'Name used in alerts. Blank uses the hostname.'},
]
ACTIONS = [
    {'id': 'show_usage', 'label': 'Show usage', 'button_label': 'Show'},
    {'id': 'usage', 'label': 'Usage API', 'button_label': 'Get JSON'},
    {'id': 'status', 'label': 'Status', 'button_label': 'Status'},
    {'id': 'test_alert', 'label': 'Test alert', 'button_label': 'Send'},
    {'id': 'apply_schedule', 'label': 'Apply schedule', 'button_label': 'Apply'},
    {'id': 'reset', 'label': 'Reset counters', 'button_label': 'Reset', 'button_color': 'red',
     'confirm': {'required': True, 'title': 'Reset usage?', 'message': 'Delete all collected stream usage history?'}},
    {'id': 'reload_dispatcharr', 'label': 'Reload Dispatcharr', 'button_label': 'Reload', 'button_color': 'orange',
     'confirm': {'required': True, 'title': 'Reload Dispatcharr?', 'message': 'Running plugin jobs stop and streams reconnect.'}},
]


def _text(value):
    return value.decode('utf-8', 'replace') if isinstance(value, bytes) else str(value)


def _field(data, name, default=''):
    return _text(data.get(name, data.get(name.encode(), default)))


def _integer(value):
    try:
        return max(0, int(value))
    except (ValueError, TypeError, OverflowError):
        return 0


def _number(value, default):
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (ValueError, TypeError, OverflowError):
        return default


def _size(n):
    for unit, scale in (('TB', 1e12), ('GB', 1e9), ('MB', 1e6), ('KB', 1e3)):
        if n >= scale:
            return f'{n / scale:.1f} {unit}'
    return f'{n} B'


def _duration(seconds):
    hours, minutes = divmod(int(seconds) // 60, 60)
    return f'{hours}h {minutes:02d}m' if hours else f'{minutes}m'


def _epoch(value):
    try:
        return int(float(value))
    except (ValueError, TypeError):
        return 0


def _tz(settings):
    name = settings.get('timezone')
    if not name:
        # Dispatcharr keeps its System Settings zone in CoreSettings; Django's TIME_ZONE is always UTC on 0.34.
        try:
            from core.models import CoreSettings
            name = CoreSettings.get_system_time_zone()
        except Exception:
            try:
                from django.conf import settings as django_settings
                name = django_settings.TIME_ZONE
            except Exception:
                name = 'UTC'
    try:
        return ZoneInfo(name or 'UTC')
    except Exception:
        return ZoneInfo('UTC')


def _data_dir():
    try:
        from apps.plugins.loader import PluginManager
        plugin = PluginManager.get().get_plugin(KEY)
    except Exception:
        logger.debug("Could not look up Dispatcharr plugin storage", exc_info=True)
    else:
        if plugin and plugin.data_dir:
            return plugin.data_dir

    # Before discovery, use the same parent directory and storage slug as the loader.
    from apps.plugins.models import PluginConfig
    cfg = PluginConfig.objects.filter(key=KEY).first()
    slug = cfg.slug if cfg else None
    if not isinstance(slug, str) or slug in ("", ".", "..") or os.path.basename(slug) != slug:
        slug = KEY
    plugins_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(plugins_dir, "_data", slug)


def _connect(data_dir=None):
    data_dir = data_dir or _data_dir()
    os.makedirs(data_dir, exist_ok=True)
    con = sqlite3.connect(os.path.join(data_dir, DB_NAME), timeout=30, isolation_level=None)
    con.execute('PRAGMA journal_mode=WAL')
    con.executescript('''
    CREATE TABLE IF NOT EXISTS snapshots (key TEXT PRIMARY KEY, value INTEGER NOT NULL, seen INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS samples (ts INTEGER, direction TEXT, user TEXT, channel TEXT, amount INTEGER);
    CREATE INDEX IF NOT EXISTS samples_ts ON samples(ts);
    CREATE TABLE IF NOT EXISTS hourly (hour INTEGER, direction TEXT, user TEXT, channel TEXT, amount INTEGER,
       PRIMARY KEY(hour,direction,user,channel));
    CREATE TABLE IF NOT EXISTS daily (day TEXT, direction TEXT, user TEXT, channel TEXT, amount INTEGER,
       PRIMARY KEY(day,direction,user,channel));
    CREATE TABLE IF NOT EXISTS lifetime (direction TEXT, user TEXT, channel TEXT, amount INTEGER,
       PRIMARY KEY(direction,user,channel));
    CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS viewers (key TEXT PRIMARY KEY, users TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS watch_pending (key TEXT PRIMARY KEY, seconds INTEGER, qualified INTEGER, seen INTEGER);
    ''')
    return con


def _settings():
    from apps.plugins.models import PluginConfig
    cfg = PluginConfig.objects.filter(key=KEY).first()
    result = {f['id']: f['default'] for f in FIELDS}
    if cfg and cfg.settings:
        result.update(cfg.settings)
    return result, bool(cfg and cfg.enabled)


def _redis():
    from core.utils import RedisClient
    return RedisClient.get_client()


def _lock(redis, key=LOCK_KEY, seconds=LOCK_SECONDS):
    token = uuid.uuid4().hex
    if not redis.set(key, token, nx=True, ex=seconds):
        return None
    return token


def _owns(redis, token, key=LOCK_KEY):
    return _text(redis.get(key) or b'') == token


def _unlock(redis, token, key=LOCK_KEY):
    redis.eval("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) end return 0", 1, key, token)


def _scan(redis):
    """One SCAN pass; read only live client, channel and VOD hashes."""
    found = {}
    timeshift = {}
    timeshift_users = {}
    for raw in redis.scan_iter(match='*', count=1000):
        key = _text(raw)
        parts = key.split(':')
        if ((len(parts) == 5 and parts[0] in ('live', 'ts_proxy') and parts[1] == 'channel' and parts[3] == 'clients')
                or (len(parts) == 4 and parts[0] in ('live', 'ts_proxy') and parts[1] == 'channel' and parts[3] == 'metadata')
                or (parts[0] == 'timeshift' and len(parts) in (4, 5) and parts[1] == 'channel'
                    and parts[3] in ('metadata', 'clients'))
                or key.startswith('vod_persistent_connection:')):
            data = redis.hgetall(raw) or {}
            if not data:
                continue
            if parts[0] == 'timeshift':
                if len(parts) == 4:
                    timeshift[key] = data
                elif len(parts) == 5:
                    timeshift_users.setdefault(parts[2], set()).add(_field(data, 'user_id', '0'))
            elif key.startswith('vod_persistent_connection:'):
                found[key] = (_integer(_field(data, 'bytes_sent', 0)), 'out', _field(data, 'user_id', '0'),
                              _field(data, 'content_name', 'VOD'), _field(data, 'created_at', '0'))
            elif parts[3] == 'clients':
                # last_active: HLS clients never grow bytes_sent (0.34.1 serves segments uncounted) but are touched.
                found[key] = (_integer(_field(data, 'bytes_sent', 0)), 'out', _field(data, 'user_id', '0'), parts[2],
                              _field(data, 'connected_at', '0'), _epoch(_field(data, 'last_active', 0)))
            else:
                found[key] = (_integer(_field(data, 'total_bytes', 0)), 'in', '', parts[2],
                              _field(data, 'init_time', '0'))
    for key, data in timeshift.items():
        session = key.split(':')[2]
        channel = _field(data, 'channel_uuid') or _field(data, 'channel_name', 'Catch-up')
        # Catch-up has one byte counter per channel, so bytes go to a user only when one user is watching.
        viewers = timeshift_users.get(session, set())
        found[key] = (_integer(_field(data, 'total_bytes', 0)), 'out', ','.join(sorted(viewers)) or 'shared',
                      channel, _field(data, 'init_time', '0'))
    return found


def _names(found):
    ids = {_integer(i) for v in found.values() if v[2] and v[2] != 'shared' for i in v[2].split(',')}
    uuids = set()
    for key, value in found.items():
        if key.startswith(('live:channel:', 'ts_proxy:channel:', 'timeshift:channel:')):
            try:
                uuids.add(str(uuid.UUID(value[3])))
            except (ValueError, TypeError, AttributeError):
                pass
    users, channels = {'shared': 'shared'}, {}
    try:
        from apps.accounts.models import User
        users.update({str(x['id']): x['username'] for x in User.objects.filter(id__in=ids).values('id', 'username')})
    except Exception:
        pass
    try:
        from apps.channels.models import Channel
        channels = {str(x['uuid']): x['name'] for x in Channel.objects.filter(uuid__in=uuids).values('uuid', 'name')}
    except Exception:
        pass
    return users, channels


def _add(con, ts, direction, user, channel, amount, tz, sample=True):
    if amount <= 0:
        return
    hour = ts // 3600 * 3600
    day = dt.datetime.fromtimestamp(ts, tz).date().isoformat()
    if sample:
        con.execute('INSERT INTO samples VALUES (?,?,?,?,?)', (ts, direction, '', '', amount))
    for table, cols, vals in (
        ('hourly', 'hour,direction,user,channel', (hour, direction, user, channel)),
        ('daily', 'day,direction,user,channel', (day, direction, user, channel)),
        ('lifetime', 'direction,user,channel', (direction, user, channel))):
        marks = ','.join('?' for _ in vals)
        con.execute(f'INSERT INTO {table} ({cols},amount) VALUES ({marks},?) ON CONFLICT DO UPDATE SET amount=amount+excluded.amount', (*vals, amount))


def _apply(con, found, ts, settings, still_owner=lambda: True):
    users, channels = _names(found)
    tz = _tz(settings)
    minimum = math.ceil(max(0, _number(settings.get('min_watch_seconds'), 0)))
    poll_totals = defaultdict(int)
    with con:
        # Snapshots are read and written in one write transaction, so overlapping polls run one after the other.
        con.execute('BEGIN IMMEDIATE')
        previous, last_seen = {}, {}
        for snap, value, seen in con.execute('SELECT key,value,seen FROM snapshots'):
            previous[snap], last_seen[snap] = value, seen
        seen_by = dict(con.execute('SELECT key,users FROM viewers'))
        con.execute('DELETE FROM watch_pending WHERE seen < ?', (ts - 86400,))
        pending = {key: (seconds, qualified) for key, seconds, qualified
                   in con.execute('SELECT key,seconds,qualified FROM watch_pending')} if minimum else {}
        # First poll after install or reset: baseline running sessions, count only traffic seen from now on.
        first = con.execute("SELECT 1 FROM meta WHERE key='last_poll'").fetchone() is None
        # Watch time per poll is capped at two intervals, so a stopped worker doesn't credit the whole gap.
        cap = 2 * max(15, min(3600, _integer(settings.get('poll_seconds', 60))))
        for key, (value, direction, uid, channel, started, *touched) in found.items():
            # Start time distinguishes a new session reusing the same Redis key, so within one key the counter only
            # grows; a lower value is a stale read from an overlapping poll and adds nothing.
            snap_key = key + '@' + started
            old = previous.get(snap_key)
            delta = 0 if first else value if old is None else max(0, value - old)
            viewers = uid.split(',') if key.startswith('timeshift:') else [uid]
            active = touched[0] if touched else 0
            if active:
                con.execute('INSERT INTO snapshots VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=MAX(value,excluded.value),seen=excluded.seen',
                            (snap_key + '#active', active, ts))
            if direction == 'out':
                watched = 0
                if not first and (delta > 0 or active > previous.get(snap_key + '#active', 0)):
                    # HLS can advance its last-active time without moving any counted bytes.
                    since = last_seen.get(snap_key) or _epoch(started)
                    watched = min(cap, max(0, ts - since)) if since else 0
                for viewer in viewers:
                    credit = watched
                    if minimum:
                        # Use the viewer ID so two accounts with the same display label remain independent.
                        watch_key = snap_key + '|' + viewer
                        seconds, qualified = pending.pop(watch_key, (0, 0))
                        if not qualified:
                            seconds += watched
                            qualified = int(seconds >= minimum)
                            credit = seconds if qualified else 0
                        if seconds:
                            con.execute('INSERT OR REPLACE INTO watch_pending VALUES (?,?,?,?)',
                                        (watch_key, seconds, qualified, ts))
                    _add(con, ts, 'watch', users.get(viewer, 'anonymous'), channels.get(channel, channel), credit, tz,
                         sample=False)
            if key.startswith('timeshift:'):
                # One counter per catch-up channel: bytes go to a user only if that same single user was there last poll.
                con.execute('INSERT INTO viewers VALUES (?,?) ON CONFLICT(key) DO UPDATE SET users=excluded.users', (snap_key, uid))
                uid = uid if ',' not in uid and seen_by.get(snap_key, uid) == uid else 'shared'
                if old is None and not first:
                    uid = 'shared'
                value = max(value, old or 0)
            _add(con, ts, direction, users.get(uid, 'anonymous') if direction == 'out' else '',
                 channels.get(channel, channel), delta, tz, sample=False)
            poll_totals[direction] += delta
            con.execute('INSERT INTO snapshots VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=MAX(value,excluded.value),seen=excluded.seen',
                        (snap_key, value, ts))
        for direction, amount in poll_totals.items():
            if amount:
                con.execute('INSERT INTO samples VALUES (?,?,?,?,?)', (ts, direction, '', '', amount))
        # Keep vanished sessions a day so a session that reappears is not counted from zero.
        con.execute('DELETE FROM snapshots WHERE seen < ?', (ts - 86400,))
        con.execute('DELETE FROM viewers WHERE key NOT IN (SELECT key FROM snapshots)')
        con.executemany('DELETE FROM watch_pending WHERE key=?',
                        ((key,) for key, (_, qualified) in pending.items() if not qualified))
        con.execute('DELETE FROM samples WHERE ts < ?', (ts - max(1, _integer(settings.get('hourly_days'))) * 86400,))
        con.execute('DELETE FROM hourly WHERE hour < ?', (ts - max(1, _integer(settings.get('hourly_days'))) * 86400,))
        cutoff = (dt.datetime.fromtimestamp(ts, tz).date() - dt.timedelta(days=max(1, _integer(settings.get('daily_days'))))).isoformat()
        con.execute('DELETE FROM daily WHERE day < ?', (cutoff,))
        con.execute("INSERT INTO meta VALUES ('last_poll',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(ts),))
        if not still_owner():
            raise RuntimeError('poll lock lost; rolled back')
        con.execute("INSERT INTO meta VALUES ('sessions',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(sum(1 for item in found.values() if item[1] == 'out')),))


def _periods(ts, tz):
    local = dt.datetime.fromtimestamp(ts, tz)
    midnight = dt.datetime.combine(local.date(), dt.time(), tz)
    month = midnight.replace(day=1)
    return {'hour': ts-3600, 'today': int(midnight.timestamp()), 'week': ts-7*86400,
            'month': int(month.timestamp())}


def _period_bytes(con, settings, name, start, now, tz):
    # Daily archive supports calendar periods beyond hourly retention.
    if name == 'month' and start < now - max(1, _integer(settings.get('hourly_days'))) * 86400:
        rows = con.execute('SELECT direction,SUM(amount) FROM daily WHERE day>=? GROUP BY direction',
                           (dt.datetime.fromtimestamp(start, tz).date().isoformat(),))
    else:
        rows = con.execute('SELECT direction,SUM(amount) FROM samples WHERE ts>=? GROUP BY direction', (start,))
    values = dict(rows)
    return {'out': values.get('out', 0), 'in': values.get('in', 0)}


def _monthly_cap(settings, month_bytes, now, month_start, tz):
    limit = _integer(Decimal(str(_number(settings.get('monthly_cap_gb'), 0))) * 10**9)
    if not limit:
        return None
    direction = settings.get('cap_direction')
    used = month_bytes[direction] if direction in ('in', 'out') else sum(month_bytes.values())
    threshold = max(0, min(100, _number(settings.get('cap_warn_percent'), 80)))
    warn = math.ceil(limit * Decimal(str(threshold)) / 100)
    elapsed = now - month_start
    projected = None
    if elapsed >= 86400:
        start = dt.datetime.fromtimestamp(month_start, tz).date()
        next_start = (start + dt.timedelta(days=32)).replace(day=1)
        next_month = dt.datetime.combine(next_start, dt.time(), tz)
        month_seconds = int(next_month.timestamp()) - month_start
        projected = used * month_seconds // elapsed
    if used >= limit:
        state, code = 'over', 3
    elif used >= warn:
        state, code = 'warn', 2
    elif projected is not None and projected > limit:
        state, code = 'pace', 1
    else:
        state, code = 'ok', 0
    return {'limit_bytes': limit, 'warn_bytes': warn, 'used_bytes': used, 'percent': 100 * used / limit,
            'projected_bytes': projected, 'state': state, 'state_code': code}


def _usage(con, settings, params=None, now=None):
    params = params or {}
    now = int(time.time() if now is None else now)
    tz = _tz(settings)
    starts = _periods(now, tz)
    periods = {name: _period_bytes(con, settings, name, start, now, tz) for name, start in starts.items()}
    top = max(1, min(100, _integer(params.get('top', settings.get('top_n', 5)))))
    month_start = starts['month']
    by = {}
    for field in ('user', 'channel'):
        rows = con.execute(f'''SELECT {field}, direction, SUM(amount) FROM hourly WHERE hour>=? AND {field}!=''
                             GROUP BY {field},direction''', (month_start,))
        grouped = defaultdict(lambda: {'out': 0, 'in': 0, 'watch': 0})
        for label, direction, amount in rows:
            grouped[label][direction] = amount
        by[field] = [{'name': name, **counts} for name, counts in
                     sorted(grouped.items(), key=lambda x: (-(x[1]['out'] + x[1]['in']), -x[1]['watch'], x[0]))[:top]]
    # Every user's bytes out and watch seconds for today and this month, from the daily archive (calendar days in tz).
    today = dt.datetime.fromtimestamp(now, tz).date()
    users = {}
    for name, since in (('today', today), ('month', today.replace(day=1))):
        totals = defaultdict(lambda: {'out': 0, 'watch': 0})
        for user, direction, amount in con.execute('''SELECT user, direction, SUM(amount) FROM daily WHERE day>=? AND user!=''
                                                      AND direction IN ('out','watch') GROUP BY user,direction''', (since.isoformat(),)):
            totals[user][direction] = amount
        users[name] = dict(sorted(totals.items()))
    result = {'v': 1, 'generated': now, 'tz': str(tz), 'periods': periods,
              'by_user': by['user'], 'by_channel': by['channel'], 'users': users}
    cap = _monthly_cap(settings, periods['month'], now, month_start, tz)
    if cap is not None:
        result['cap'] = cap
    if 'hours' in params:
        hours = max(1, min(1488, _integer(params['hours'])))
        first = now // 3600 * 3600 - (hours-1)*3600
        buckets = defaultdict(lambda: {'out': 0, 'in': 0, 'watch': 0})
        for hour, direction, amount in con.execute('SELECT hour,direction,SUM(amount) FROM hourly WHERE hour>=? GROUP BY hour,direction', (first,)):
            buckets[hour][direction] = amount
        result['series'] = [{'hour': h, **buckets[h]} for h in range(first, first+hours*3600, 3600)]
    return result


def _bounded_lifetime(con, column, label, direction, top):
    rows = list(con.execute(f"SELECT {column},SUM(amount) FROM lifetime WHERE direction=? AND {column}!='' GROUP BY {column} ORDER BY SUM(amount) DESC, {column}",
                            (direction,)))
    pin_key = f'pinned_{column}_{direction}'
    other_key = f'other_{column}_{direction}'
    old = con.execute('SELECT value FROM meta WHERE key=?', (pin_key,)).fetchone()
    old_other = con.execute('SELECT value FROM meta WHERE key=?', (other_key,)).fetchone()
    pinned = json.loads(old[0]) if old else []
    # New labels can be admitted while other has never carried usage. Once it
    # has, membership is fixed so its counter cannot decrease.
    if not old or not old_other or _integer(old_other[0]) == 0:
        pinned += [name for name, _ in rows if name not in pinned and name != 'other'][:max(0, top - len(pinned))]
    amounts = dict(rows)
    metric = 'seconds' if direction == 'watch' else 'bytes'
    result = [{label: name, metric: amounts.get(name, 0)} for name in pinned]
    other = sum(amount for name, amount in rows if name not in pinned)
    if other:
        result.append({label: 'other', metric: other})
    con.execute('INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                (pin_key, json.dumps(pinned)))
    con.execute('INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                (other_key, str(other)))
    return result


def _publish(redis, con, settings, ts):
    if not settings.get('publish_exporter'):
        redis.delete(REDIS_KEY)
        return
    usage = _usage(con, settings, now=ts)
    totals = dict(con.execute('SELECT direction,SUM(amount) FROM lifetime GROUP BY direction'))
    top = max(1, min(100, _integer(settings.get('top_n', 5))))
    users, channels = {}, {}
    for direction in ('out', 'in', 'watch'):
        users[direction] = _bounded_lifetime(con, 'user', 'username', direction, top)
        channels[direction] = _bounded_lifetime(con, 'channel', 'channel', direction, top)
    con.commit()
    payload = {'v': 1, 'generated': ts, 'last_poll': ts,
               'totals': {direction: totals.get(direction, 0) for direction in ('out', 'in', 'watch')},
               'periods': usage['periods'], 'users': users, 'channels': channels}
    if 'cap' in usage:
        payload['cap'] = usage['cap']
    raw = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    if len(raw) > 60 * 1024:
        del users['watch'], channels['watch']
        logger.warning('Exporter payload exceeds 60 KiB; omitted watch lists.')
        raw = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    if len(raw) > 64 * 1024:
        del payload['totals']['watch']
        payload.pop('cap', None)
        raw = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    redis.set(REDIS_KEY, raw)


def _cap_summary(cap):
    line = f"{_size(cap['used_bytes'])} of {_size(cap['limit_bytes'])} ({cap['percent']:.0f}%)"
    if cap['projected_bytes'] is not None:
        line += f", on pace for {_size(cap['projected_bytes'])}"
    return line


def _server_label(settings):
    from socket import gethostname
    return (settings.get('server_label') or '').strip() or gethostname()


def _save_notification_state(con, delivered, retry_after):
    con.executemany('INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                    [('cap_delivered', json.dumps(delivered)), ('cap_retry_after', json.dumps(retry_after))])


def _notify_cap(redis, settings, ts, data_dir):
    token = _lock(redis, NOTIFY_LOCK_KEY, NOTIFY_LOCK_SECONDS)
    if not token:
        return
    try:
        con = _connect(data_dir)
        try:
            _deliver_cap(con, redis, token, settings, ts)
        finally:
            con.close()
    finally:
        _unlock(redis, token, NOTIFY_LOCK_KEY)


def _deliver_cap(con, redis, token, settings, ts):
    targets, errors = parse_urls(settings.get('notify_urls'))
    targets = {target[0]: target for target in targets}
    for error in errors:
        logger.warning('%s', error)

    def owns():
        return _owns(redis, token, NOTIFY_LOCK_KEY)

    with con:
        con.execute('BEGIN IMMEDIATE')
        if not owns():
            return
        meta = dict(con.execute("SELECT key,value FROM meta WHERE key IN ('last_poll','cap_delivered','cap_retry_after')"))
        now = max(ts, _integer(meta.get('last_poll')))
        tz = _tz(settings)
        month_start = _periods(now, tz)['month']
        month_bytes = _period_bytes(con, settings, 'month', month_start, now, tz)
        cap = _monthly_cap(settings, month_bytes, now, month_start, tz)
        delivered = json.loads(meta.get('cap_delivered', '{}'))
        retry_after = json.loads(meta.get('cap_retry_after', '{}'))
        removed = (delivered.keys() | retry_after.keys()) - targets.keys()
        if removed:
            for key in removed:
                delivered.pop(key, None)
                retry_after.pop(key, None)
            if owns():
                _save_notification_state(con, delivered, retry_after)

    if cap is None or not targets:
        return
    state = cap['state']
    subject = f"{_server_label(settings)}: Stream Usage cap {state}"
    body = _cap_summary(cap)
    if cap['projected_bytes'] is None:
        body += ', projection unavailable in the first 24 hours'
    for key, target in targets.items():
        if delivered.get(key, 'ok') == state or time.time() < retry_after.get(key, 0):
            continue
        with con:
            con.execute('BEGIN IMMEDIATE')
            if not owns() or not con.execute("SELECT 1 FROM meta WHERE key='last_poll'").fetchone():
                return
            # Reserve before making the request so a new lock owner skips an in-flight destination.
            reservation = time.time() + NOTIFY_RETRY_SECONDS
            retry_after[key] = reservation
            _save_notification_state(con, delivered, retry_after)
        if not owns():
            return
        error = _notify_target(target, subject, body)
        if error:
            logger.warning('%s', error)
        with con:
            con.execute('BEGIN IMMEDIATE')
            stored = con.execute("SELECT value FROM meta WHERE key='cap_retry_after'").fetchone()
            if not owns() or not stored or json.loads(stored[0]).get(key) != reservation:
                return
            if error:
                retry_after[key] = time.time() + NOTIFY_RETRY_SECONDS
            else:
                delivered[key] = state
                del retry_after[key]
            _save_notification_state(con, delivered, retry_after)


def poll(settings=None, redis=None, now=None):
    settings = settings or _settings()[0]
    redis = redis or _redis()
    token = _lock(redis)
    if not token:
        return 'locked'
    try:
        ts = int(time.time() if now is None else now)
        t0 = time.time()
        found = _scan(redis)
        scan_ms = int((time.time() - t0) * 1000)
        data_dir = _data_dir()
        con = _connect(data_dir)
        try:
            _apply(con, found, ts, settings, lambda: _owns(redis, token))
            _publish(redis, con, settings, ts)
            for name, ms in (('scan_ms', scan_ms), ('poll_ms', int((time.time() - t0) * 1000))):
                con.execute("INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (name, str(ms)))
            notify_cap = settings.get('notify_urls') or con.execute(
                "SELECT 1 FROM meta WHERE key IN ('cap_delivered','cap_retry_after') AND value!='{}'").fetchone()
        finally:
            con.close()
    finally:
        _unlock(redis, token)
    if notify_cap:
        try:
            _notify_cap(redis, settings, ts, data_dir)
        except Exception:
            logger.warning('Cap notification processing failed.')
    return len(found)


@shared_task(name=TASK)
def scheduled_poll():
    settings, enabled = _settings()
    if enabled and settings.get('poll_enabled'):
        return poll(settings)
    return 'disabled'


def _schedule(settings):
    from django_celery_beat.models import IntervalSchedule, PeriodicTask
    seconds = max(15, min(3600, _integer(settings.get('poll_seconds', 60))))
    interval, _ = IntervalSchedule.objects.get_or_create(every=seconds, period=IntervalSchedule.SECONDS)
    PeriodicTask.objects.update_or_create(name='Stream Usage poll', defaults={
        # dvr queue: on Dispatcharr 0.33 the default worker rejects plugin tasks as unregistered (fixed in 0.34, #1460).
        'task': TASK, 'interval': interval, 'crontab': None, 'enabled': bool(settings.get('poll_enabled')), 'queue': 'dvr'})
    return f'Poll every {seconds} seconds on dvr queue.'


class Plugin:
    name = 'Stream Usage'
    version = '0.3.1'
    description = 'Track sampled streaming traffic and watch time by user and channel.'
    author = 'funkasaur'
    license = 'MIT'
    help_url = 'https://github.com/funkasaur/dispatcharr-stream-usage'
    repo_url = 'https://github.com/funkasaur/dispatcharr-stream-usage'
    manifest_version = 2
    min_dispatcharr_version = 'v0.34.0'
    # background_tasks: Celery beat poll; proxy_internals: proxy session hashes in Redis; user_data: usernames;
    # subprocess: pgrep for the Reload Dispatcharr action;
    # outbound_network: send optional cap alerts and test alerts.
    capabilities = ['background_tasks', 'proxy_internals', 'user_data', 'subprocess', 'outbound_network']
    fields = FIELDS
    actions = ACTIONS

    def run(self, action, params, context):
        settings = {f['id']: f['default'] for f in FIELDS}
        settings.update(context.get('settings') or {})
        if action == 'apply_schedule':
            return {'status': 'ok', 'message': _schedule(settings)}
        if action == 'test_alert':
            urls = settings.get('notify_urls') or ''
            if isinstance(urls, str) and not urls.strip():
                return {'status': 'warning', 'message': 'Configure at least one notification URL.'}
            errors = notify(urls, f'{_server_label(settings)}: Stream Usage test alert', 'Test notification.')
            for error in errors:
                logger.warning('%s', error)
            if errors:
                return {'status': 'warning', 'message': '\n'.join(errors)}
            return {'status': 'ok', 'message': 'Test alert sent.'}
        if action == 'reload_dispatcharr':
            import signal
            import subprocess
            import threading
            pid = (subprocess.run(['pgrep', '-o', 'uwsgi'], capture_output=True, text=True).stdout or '').strip()
            if not pid:
                return {'status': 'warning', 'message': 'No uWSGI master found; restart the container instead.'}
            def reload_later():
                time.sleep(2)
                os.kill(int(pid), signal.SIGHUP)
            threading.Thread(target=reload_later, daemon=True).start()
            return {'status': 'ok', 'message': 'Dispatcharr reload queued.'}
        data_dir = context.get('data_dir') or _data_dir()
        if action == 'reset':
            redis = _redis()
            token = _lock(redis)
            if not token:
                return {'status': 'warning', 'message': 'Poll in progress; retry.'}
            try:
                con = _connect(data_dir)
                with con:
                    con.execute('BEGIN IMMEDIATE')   # all tables or none (connection is in autocommit mode)
                    for table in ('snapshots', 'samples', 'hourly', 'daily', 'lifetime', 'meta', 'viewers', 'watch_pending'):
                        con.execute(f'DELETE FROM {table}')
                con.close()
                redis.delete(REDIS_KEY)
            finally:
                _unlock(redis, token)
            return {'status': 'ok', 'message': 'Usage counters reset.'}
        con = _connect(data_dir)
        try:
            if action == 'status':
                meta = dict(con.execute('SELECT key,value FROM meta'))
                return {'status': 'ok', 'message': f"Last poll: {meta.get('last_poll', 'never')}; sessions: {meta.get('sessions', '0')}; poll {meta.get('poll_ms', '?')} ms, scan {meta.get('scan_ms', '?')} ms; database: {os.path.getsize(os.path.join(data_dir, DB_NAME))} bytes"}
            if action in ('usage', 'show_usage'):
                result = _usage(con, settings, params)
                if action == 'usage':
                    return result
                labels = {'hour': 'Last hour', 'today': 'Today', 'week': 'Last 7 days', 'month': 'This month'}
                lines = [f"{labels[name]}: out {_size(v['out'])} / in {_size(v['in'])}" for name, v in result['periods'].items()]
                if 'cap' in result:
                    lines.append('Cap: ' + _cap_summary(result['cap']))
                for category, key in (('Users this month', 'by_user'), ('Channels this month', 'by_channel')):
                    lines.append(category + ': ' + (', '.join(f"{x['name']} {_size(x['out'] + x['in'])}"
                                                              + (f" ({_duration(x['watch'])})" if x['watch'] else '')
                                                              for x in result[key][:5]) or 'none'))
                return {'status': 'ok', 'message': '\n'.join(lines)}
        finally:
            con.close()
        return {'status': 'error', 'message': f'Unknown action: {action}'}
