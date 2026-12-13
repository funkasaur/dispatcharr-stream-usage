"""Stream Usage accounting tests; no Django or Redis server required."""
import datetime as dt
import hashlib
import importlib.util
import json
import pathlib
import sys
import tempfile
import types
import unittest
from contextlib import closing
from urllib.parse import parse_qs
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from exporter_v340 import collect_metrics

celery = types.ModuleType('celery')
celery.shared_task = lambda *a, **kw: (lambda fn: fn)
sys.modules.setdefault('celery', celery)
path = pathlib.Path(__file__).resolve().parents[1] / 'stream_usage/plugin.py'
spec = importlib.util.spec_from_file_location('stream_usage_test', path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

NOTIFIER_SHA256 = '3726817ef2e680d6e8b66cd68745432db87a4bd1166bbd2fb03072ba485d80ad'


class Redis:
    def __init__(self):
        self.data = {}
        self.hashes = {}
        self.locked = False
        self.now = 0
        self.expires = {}

    def set(self, key, value, nx=False, ex=None):
        if nx and (self.locked or self.get(key) is not None):
            return False
        self.data[key] = value
        if ex is not None:
            self.expires[key] = self.now + ex
        return True

    def get(self, key):
        if key in self.expires and self.now >= self.expires[key]:
            self.delete(key)
        return self.data.get(key)

    def delete(self, key):
        self.data.pop(key, None)
        self.expires.pop(key, None)

    def eval(self, script, count, key, token):
        if self.get(key) == token:
            self.delete(key)

    def scan_iter(self, match='*', count=1000):
        return iter(self.hashes)

    def hgetall(self, key):
        return self.hashes.get(key, {})


class StreamUsageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.enterContext(patch.object(mod, '_data_dir', return_value=self.temp.name))
        self.redis = Redis()
        self.settings = {f['id']: f['default'] for f in mod.FIELDS}
        self.settings['publish_exporter'] = True
        self.settings['timezone'] = 'America/Chicago'   # a DST zone for the calendar tests
        self.ts = 1794564000
        mod.poll(self.settings, self.redis, 1794000000)   # install baseline: later polls count from here

    def tearDown(self):
        self.temp.cleanup()

    def _client(self, amount, started='100'):
        self.redis.hashes['live:channel:abc:clients:1'] = {'bytes_sent': str(amount), 'user_id': '1', 'connected_at': started}

    def _usage(self, now=None):
        con = mod._connect()
        try:
            return mod._usage(con, self.settings, {'hours': 2}, now=now or self.ts)
        finally:
            con.close()

    def test_new_double_reset_vanished_and_restart(self):
        self._client(100)
        self.assertEqual(mod.poll(self.settings, self.redis, self.ts), 1)
        self.assertEqual(self._usage()['periods']['hour']['out'], 100)
        mod.poll(self.settings, self.redis, self.ts + 10)
        self.assertEqual(self._usage(now=self.ts+10)['periods']['hour']['out'], 100)
        self._client(150)
        mod.poll(self.settings, self.redis, self.ts + 20)
        self.assertEqual(self._usage(now=self.ts+20)['periods']['hour']['out'], 150)
        self.redis.hashes.clear()
        mod.poll(self.settings, self.redis, self.ts + 30)
        self._client(40, '200')
        mod.poll(self.settings, self.redis, self.ts + 40)
        self.assertEqual(self._usage(now=self.ts+40)['periods']['hour']['out'], 190)
        self._client(10, '200')   # lower value, same session start: a stale read, adds nothing
        mod.poll(self.settings, self.redis, self.ts + 50)
        self.assertEqual(self._usage(now=self.ts+50)['periods']['hour']['out'], 190)

    def test_payload_api_and_lock(self):
        self._client(80)
        self.settings['top_n'] = 1
        self.assertEqual(mod.poll(self.settings, self.redis, self.ts), 1)
        result = self._usage()
        self.assertEqual(result['v'], 1)
        self.assertEqual(set(result['periods']), {'hour', 'today', 'week', 'month'})
        self.assertEqual(len(result['series']), 2)
        payload = json.loads(self.redis.get(mod.REDIS_KEY))
        self.assertEqual(payload['totals']['out'], 80)
        self.assertEqual(payload['users']['out'][0]['username'], 'anonymous')
        self.assertEqual(payload['channels']['out'][0]['bytes'], 80)
        self.redis.locked = True
        self.assertEqual(mod.poll(self.settings, self.redis, self.ts+60), 'locked')
        self.assertEqual(self._usage(now=self.ts+60)['periods']['hour']['out'], 80)

    def test_exporter_other_counter_never_decreases(self):
        self.settings['top_n'] = 1
        con = mod._connect()
        try:
            mod._add(con, self.ts, 'out', 'alpha', 'One', 100, mod._tz(self.settings))
            con.commit()
            mod._publish(self.redis, con, self.settings, self.ts)
            mod._add(con, self.ts+1, 'out', 'beta', 'Two', 50, mod._tz(self.settings))
            con.commit()
            mod._publish(self.redis, con, self.settings, self.ts+1)
            first = json.loads(self.redis.get(mod.REDIS_KEY))['users']['out']
            mod._add(con, self.ts+2, 'out', 'beta', 'Two', 100, mod._tz(self.settings))
            con.commit()
            mod._publish(self.redis, con, self.settings, self.ts+2)
            second = json.loads(self.redis.get(mod.REDIS_KEY))['users']['out']
            self.assertEqual(first, [{'username': 'alpha', 'bytes': 100}, {'username': 'other', 'bytes': 50}])
            self.assertEqual(second, [{'username': 'alpha', 'bytes': 100}, {'username': 'other', 'bytes': 150}])
        finally:
            con.close()

    def test_watch_time(self):
        self._client(100, str(self.ts - 30))
        mod.poll(self.settings, self.redis, self.ts)              # new session: watched since it started
        self._client(200, str(self.ts - 30))
        mod.poll(self.settings, self.redis, self.ts + 60)
        mod.poll(self.settings, self.redis, self.ts + 120)        # no bytes moved: paused, adds nothing
        self._client(300, str(self.ts - 30))
        mod.poll(self.settings, self.redis, self.ts + 180)
        self._client(400, str(self.ts - 30))
        mod.poll(self.settings, self.redis, self.ts + 3000)       # long gap: capped at two poll intervals
        result = self._usage(now=self.ts + 3000)
        self.assertEqual(result['users']['today']['anonymous'], {'out': 400, 'watch': 270})
        self.assertEqual(result['users']['month']['anonymous'], {'out': 400, 'watch': 270})
        self.assertEqual((result['by_user'][0]['out'], result['by_user'][0]['watch']), (400, 270))
        self.assertEqual(result['by_channel'][0]['watch'], 270)
        self.assertEqual(set(result['periods']['hour']), {'out', 'in'})
        payload = json.loads(self.redis.get(mod.REDIS_KEY))
        self.assertEqual(payload['totals'], {'out': 400, 'in': 0, 'watch': 270})
        self.assertEqual(payload['users']['out'], [{'username': 'anonymous', 'bytes': 400}])

    def test_hls_client_watch_time_from_last_active(self):
        key = 'live:channel:abc:clients:2'
        start = str(self.ts - 20)
        self.redis.hashes[key] = {'bytes_sent': '0', 'user_id': '1', 'connected_at': start, 'last_active': str(self.ts - 2)}
        mod.poll(self.settings, self.redis, self.ts)
        self.redis.hashes[key]['last_active'] = str(self.ts + 58)
        mod.poll(self.settings, self.redis, self.ts + 60)
        mod.poll(self.settings, self.redis, self.ts + 120)       # not touched since: stopped, adds nothing
        self.assertEqual(self._usage(now=self.ts + 120)['users']['today']['anonymous'], {'out': 0, 'watch': 80})

    def test_running_session_at_install_gets_no_back_time(self):
        self.redis.hashes.clear()
        con = mod._connect()
        con.execute('DELETE FROM meta')
        con.close()
        self._client(100, str(self.ts - 5000))
        mod.poll(self.settings, self.redis, self.ts)
        self.assertEqual(self._usage()['users']['today'], {})
        self._client(150, str(self.ts - 5000))
        mod.poll(self.settings, self.redis, self.ts + 60)
        self.assertEqual(self._usage(now=self.ts + 60)['users']['today']['anonymous'], {'out': 50, 'watch': 60})

    def test_catch_up_watch_time_goes_to_each_viewer(self):
        self.redis.hashes['timeshift:channel:12_s:metadata'] = {'total_bytes': '70', 'init_time': str(self.ts - 40)}
        self.redis.hashes['timeshift:channel:12_s:clients:a'] = {'user_id': '1'}
        self.redis.hashes['timeshift:channel:12_s:clients:b'] = {'user_id': '2'}
        with patch.object(mod, '_names', return_value=({'shared': 'shared', '1': 'ann', '2': 'bob'}, {})):
            mod.poll(self.settings, self.redis, self.ts)
        users = self._usage()['users']['today']
        self.assertEqual(users['ann'], {'out': 0, 'watch': 40})
        self.assertEqual(users['bob'], {'out': 0, 'watch': 40})
        self.assertEqual(users['shared'], {'out': 70, 'watch': 0})

    def test_timeshift_session_outbound(self):
        self.redis.hashes['timeshift:channel:12_session:metadata'] = {
            'total_bytes': '70', 'init_time': '100', 'channel_name': 'Archive'}
        self.redis.hashes['timeshift:channel:12_session:clients:viewer'] = {'user_id': '1'}
        mod.poll(self.settings, self.redis, self.ts)
        payload = json.loads(self.redis.get(mod.REDIS_KEY))
        self.assertEqual(payload['totals']['out'], 70)
        self.assertEqual(payload['channels']['out'][0]['channel'], 'Archive')

    def test_stale_overlapping_poll_adds_nothing(self):
        self._client(100)
        mod.poll(self.settings, self.redis, self.ts)
        self._client(300)
        newer = mod._scan(self.redis)
        self._client(200)
        older = mod._scan(self.redis)
        con = mod._connect()
        try:
            mod._apply(con, newer, self.ts + 60, self.settings)   # the later read commits first
            mod._apply(con, older, self.ts + 61, self.settings)   # then the overlapping poll's earlier read
        finally:
            con.close()
        self.assertEqual(self._usage(now=self.ts + 61)['periods']['hour']['out'], 300)

    def test_catch_up_viewer_change_is_shared(self):
        meta, client = 'timeshift:channel:12_s:metadata', 'timeshift:channel:12_s:clients:'
        self.redis.hashes[meta] = {'total_bytes': '10', 'init_time': '100'}
        self.redis.hashes[client + 'a'] = {'user_id': '1'}
        mod.poll(self.settings, self.redis, self.ts)
        self.redis.hashes[meta] = {'total_bytes': '40', 'init_time': '100'}
        mod.poll(self.settings, self.redis, self.ts + 60)                  # same single viewer: user 1
        del self.redis.hashes[client + 'a']
        self.redis.hashes[client + 'b'] = {'user_id': '2'}
        self.redis.hashes[meta] = {'total_bytes': '90', 'init_time': '100'}
        mod.poll(self.settings, self.redis, self.ts + 120)                 # viewer changed: shared
        con = mod._connect()
        try:
            rows = dict(con.execute("SELECT user,SUM(amount) FROM hourly WHERE direction='out' GROUP BY user"))
        finally:
            con.close()
        self.assertEqual(rows, {'shared': 10 + 50, 'anonymous': 30})   # user id 1 has no name without Django

    def test_first_poll_baselines_running_sessions(self):
        self.temp2 = tempfile.TemporaryDirectory()
        with patch.object(mod, '_data_dir', return_value=self.temp2.name):
            self._client(5000)
            mod.poll(self.settings, self.redis, self.ts)
            self.assertEqual(json.loads(self.redis.get(mod.REDIS_KEY))['totals']['out'], 0)
            self._client(5200)
            mod.poll(self.settings, self.redis, self.ts + 60)
            self.assertEqual(json.loads(self.redis.get(mod.REDIS_KEY))['totals']['out'], 200)
        self.temp2.cleanup()

    def test_poll_that_lost_its_lock_rolls_back(self):
        self._client(100)
        real = mod._apply
        def steal(con, found, ts, settings, still_owner):
            self.redis.data[mod.LOCK_KEY] = 'someone-else'
            return real(con, found, ts, settings, still_owner)
        with patch.object(mod, '_apply', steal):
            with self.assertRaises(RuntimeError):
                mod.poll(self.settings, self.redis, self.ts)
        self.redis.data.pop(mod.LOCK_KEY)
        mod.poll(self.settings, self.redis, self.ts + 60)
        self.assertEqual(self._usage(now=self.ts + 60)['periods']['hour']['out'], 100)

    def test_catch_up_with_two_viewers_is_shared(self):
        self.redis.hashes['timeshift:channel:12_session:metadata'] = {'total_bytes': '70', 'init_time': '100'}
        self.redis.hashes['timeshift:channel:12_session:clients:a'] = {'user_id': '1'}
        self.redis.hashes['timeshift:channel:12_session:clients:b'] = {'user_id': '2'}
        mod.poll(self.settings, self.redis, self.ts)
        self.assertEqual(json.loads(self.redis.get(mod.REDIS_KEY))['users']['out'][0]['username'], 'shared')

    def test_reset_is_all_or_nothing(self):
        self._client(100)
        mod.poll(self.settings, self.redis, self.ts)
        tables = ('snapshots', 'samples', 'hourly', 'daily', 'lifetime', 'meta', 'viewers', 'watch_pending')
        def counts():
            con = mod._connect()
            try:
                return {t: con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0] for t in tables}
            finally:
                con.close()
        before = counts()
        real = mod._connect
        class Failing:
            def __init__(self, data_dir):
                self.con = real(data_dir)
            def __getattr__(self, name):
                return getattr(self.con, name)
            def __enter__(self):
                return self.con.__enter__()
            def __exit__(self, *exc):
                return self.con.__exit__(*exc)
            def execute(self, sql, *a):
                if sql == 'DELETE FROM hourly':
                    raise RuntimeError('disk error')
                return self.con.execute(sql, *a)
        with patch.object(mod, '_redis', return_value=self.redis), patch.object(mod, '_connect', Failing):
            with self.assertRaises(RuntimeError):
                mod.Plugin().run('reset', {}, {'settings': self.settings})
        self.redis.data.pop(mod.LOCK_KEY, None)
        self.assertEqual(counts(), before)
        with patch.object(mod, '_redis', return_value=self.redis):
            mod.Plugin().run('reset', {}, {'settings': self.settings})
        self.assertEqual(set(counts().values()), {0})

    def test_calendar_period_queries(self):
        tz = ZoneInfo('America/Chicago')
        before = int(dt.datetime(2026, 10, 31, 23, 58, tzinfo=tz).timestamp())
        after = int(dt.datetime(2026, 11, 1, 0, 2, tzinfo=tz).timestamp())
        self._client(100)
        mod.poll(self.settings, self.redis, before)
        self._client(150)
        mod.poll(self.settings, self.redis, after)
        result = self._usage(now=after)
        self.assertEqual(result['periods']['hour']['out'], 150)
        self.assertEqual(result['periods']['today']['out'], 50)
        self.assertEqual(result['periods']['month']['out'], 50)
        self.assertEqual(result['periods']['week']['out'], 150)

    def test_blank_timezone_falls_back(self):
        self.assertEqual(str(mod._tz({'timezone': 'Not/AZone'})), 'UTC')
        self.assertIn(str(mod._tz({'timezone': ''})), ('UTC',))   # no Django in tests -> UTC
        core = types.ModuleType('core'); core_models = types.ModuleType('core.models')
        core_models.CoreSettings = type('CoreSettings', (), {'get_system_time_zone': staticmethod(lambda: 'America/New_York')})
        with patch.dict(sys.modules, {'core': core, 'core.models': core_models}):
            self.assertEqual(str(mod._tz({'timezone': ''})), 'America/New_York')
            self.assertEqual(str(mod._tz({'timezone': 'Europe/Berlin'})), 'Europe/Berlin')

    def test_calendar_and_dst_boundaries(self):
        tz = ZoneInfo('America/Chicago')
        now = int(dt.datetime(2026, 11, 1, 2, 30, tzinfo=tz).timestamp())
        starts = mod._periods(now, tz)
        self.assertEqual(dt.datetime.fromtimestamp(starts['today'], tz).hour, 0)
        self.assertEqual(now - starts['hour'], 3600)
        self.assertEqual(dt.datetime.fromtimestamp(starts['month'], tz).day, 1)
        # The fall-back day is 25 hours; today starts at local midnight.
        self.assertEqual(now - starts['today'], 3*3600 + 30*60)
        dec = int(dt.datetime(2026, 12, 1, 0, 1, tzinfo=tz).timestamp())
        self.assertEqual(dt.datetime.fromtimestamp(mod._periods(dec, tz)['month'], tz).month, 12)

    def test_series_has_watch_including_empty_hours(self):
        self._client(100, str(self.ts - 60))
        mod.poll(self.settings, self.redis, self.ts)
        hour = self.ts // 3600 * 3600
        self.assertEqual(self._usage()['series'], [
            {'hour': hour - 3600, 'out': 0, 'in': 0, 'watch': 0},
            {'hour': hour, 'out': 100, 'in': 0, 'watch': 60},
        ])

    def _exporter_calls(self, raw):
        self.redis.set(mod.REDIS_KEY, raw)
        writer = Mock()
        collect_metrics(types.SimpleNamespace(redis_client=self.redis), writer)
        return writer.mock_calls

    def test_v1_payload_preserves_exporter_byte_metrics(self):
        self.settings['monthly_cap_gb'] = 1
        now = int(dt.datetime(2026, 12, 1, 3, tzinfo=ZoneInfo(self.settings['timezone'])).timestamp())
        self._client(100, str(now - 60))
        self.redis.hashes['live:channel:abc:metadata'] = {'total_bytes': '200'}
        mod.poll(self.settings, self.redis, now)
        raw = self.redis.get(mod.REDIS_KEY)
        payload = json.loads(raw)
        self.assertEqual(payload['totals']['watch'], 60)
        self.assertEqual(payload['users']['watch'], [{'username': 'anonymous', 'seconds': 60}])
        self.assertEqual(payload['channels']['watch'], [{'channel': 'abc', 'seconds': 60}])
        self.assertEqual(payload['cap'], {'limit_bytes': 10**9, 'warn_bytes': 8 * 10**8, 'used_bytes': 300,
                                          'percent': 0.00003, 'projected_bytes': None, 'state': 'ok', 'state_code': 0})
        # 0.3.0's complete payload for the same counters.
        legacy = {'v': 1, 'generated': now, 'last_poll': now, 'totals': {'out': 100, 'in': 200},
                  'periods': {k: {'out': 100, 'in': 200} for k in ('hour', 'today', 'week', 'month')},
                  'users': {'out': [{'username': 'anonymous', 'bytes': 100}], 'in': []},
                  'channels': {'out': [{'channel': 'abc', 'bytes': 100}], 'in': [{'channel': 'abc', 'bytes': 200}]}}
        expected = self._exporter_calls(json.dumps(legacy).encode())
        self.assertTrue(expected)
        self.assertEqual(self._exporter_calls(raw), expected)
        self.assertEqual(self._usage(now)['cap'], payload['cap'])

    def test_payload_size_drops_watch_lists_first(self):
        self.settings.update(top_n=60, monthly_cap_gb=1)
        with closing(mod._connect()) as con:
            for index in range(60):
                name = f'{index:02}' + 'x' * 498
                for direction in ('out', 'in', 'watch'):
                    mod._add(con, self.ts, direction, '', name, 10, mod._tz(self.settings), sample=direction != 'watch')
            with self.assertLogs(mod.logger, 'WARNING') as logs:
                mod._publish(self.redis, con, self.settings, self.ts)
        raw = self.redis.get(mod.REDIS_KEY)
        payload = json.loads(raw)
        self.assertIn('omitted watch lists', logs.output[0])
        self.assertGreater(len(raw), 60 * 1024)
        self.assertLessEqual(len(raw), 64 * 1024)
        self.assertNotIn('watch', payload['channels'])
        self.assertNotIn('watch', payload['users'])
        self.assertEqual(payload['totals']['watch'], 600)
        self.assertIn('cap', payload)
        self.assertTrue(self._exporter_calls(raw))

    def test_exporter_watch_pins_are_independent_of_byte_pins(self):
        self.settings['top_n'] = 1
        with closing(mod._connect()) as con:
            tz = mod._tz(self.settings)
            mod._add(con, self.ts, 'out', 'alpha', 'One', 100, tz)
            mod._add(con, self.ts, 'watch', 'beta', 'Two', 100, tz, sample=False)
            mod._publish(self.redis, con, self.settings, self.ts)
            mod._add(con, self.ts + 1, 'watch', 'alpha', 'One', 200, tz, sample=False)
            mod._publish(self.redis, con, self.settings, self.ts + 1)
        payload = json.loads(self.redis.get(mod.REDIS_KEY))
        self.assertEqual(payload['users']['out'], [{'username': 'alpha', 'bytes': 100}])
        self.assertEqual(payload['users']['watch'], [{'username': 'beta', 'seconds': 100},
                                                      {'username': 'other', 'seconds': 200}])
        self.assertEqual(payload['channels']['watch'], [{'channel': 'Two', 'seconds': 100},
                                                         {'channel': 'other', 'seconds': 200}])

    def test_payload_exact_exporter_limit_and_fallback(self):
        self.settings['monthly_cap_gb'] = 1
        with closing(mod._connect()) as con:
            mod._add(con, self.ts, 'out', '', 'x', 1, mod._tz(self.settings))
            mod._publish(self.redis, con, self.settings, self.ts)
            payload = json.loads(self.redis.get(mod.REDIS_KEY))
            del payload['users']['watch'], payload['channels']['watch']
            base_size = len(json.dumps(payload, separators=(',', ':')).encode())
            legacy = json.loads(json.dumps(payload))
            del legacy['totals']['watch'], legacy['cap']
            legacy_size = len(json.dumps(legacy, separators=(',', ':')).encode())
            for size, empty_extras_size in ((65536, base_size), (65537, base_size),
                                            (65536, legacy_size), (65537, legacy_size)):
                with self.subTest(size=size, extra=empty_extras_size == base_size):
                    name = 'x' * (size - empty_extras_size + 1)
                    con.execute('UPDATE lifetime SET channel=?', (name,))
                    con.execute('DELETE FROM meta WHERE key=?', ('pinned_channel_out',))
                    with self.assertLogs(mod.logger, 'WARNING'):
                        mod._publish(self.redis, con, self.settings, self.ts)
                    raw = self.redis.get(mod.REDIS_KEY)
                    result = json.loads(raw)
                    if empty_extras_size == base_size and size == 65536:
                        self.assertEqual(len(raw), 65536)
                        self.assertIn('cap', result)
                    else:
                        legacy['channels']['out'][0]['channel'] = name
                        self.assertEqual(raw, json.dumps(legacy, separators=(',', ':')).encode())
                    self.assertEqual(bool(self._exporter_calls(raw)), len(raw) <= 65536)

    def test_cap_thresholds_and_warning_setting(self):
        tz = ZoneInfo('UTC')
        start = int(dt.datetime(2026, 11, 1, tzinfo=tz).timestamp())
        month = 30 * 86400
        self.assertIsNone(mod._monthly_cap(self.settings, {'out': 10, 'in': 0}, start, start, tz))
        self.settings['monthly_cap_gb'] = 0.000001
        for used, elapsed, state, code in (
            (500, month // 2, 'ok', 0),
            (501, month // 2, 'pace', 1),
            (799, month - 1, 'ok', 0),
            (800, month // 2, 'warn', 2),
            (1000, month // 2, 'over', 3),
        ):
            with self.subTest(used=used, elapsed=elapsed):
                cap = mod._monthly_cap(self.settings, {'out': used, 'in': 0}, start + elapsed, start, tz)
                self.assertEqual((cap['state'], cap['state_code']), (state, code))
        for threshold, state in ((70, 'warn'), (90, 'ok')):
            self.settings['cap_warn_percent'] = threshold
            cap = mod._monthly_cap(self.settings, {'out': 800, 'in': 0}, start + month - 1, start, tz)
            self.assertEqual((cap['warn_bytes'], cap['state']), (threshold * 10, state))

    def test_cap_projection_at_calendar_boundaries(self):
        tz = ZoneInfo(self.settings['timezone'])
        self.settings['monthly_cap_gb'] = 1
        used = 2400
        for start_month, moment, month_hours in (
            ((2026, 11), dt.datetime(2026, 11, 1, 23, tzinfo=tz), 721),
            ((2026, 12), dt.datetime(2026, 12, 2, tzinfo=tz), 744),
            ((2027, 2), dt.datetime(2027, 2, 2, tzinfo=tz), 672),
            ((2028, 2), dt.datetime(2028, 2, 2, tzinfo=tz), 696),
        ):
            with self.subTest(moment=moment):
                now = int(moment.timestamp())
                start = mod._periods(now, tz)['month']
                self.assertEqual(dt.datetime.fromtimestamp(start, tz).date(), dt.date(*start_month, 1))
                self.assertEqual(now - start, 86400)
                traffic = {'out': used, 'in': 0}
                self.assertIsNone(mod._monthly_cap(self.settings, traffic, now - 1, start, tz)['projected_bytes'])
                self.assertEqual(mod._monthly_cap(self.settings, traffic, now, start, tz)['projected_bytes'],
                                 used * month_hours // 24)

    def test_cap_directions_daily_fallback_and_actions(self):
        self.settings.update(monthly_cap_gb=1, hourly_days=1)
        self.assertEqual(self.settings['cap_direction'], 'both')
        start = mod._periods(self.ts, mod._tz(self.settings))['month']
        self._client(412_000_000)
        self.redis.hashes['live:channel:abc:metadata'] = {'total_bytes': '200000000'}
        mod.poll(self.settings, self.redis, start + 60)
        mod.poll(self.settings, self.redis, self.ts)
        with closing(mod._connect()) as con:
            self.assertEqual(con.execute('SELECT COUNT(*) FROM samples').fetchone()[0], 0)
        for direction, used in (('out', 412_000_000), ('in', 200_000_000), ('both', 612_000_000)):
            with self.subTest(direction=direction), patch.object(mod.time, 'time', return_value=self.ts):
                self.settings['cap_direction'] = direction
                api = mod.Plugin()
                context = {'settings': self.settings}
                self.assertEqual(api.run('usage', {'hours': 2}, context)['cap']['used_bytes'], used)
                message = api.run('show_usage', {}, context)['message']
                self.assertEqual(sum(line.startswith('Cap: ') for line in message.splitlines()), 1)
                self.assertIn(f'Cap: {mod._size(used)} of 1.0 GB', message)
                self.assertIn('on pace for', message)

    def test_minimum_watch_credits_the_whole_session_at_qualification(self):
        self.settings['min_watch_seconds'] = 120
        start = str(self.ts - 60)
        for index, credited in enumerate((0, 120, 180)):
            now = self.ts + index * 60
            self._client((index + 1) * 100, start)
            mod.poll(self.settings, self.redis, now)
            self.assertEqual(self._usage(now)['users']['today']['anonymous'],
                             {'out': (index + 1) * 100, 'watch': credited})

    def _catchup(self, size, users):
        key = 'timeshift:channel:session:'
        self.redis.hashes.clear()
        self.redis.hashes[key + 'metadata'] = {'total_bytes': str(size), 'init_time': str(self.ts - 60)}
        for user in users:
            self.redis.hashes[key + 'clients:' + user] = {'user_id': user}

    def test_minimum_watch_discards_departed_catchup_viewer(self):
        self.settings['min_watch_seconds'] = 120
        with patch.object(mod, '_names', return_value=({'shared': 'shared', '1': 'ann', '2': 'bob'}, {})):
            self._catchup(100, ['1'])
            mod.poll(self.settings, self.redis, self.ts)
            self._catchup(200, ['2'])
            mod.poll(self.settings, self.redis, self.ts + 60)
        self.assertEqual(self._usage(self.ts + 60)['users']['today'], {'shared': {'out': 200, 'watch': 0}})
        with closing(mod._connect()) as con:
            self.assertEqual(con.execute('SELECT seconds,qualified FROM watch_pending').fetchall(), [(60, 0)])

    def test_minimum_watch_qualifies_catchup_viewers_separately(self):
        self.settings['min_watch_seconds'] = 120
        with patch.object(mod, '_names', return_value=({'shared': 'shared', '1': 'ann', '2': 'bob'}, {})):
            for index, viewers in enumerate((['1'], ['1', '2'], ['2'], ['1', '2'])):
                now = self.ts + index * 60
                self._catchup(100 * (index + 1), viewers)
                mod.poll(self.settings, self.redis, now)
                usage = self._usage(now)['users']['today']
                expected = [(0, 0), (120, 0), (120, 120), (180, 180)][index]
                self.assertEqual(tuple(usage.get(viewer, {}).get('watch', 0) for viewer in ('ann', 'bob')), expected)

    def test_minimum_watch_expiry_and_reused_redis_key(self):
        self.settings['min_watch_seconds'] = 120
        start = str(self.ts - 60)
        self._client(100, start)
        mod.poll(self.settings, self.redis, self.ts)
        self._client(200, start)
        mod.poll(self.settings, self.redis, self.ts + 60)
        self._client(50, str(self.ts + 60))
        mod.poll(self.settings, self.redis, self.ts + 120)
        self.assertEqual(self._usage(self.ts + 120)['users']['today']['anonymous']['watch'], 120)
        with closing(mod._connect()) as con:
            self.assertEqual(con.execute('SELECT qualified FROM watch_pending ORDER BY qualified').fetchall(), [(0,), (1,)])
        self.redis.hashes.clear()
        mod.poll(self.settings, self.redis, self.ts + 86400 + 121)
        with closing(mod._connect()) as con:
            self.assertEqual(con.execute('SELECT COUNT(*) FROM watch_pending').fetchone()[0], 0)

    def _scheduled_cap(self, amount, now):
        self.redis.now = now
        self._client(amount)
        with (patch.object(mod, '_settings', return_value=(self.settings, True)),
              patch.object(mod, '_redis', return_value=self.redis),
              patch.object(mod.time, 'time', side_effect=lambda: self.redis.now)):
            return mod.scheduled_poll()

    def _delivery_state(self):
        with closing(mod._connect()) as con:
            raw = dict(con.execute("SELECT key,value FROM meta WHERE key IN ('cap_delivered','cap_retry_after')"))
        return {name: json.loads(value) for name, value in raw.items()}

    def test_scheduled_alerts_follow_cap_transitions(self):
        self.settings.update(monthly_cap_gb=0.000001, notify_urls='jsons://example.com/alerts', server_label='Example')
        clear = int(dt.datetime(2026, 12, 1, tzinfo=mod._tz(self.settings)).timestamp())
        with patch.object(mod, 'urlopen') as http:
            for payload, now in ((0, self.ts), (600, self.ts + 60), (600, self.ts + 120),
                                 (800, self.ts + 180), (1000, self.ts + 240), (1000, clear), (1000, clear + 60)):
                self.assertEqual(self._scheduled_cap(payload, now), 1)
        messages = [json.loads(call.args[0].data) for call in http.call_args_list]
        self.assertEqual([m['title'] for m in messages],
                         [f'Example: Stream Usage cap {state}' for state in ('pace', 'warn', 'over', 'ok')])
        self.assertIn('800 B of 1.0 KB (80%), on pace for', messages[1]['body'])
        self.assertIn('projection unavailable', messages[-1]['body'])

    def test_targets_retry_independently_and_removed_targets_are_pruned(self):
        bad_url = 'jsons://example.net/FakePrivateToken'
        self.settings.update(monthly_cap_gb=0.000001,
                             notify_urls='jsons://example.com/healthy ' + bad_url)
        clear = int(dt.datetime(2026, 12, 1, tzinfo=mod._tz(self.settings)).timestamp())
        calls = []

        def respond(request, **kwargs):
            self.assertIsNone(self.redis.get(mod.LOCK_KEY))
            calls.append((request.host, self.redis.now, json.loads(request.data)['title'].split()[-1]))
            if request.host == 'example.net':
                raise mod.HTTPError(bad_url, 403, 'FakePrivateToken', {}, None)
            return http.return_value

        with patch.object(mod, 'urlopen') as http, self.assertLogs(mod.logger, 'WARNING') as logs:
            http.side_effect = respond
            for now in (self.ts, self.ts + 60, self.ts + 599, self.ts + 600, clear):
                self.assertEqual(self._scheduled_cap(800, now), 1)
        self.assertEqual([state for host, _, state in calls if host == 'example.com'], ['warn', 'ok'])
        self.assertEqual([ts for host, ts, _ in calls if host == 'example.net'], [self.ts, self.ts + 600])
        self.assertEqual([record.getMessage() for record in logs.records], ['target 2 (json): HTTP 403'] * 2)
        state = self._delivery_state()
        self.assertEqual(set(state['cap_delivered'].values()), {'ok'})
        self.assertEqual(len(state['cap_retry_after']), 1)
        self.assertNotIn('FakePrivateToken', json.dumps(state))
        self.settings['notify_urls'] = ''
        self._scheduled_cap(800, clear + 60)
        self.assertEqual(self._delivery_state(), {'cap_delivered': {}, 'cap_retry_after': {}})

    def test_multichat_warning_and_clear_are_independent(self):
        url = 'tgram://123:FakeBotSecret/-1001/-1002'
        self.settings.update(monthly_cap_gb=0.000001, notify_urls=url)
        calls = []

        def respond(request, **kwargs):
            message = json.loads(request.data)
            calls.append((message['chat_id'], message['text'].splitlines()[0].split()[-1]))
            if message['chat_id'] == '-1002':
                raise mod.HTTPError(request.full_url, 403, 'FakeBotSecret', {}, None)
            return http.return_value

        with patch.object(mod, 'urlopen') as http, self.assertLogs(mod.logger, 'WARNING'):
            http.side_effect = respond
            clear = int(dt.datetime(2026, 12, 1, tzinfo=mod._tz(self.settings)).timestamp())
            for now in (self.ts, self.ts + 60, self.ts + 601, clear):
                self.assertEqual(self._scheduled_cap(800, now), 1)
        self.assertEqual(calls, [('-1001', 'warn'), ('-1002', 'warn'), ('-1002', 'warn'), ('-1001', 'ok')])
        self.assertNotIn('FakeBotSecret', json.dumps(self._delivery_state()))
        self.assertNotIn('-1001', json.dumps(self._delivery_state()))

    def test_notify_lock_contention_skips_sends(self):
        self.settings.update(monthly_cap_gb=0.000001, notify_urls='jsons://example.com/alerts')
        self.redis.now = self.ts
        token = mod._lock(self.redis, mod.NOTIFY_LOCK_KEY, mod.NOTIFY_LOCK_SECONDS)
        with patch.object(mod, 'urlopen') as http:
            self.assertEqual(self._scheduled_cap(800, self.ts + 60), 1)
            http.assert_not_called()
            self.assertEqual(self.redis.get(mod.NOTIFY_LOCK_KEY), token)
            mod._unlock(self.redis, token, mod.NOTIFY_LOCK_KEY)
            self.assertEqual(self._scheduled_cap(800, self.ts + 120), 1)
            http.assert_called_once()

    def test_notify_reads_newest_cap_after_poll_commit(self):
        self.settings.update(monthly_cap_gb=0.000001, notify_urls='jsons://example.com/alerts')
        deliver = mod._notify_cap

        def newer_poll(redis, settings, ts, data_dir):
            with patch.object(mod, '_notify_cap'):
                self.assertEqual(self._scheduled_cap(1000, ts + 60), 1)
            deliver(redis, settings, ts, data_dir)

        with patch.object(mod, '_notify_cap', side_effect=newer_poll), patch.object(mod, 'urlopen') as http:
            self.assertEqual(self._scheduled_cap(800, self.ts), 1)
        http.assert_called_once()
        self.assertTrue(json.loads(http.call_args.args[0].data)['title'].endswith('cap over'))

    def test_expired_notify_owner_cannot_duplicate_or_overwrite(self):
        self.settings.update(monthly_cap_gb=0.000001,
                             notify_urls='tgram://123:FakeBotSecret/-1001/-1002')
        targets, _ = mod.parse_urls(self.settings['notify_urls'])
        first, second = (target[0] for target in targets)
        calls = []

        def respond(request, **kwargs):
            message = json.loads(request.data)
            calls.append((message['chat_id'], message['text'].splitlines()[0].split()[-1]))
            if len(calls) == 1:
                self.assertEqual(self._scheduled_cap(800, self.ts + 121), 1)
                self.assertEqual(self._scheduled_cap(1000, self.ts + 181), 1)
                self.assertTrue(self.redis.set(mod.NOTIFY_LOCK_KEY, 'replacement', nx=True, ex=120))
            return http.return_value

        with patch.object(mod, 'urlopen') as http:
            http.side_effect = respond
            self.assertEqual(self._scheduled_cap(800, self.ts), 1)
        self.assertEqual(calls, [('-1001', 'warn'), ('-1002', 'warn'), ('-1002', 'over')])
        self.assertEqual(self.redis.get(mod.NOTIFY_LOCK_KEY), 'replacement')
        self.assertEqual(self._delivery_state(), {'cap_delivered': {second: 'over'},
                                                 'cap_retry_after': {first: self.ts + 600}})


class PluginStorage(unittest.TestCase):
    def test_action_and_scheduled_poll_share_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = pathlib.Path(tmp) / "state"
            context = {"data_dir": data_dir}
            loader = types.ModuleType("apps.plugins.loader")
            loader.PluginManager = Mock()
            manager = loader.PluginManager.get.return_value
            manager.get_plugin.return_value = types.SimpleNamespace(data_dir=str(data_dir))
            plugin = mod.Plugin()
            settings = {f["id"]: f["default"] for f in mod.FIELDS}
            self.assertIn("Last poll: never", plugin.run("status", {}, context)["message"])
            self.assertTrue((data_dir / mod.DB_NAME).is_file())
            manager.get_plugin.assert_not_called()
            with patch.dict(sys.modules, {"apps.plugins.loader": loader}), \
                 patch.object(mod, "_settings", return_value=(settings, True)), \
                 patch.object(mod, "_redis", return_value=Redis()):
                self.assertEqual(mod.scheduled_poll(), 0)
            manager.get_plugin.assert_called_once_with(mod.KEY)
            self.assertNotIn("Last poll: never", plugin.run("status", {}, context)["message"])
            self.assertNotIn("filesystem_write", plugin.capabilities)

    def test_storage_falls_back_to_loader_slug(self):
        with tempfile.TemporaryDirectory() as tmp:
            loader = types.ModuleType("apps.plugins.loader")
            loader.PluginManager = Mock()
            loader.PluginManager.get.return_value.get_plugin.return_value = None
            models = types.ModuleType("apps.plugins.models")
            models.PluginConfig = Mock()
            models.PluginConfig.objects.filter.return_value.first.return_value = types.SimpleNamespace(slug="stream-usage")
            code_file = pathlib.Path(tmp, "installed", "plugin.py")
            with patch.dict(sys.modules, {"apps.plugins.loader": loader, "apps.plugins.models": models}), \
                 patch.object(mod, "__file__", str(code_file)):
                self.assertEqual(mod._data_dir(), str(pathlib.Path(tmp, "_data", "stream-usage")))


class NotifierTests(unittest.TestCase):
    def test_notifier_block_sha256(self):
        source = path.read_bytes()
        block = source.split(b'# --- notifier: begin ---\n', 1)[1].split(b'# --- notifier: end ---\n', 1)[0]
        self.assertEqual(hashlib.sha256(block).hexdigest(), NOTIFIER_SHA256)

    def test_http_schemes(self):
        cases = (
            ('tgram://123:Fake%54oken/-1001', 'https://api.telegram.org/bot123:FakeToken/sendMessage',
             {'Content-type': 'application/json'}, {'chat_id': '-1001', 'text': 'Title\nBody'}),
            ('discord://FakeID/FakeToken', 'https://discord.com/api/webhooks/FakeID/FakeToken',
             {'Content-type': 'application/json'}, {'content': 'Title\nBody'}),
            ('slack://FakeT/FakeB/FakeToken', 'https://hooks.slack.com/services/FakeT/FakeB/FakeToken',
             {'Content-type': 'application/json'}, {'text': 'Title\nBody'}),
            ('ntfy://FakeUser:Fake%20Pass@example.com/FakeTopic', 'http://example.com/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title',
              'Authorization': b'Basic RmFrZVVzZXI6RmFrZSBQYXNz'}, b'Body'),
            ('ntfys://example.com/FakeTopic', 'https://example.com/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title'}, b'Body'),
            ('ntfy://FakeTopic', 'https://ntfy.sh/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title'}, b'Body'),
            ('gotify://example.com/FakeToken', 'http://example.com/message',
             {'Content-type': 'application/json', 'X-gotify-key': 'FakeToken'}, {'title': 'Title', 'message': 'Body'}),
            ('gotifys://example.com/FakeToken', 'https://example.com/message',
             {'Content-type': 'application/json', 'X-gotify-key': 'FakeToken'}, {'title': 'Title', 'message': 'Body'}),
            ('pover://Fake%55ser@FakeToken', 'https://api.pushover.net/1/messages.json',
             {'Content-type': 'application/x-www-form-urlencoded'},
             {'user': ['FakeUser'], 'token': ['FakeToken'], 'title': ['Title'], 'message': ['Body']}),
            ('json://example.com/Path?key=Fake%20Token', 'http://example.com/Path?key=Fake%20Token',
             {'Content-type': 'application/json'}, {'title': 'Title', 'body': 'Body', 'type': 'info'}),
            ('jsons://example.com/Path', 'https://example.com/Path',
             {'Content-type': 'application/json'}, {'title': 'Title', 'body': 'Body', 'type': 'info'}),
        )
        for url, endpoint, headers, body in cases:
            with self.subTest(url=url), patch.object(mod, 'urlopen') as http:
                self.assertEqual(mod.notify(url, 'Title', 'Body', timeout=3), [])
                http.assert_called_once()
                request, = http.call_args.args
                self.assertEqual(request.full_url, endpoint)
                self.assertEqual(request.get_method(), 'POST')
                self.assertEqual(dict(request.header_items()), headers)
                content_type = headers['Content-type']
                if content_type == 'application/json':
                    data = json.loads(request.data)
                elif content_type == 'application/x-www-form-urlencoded':
                    data = parse_qs(request.data.decode())
                else:
                    data = request.data
                self.assertEqual(data, body)
                self.assertEqual(http.call_args.kwargs['timeout'], 3)
                self.assertTrue(http.call_args.kwargs['context'].check_hostname)

    def test_smtp_modes_and_relay(self):
        for security, credential, port in (('starttls', True, 587), ('ssl', True, 465), ('none', False, 2525)):
            with (self.subTest(security=security), patch.object(mod.smtplib, 'SMTP') as smtp,
                  patch.object(mod.smtplib, 'SMTP_SSL') as smtp_ssl):
                factory = smtp_ssl if security == 'ssl' else smtp
                server = factory.return_value.__enter__.return_value
                server.send_message.return_value = {}
                authority = 'FakeUser%40example.com:Fake%20Pass@example.net' if credential else 'example.net:2525'
                url = f'mailto://{authority}?to=a@example.com,b@example.com&security={security}'
                self.assertEqual(mod.notify(url, 'Title', 'Body'), [])
                self.assertEqual(factory.call_args.args, ('example.net', port))
                self.assertEqual(factory.call_args.kwargs['timeout'], 20)
                if security == 'ssl':
                    self.assertTrue(factory.call_args.kwargs['context'].check_hostname)
                if security == 'starttls':
                    self.assertTrue(server.starttls.call_args.kwargs['context'].check_hostname)
                else:
                    server.starttls.assert_not_called()
                if credential:
                    server.login.assert_called_once_with('FakeUser@example.com', 'Fake Pass')
                else:
                    server.login.assert_not_called()
                msg, = server.send_message.call_args.args
                self.assertEqual(msg['From'], 'FakeUser@example.com' if credential else 'dispatcharr@localhost')
                self.assertEqual(msg['To'], 'a@example.com, b@example.com')
                self.assertEqual(msg['Subject'], 'Title')
                self.assertEqual(msg.get_content(), 'Body\n')

    def test_telegram_and_discord_split_without_losing_text(self):
        message = 'x' * 10000 + 'Ω'
        for url, key, size in (('tgram://123:FakeToken/1', 'text', 3900),
                               ('discord://FakeID/FakeToken', 'content', 1900)):
            with self.subTest(key=key), patch.object(mod, 'urlopen') as http:
                self.assertEqual(mod.notify(url, 'Title', message), [])
                parts = [json.loads(call.args[0].data)[key] for call in http.call_args_list]
                self.assertEqual(''.join(parts), 'Title\n' + message)
                self.assertEqual([len(part) for part in parts[:-1]], [size] * (len(parts) - 1))
                self.assertLessEqual(len(parts[-1]), size)

    def test_test_alert_url_separators_and_blank_setting(self):
        plugin = mod.Plugin()
        for separator in (' ', '\n'):
            settings = {'notify_urls': separator.join(('jsons://example.com/One', 'jsons://example.com/Two'))}
            with patch.object(mod, 'urlopen') as http, patch('socket.gethostname', return_value='FakeHost'):
                result = plugin.run('test_alert', {}, {'settings': settings})
                self.assertEqual(result['status'], 'ok')
                self.assertEqual([call.args[0].full_url for call in http.call_args_list],
                                 ['https://example.com/One', 'https://example.com/Two'])
                self.assertEqual(json.loads(http.call_args.args[0].data)['title'], 'FakeHost: Stream Usage test alert')
        with patch.object(mod, 'urlopen') as http:
            self.assertEqual(plugin.run('test_alert', {}, {'settings': {}})['status'], 'warning')
            http.assert_not_called()

    def test_safe_errors_in_return_values_action_and_logs(self):
        urls = ('mailto://FakeUser:FakePass@example.com?to=a@example.net '
                'tgram://123:FakeBotToken/42 pover://FakeMalformed '
                'fake://FakeSchemeSecret jsons://example.com/healthy')
        expected = ['target 1 (email): SMTP error 535', 'target 2 (telegram): HTTP 401',
                    'target 3 (pushover): invalid target', 'target 4: unsupported scheme']

        def respond(request, **kwargs):
            if request.host == 'api.telegram.org':
                raise mod.HTTPError(request.full_url, 401, 'FakeBotToken', {}, None)
            return http.return_value

        with patch.object(mod, 'urlopen') as http, patch.object(mod.smtplib, 'SMTP') as smtp:
            http.side_effect = respond
            smtp.return_value.__enter__.return_value.login.side_effect = mod.smtplib.SMTPAuthenticationError(535, b'FakePass')
            self.assertCountEqual(mod.notify(urls, 'Title', 'Body'), expected)
            with self.assertLogs(mod.logger, 'WARNING') as logs:
                result = mod.Plugin().run('test_alert', {}, {'settings': {'notify_urls': urls}})
            self.assertEqual(result['status'], 'warning')
            self.assertCountEqual(result['message'].splitlines(), expected)
            self.assertCountEqual([record.getMessage() for record in logs.records], expected)
            self.assertEqual([call.args[0].host for call in http.call_args_list],
                             ['api.telegram.org', 'example.com', 'api.telegram.org', 'example.com'])

    def test_safe_transport_errors(self):
        url = 'jsons://example.com/FakeSecret'
        for error, reason in ((TimeoutError('FakeSecret'), 'timed out'),
                              (mod.ssl.SSLError('FakeSecret'), 'TLS error'),
                              (OSError('FakeSecret'), 'connection failed')):
            with patch.object(mod, 'urlopen', side_effect=error):
                self.assertEqual(mod.notify(url, 'Title', 'Body'), [f'target 1 (json): {reason}'])


if __name__ == '__main__':
    unittest.main()
