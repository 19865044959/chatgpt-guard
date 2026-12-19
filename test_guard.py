import http.server
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path

import guard

guard.LOG_PATH = Path(tempfile.gettempdir()) / 'chatgpt-guard-test.log'


class TestConfigAndPipeParsing(unittest.TestCase):
    def test_load_config_defaults_when_key_missing(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / 'config.json'
            p.write_text(json.dumps({'probe_interval': 30}), encoding='utf-8')
            cfg = guard.load_config(p)
            self.assertEqual(cfg['probe_interval'], 30)
            self.assertEqual(cfg['fail_threshold'], guard.DEFAULTS['fail_threshold'])
            self.assertEqual(cfg['group'], '主代理')
            self.assertEqual(cfg['scan_interval'], guard.DEFAULTS['scan_interval'])

    def test_decode_chunked_basic(self):
        raw = b'5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n'
        self.assertEqual(guard.decode_chunked(raw), b'hello world')

    def test_parse_response_204_no_body(self):
        raw = b'HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n'
        status, body = guard.parse_response(raw)
        self.assertEqual(status, 204)
        self.assertEqual(body, b'')

    def test_parse_response_chunked_json(self):
        payload = '{"now": "x"}'.encode('utf-8')
        raw = (b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n'
               + hex(len(payload))[2:].encode() + b'\r\n' + payload + b'\r\n0\r\n\r\n')
        status, body = guard.parse_response(raw)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {'now': 'x'})


class FakePipeForRetry(guard.ClashPipe):
    def __init__(self):
        super().__init__('主代理')
        self.found = ['p1', 'p2']
        self.send_calls = []

    def _find(self):
        return self.found.pop(0) if self.found else None

    def _send(self, pipe, method, path, body):
        self.send_calls.append((pipe, method))
        if pipe == 'p1':
            raise OSError('pipe gone')
        return b'HTTP/1.1 204 No Content\r\n\r\n'


class TestVpnGuardPrimitives(unittest.TestCase):
    def test_candidate_nodes_filters_groups_hk_and_403(self):
        members = ['自动选择(Smart Group)', '香港01', '美国专属', '中转线路2-美国',
                   '新加坡aw4', '中转线路2-日本01']
        proxies = {
            '自动选择(Smart Group)': {'type': 'Smart'},
            '香港01': {'type': 'vless'}, '美国专属': {'type': 'vless'},
            '中转线路2-美国': {'type': 'vless'},
            '新加坡aw4': {'type': 'anytls'}, '中转线路2-日本01': {'type': 'vless'},
        }
        cfg = dict(guard.DEFAULTS, exclude_keywords=['香港'],
                   exclude_nodes=['美国专属', '中转线路2-美国'])
        self.assertEqual(guard.candidate_nodes(members, proxies, cfg),
                         ['新加坡aw4', '中转线路2-日本01'])

    def test_node_monitor_health_and_median_score(self):
        m = guard.NodeMonitor(3)
        m.record('a', 100)
        self.assertTrue(m.healthy('a'))
        self.assertEqual(m.score('a'), 100)
        m.record('a', None)
        self.assertFalse(m.healthy('a'))
        self.assertIsNone(m.score('a'))
        m.record('a', 120)
        self.assertTrue(m.healthy('a'))
        self.assertEqual(m.score('a'), 110)
        m.record('b', None); m.record('b', None); m.record('b', 50)
        self.assertFalse(m.healthy('b'))          # 3 样本仅 1 成功
        m.record('b', 60)
        self.assertTrue(m.healthy('b'))
        self.assertEqual(m.score('b'), 55)
        self.assertEqual(m.ranking(), [('b', 55), ('a', 110)])
        self.assertEqual(m.best(exclude=('b',)), ('a', 110))

    def test_scan_nodes_collects_delays_and_failures(self):
        class P:
            def delay_test(self, node, url, timeout_ms):
                return 100 if node == 'a' else None
        self.assertEqual(guard.scan_nodes(P(), ['a', 'b'], 'u', 1000, 2),
                         {'a': 100, 'b': None})

    def test_filter_connection_ids_matches_chains(self):
        conns = [{'id': 'c1', 'chains': ['A', '主代理']},
                 {'id': 'c2', 'chains': ['B', '主代理']}]
        self.assertEqual(guard.filter_connection_ids(conns, 'A'), ['c1'])


class TestClashPipeRetry(unittest.TestCase):
    def test_rediscovers_pipe_after_oserror(self):
        p = FakePipeForRetry()
        self.assertTrue(p.set_node('x'))
        self.assertEqual([c[0] for c in p.send_calls], ['p1', 'p2'])
        self.assertTrue(p.set_node('y'))
        self.assertEqual(p.send_calls[-1][0], 'p2')  # cached


class _Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b'ok')
    def log_message(self, *a): pass


class TestProbe(unittest.TestCase):
    def test_probe_ok_against_local_server(self):
        srv = http.server.HTTPServer(('127.0.0.1', 0), _Handler)
        th = threading.Thread(target=srv.serve_forever, daemon=True); th.start()
        try:
            ok, elapsed, detail = guard.probe(f'http://127.0.0.1:{srv.server_port}/', None, 2)
            self.assertTrue(ok)
            self.assertGreaterEqual(elapsed, 0)
            self.assertIn('200', detail)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_probe_fail_closed_port(self):
        ok, elapsed, detail = guard.probe('http://127.0.0.1:1/', None, 1)
        self.assertFalse(ok)


def _make_log_db(path):
    con = sqlite3.connect(path)
    con.execute('CREATE TABLE logs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, level TEXT, target TEXT, feedback_log_body TEXT)')
    con.commit()
    return con


class TestCodexLogWatcher(unittest.TestCase):
    def test_missing_db_returns_no_trigger(self):
        w = guard.CodexLogWatcher('/nonexistent/x.sqlite')
        self.assertEqual(w.poll(1000.0), (False, ''))

    def test_request_timeout_row_triggers(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, 'logs.sqlite')
            con = _make_log_db(db)
            con.execute("INSERT INTO logs (ts, level, target, feedback_log_body) VALUES (1,'WARN','old','old')")
            con.commit()
            w = guard.CodexLogWatcher(db)
            self.assertEqual(w.poll(1000.0), (False, ''))  # 初始化 last_id
            con.execute("INSERT INTO logs (ts, level, target, feedback_log_body) VALUES (2,'WARN','codex_core::client','falling back to HTTP reason=\"request_timeout\"')")
            con.commit(); con.close()
            trig, reason = w.poll(1001.0)
            self.assertTrue(trig)
            self.assertIn('timeout', reason)

    def test_stream_retries_trigger_at_threshold(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, 'logs.sqlite')
            con = _make_log_db(db)
            con.commit()
            w = guard.CodexLogWatcher(db, window=60.0, threshold=3)
            w.poll(1000.0)
            ins = "INSERT INTO logs (ts, level, target, feedback_log_body) VALUES (?, 'WARN', 'codex_core::responses_retry', 'retrying response stream retries=1')"
            con.execute(ins, (2,)); con.commit()
            con.execute(ins, (3,)); con.commit(); con.close()
            self.assertEqual(w.poll(1001.0), (False, ''))   # 2 次不触发
            con = sqlite3.connect(db); con.execute(ins, (4,)); con.commit(); con.close()
            trig, reason = w.poll(1002.0)
            self.assertTrue(trig)

    def test_old_retries_expire_outside_window(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, 'logs.sqlite')
            con = _make_log_db(db); con.commit()
            w = guard.CodexLogWatcher(db, window=60.0, threshold=3)
            w.poll(1000.0)
            ins = "INSERT INTO logs (ts, level, target, feedback_log_body) VALUES (?, 'WARN', 'codex_core::responses_retry', 'retrying response stream')"
            for ts in (2, 3):
                con.execute(ins, (ts,)); con.commit()
            con.close()
            self.assertEqual(w.poll(1001.0), (False, ''))
            con = sqlite3.connect(db); con.execute(ins, (4,)); con.commit(); con.close()
            self.assertEqual(w.poll(1100.0), (False, ''))


class ScanFakePipe:
    def __init__(self, current='a', members=('a', 'b'), delays=None):
        self.current = current
        self.set_calls = []
        self.closed_nodes = []
        self.members = list(members)
        self.delays = delays or {}

    def current_node(self):
        return self.current

    def set_node(self, node):
        self.set_calls.append(node)
        self.current = node
        return True

    def close_connections_for_node(self, node):
        self.closed_nodes.append(node)
        return 1

    def group_members(self):
        return list(self.members)

    def all_proxies(self):
        return {n: {'type': 'vless'} for n in self.members}

    def delay_test(self, node, url, timeout_ms):
        return self.delays.get(node)


class TestScanAndManual(unittest.TestCase):
    def test_manual_switch_scans_and_picks_fastest(self):
        pipe = ScanFakePipe('a', ['a', 'b'], {'a': 150, 'b': 60})
        g = guard.Guard(dict(guard.DEFAULTS), pipe=pipe,
                        probe_fn=lambda *a: (True, 0.1, ''),
                        sleep_fn=lambda s: None)
        self.assertTrue(g.manual_switch(time.time()))
        self.assertEqual(pipe.current, 'b')
        self.assertEqual(pipe.set_calls, ['b'])
        self.assertEqual(pipe.closed_nodes, [])

    def test_scan_candidates_empty_when_group_missing(self):
        pipe = ScanFakePipe('a', [], {})
        self.assertEqual(guard.scan_candidates(pipe, dict(guard.DEFAULTS)), ([], {}))

    def test_manual_switch_noop_when_current_is_fastest(self):
        pipe = ScanFakePipe('a', ['a', 'b'], {'a': 60, 'b': 150})
        g = guard.Guard(dict(guard.DEFAULTS), pipe=pipe,
                        probe_fn=lambda *a: (True, 0.1, ''),
                        sleep_fn=lambda s: None)
        self.assertTrue(g.manual_switch(time.time()))
        self.assertEqual(pipe.current, 'a')
        self.assertEqual(pipe.set_calls, [])

    def test_monitor_loop_handles_manual_request(self):
        pipe = ScanFakePipe('a', ['a', 'b'], {'a': 100, 'b': 95})
        cfg = dict(guard.DEFAULTS, probe_interval=999, codex_log_poll=999,
                   scan_interval=999)
        g = guard.Guard(cfg, pipe=pipe, probe_fn=lambda *a: (True, 0.1, ''),
                        sleep_fn=lambda s: None)
        g.manual_requested = True
        stop = threading.Event()
        th = threading.Thread(target=guard.monitor_loop, args=(g, stop), daemon=True)
        th.start()
        time.sleep(1.3)
        stop.set()
        th.join(timeout=2)
        self.assertEqual(pipe.current, 'b')
        self.assertFalse(g.manual_requested)


class FakePipe:
    def __init__(self, current='a', set_ok=True):
        self.current = current
        self.set_calls = []
        self.set_ok = set_ok
        self.closed_nodes = []

    def current_node(self):
        return self.current

    def set_node(self, node):
        self.set_calls.append(node)
        if self.set_ok:
            self.current = node
        return self.set_ok

    def close_connections_for_node(self, node):
        self.closed_nodes.append(node)
        return 1


class TestRotationAndGuard(unittest.TestCase):
    def _guard(self, current='a', candidates=('a', 'b'), **overrides):
        pipe = FakePipe(current=current)
        cfg = dict(guard.DEFAULTS, **overrides)
        g = guard.Guard(cfg, pipe=pipe, probe_fn=lambda *a: (True, 0.1, ''),
                        sleep_fn=lambda s: None)
        g.candidates = list(candidates)
        return g, pipe

    def test_do_switch_tries_candidates_until_verify_ok(self):
        pipe = FakePipe(current='a')
        calls = []

        def fake_probe(url, proxy, timeout):
            calls.append(pipe.current)
            return (pipe.current == 'c', 0.1, '')

        ok, node = guard.do_switch(
            pipe, ['b', 'c'],
            {'probe_url': 'x', 'proxy': 'y', 'probe_timeout': 1, 'switch_verify_delay': 0},
            probe_fn=fake_probe, sleep_fn=lambda s: None)
        self.assertTrue(ok)
        self.assertEqual(node, 'c')
        self.assertEqual(pipe.set_calls, ['b', 'c'])

    def test_do_switch_all_candidates_fail(self):
        pipe = FakePipe(current='a')
        ok, node = guard.do_switch(
            pipe, ['a', 'b'],
            {'probe_url': 'x', 'proxy': 'y', 'probe_timeout': 1, 'switch_verify_delay': 0},
            probe_fn=lambda *a: (False, 0.1, ''), sleep_fn=lambda s: None)
        self.assertFalse(ok)
        self.assertIsNone(node)
        self.assertEqual(pipe.set_calls, ['b'])

    def test_guard_threshold_and_cooldown(self):
        g, pipe = self._guard(fail_threshold=2, cooldown=60,
                              full_fail_cooldown=120, switch_verify_delay=0)
        self.assertFalse(g.on_probe(False, 1000.0))      # 1 次失败不触发
        self.assertTrue(g.on_probe(False, 1001.0))       # 连续 2 次 → 切换
        self.assertEqual(pipe.set_calls, ['b'])
        self.assertFalse(g.on_probe(False, 1010.0))      # 冷却内不再切
        self.assertEqual(pipe.set_calls, ['b'])
        self.assertTrue(g.on_codex('codex request_timeout', 1070.0))  # 冷却过后再触发
        self.assertEqual(pipe.set_calls, ['b', 'a'])

    def test_guard_probe_ok_resets_fail_count(self):
        g, pipe = self._guard(fail_threshold=2)
        g.on_probe(False, 1000.0)
        g.on_probe(True, 1001.0)
        g.on_probe(False, 1002.0)
        self.assertEqual(pipe.set_calls, [])

    def test_guard_all_fail_extends_cooldown(self):
        g, pipe = self._guard(fail_threshold=1, cooldown=60,
                              full_fail_cooldown=120, switch_verify_delay=0)
        state = {'fail': True}

        def probe_fn(*a):
            return (not state['fail'], 0.1, '')

        g.probe_fn = probe_fn
        self.assertFalse(g.trigger('probe', 1000.0))   # 全失败
        self.assertEqual(len(pipe.set_calls), 1)
        self.assertAlmostEqual(g.cooldown_until, 1120.0, delta=1.0)
        self.assertFalse(g.trigger('probe', 1060.0))   # 120s 冷却内：直接跳过
        self.assertEqual(len(pipe.set_calls), 1)
        state['fail'] = False
        self.assertTrue(g.trigger('probe', 1121.0))    # 冷却结束，下一次成功

    def test_guard_calls_on_change_after_switch(self):
        pipe = FakePipe(current='a')
        cfg = dict(guard.DEFAULTS, fail_threshold=1)
        changes = []
        g = guard.Guard(cfg, pipe=pipe, probe_fn=lambda *a: (True, 0.1, ''),
                        sleep_fn=lambda s: None, on_change=lambda: changes.append(1))
        g.candidates = ['a', 'b']
        self.assertTrue(g.trigger('probe', 1000.0))
        self.assertEqual(len(changes), 1)   # 自动切换后通知托盘刷新

    def test_on_scan_switches_when_current_unhealthy_and_closes_old(self):
        g, pipe = self._guard('a', ('a', 'b', 'c'))
        g.monitor.record('a', 100)
        self.assertTrue(g.on_scan({'a': None, 'b': 80, 'c': 120}, 1000.0))
        self.assertEqual(pipe.current, 'b')
        self.assertIn('a', pipe.closed_nodes)

    def test_on_scan_high_latency_switches_to_best_under_threshold(self):
        g, pipe = self._guard('a', ('a', 'b', 'c'))
        for node, delay in (('a', 500), ('b', 420), ('c', 150)):
            g.monitor.record(node, delay)
        self.assertTrue(g.on_scan({'a': 500, 'b': 420, 'c': 150}, 1000.0))
        self.assertEqual(pipe.current, 'c')
        self.assertIn('a', pipe.closed_nodes)

    def test_on_scan_proactive_faster_needs_ratio_and_gain(self):
        g, pipe = self._guard('a', ('a', 'b'))
        g.monitor.record('a', 100)
        g.monitor.record('b', 80)
        self.assertFalse(g.on_scan({'a': 100, 'b': 80}, 1000.0))
        self.assertEqual(pipe.current, 'a')
        self.assertEqual(pipe.set_calls, [])

        g2, pipe2 = self._guard('a', ('a', 'b'))
        g2.monitor.record('a', 300)
        g2.monitor.record('b', 100)
        self.assertTrue(g2.on_scan({'a': 300, 'b': 100}, 1000.0))
        self.assertEqual(pipe2.current, 'b')
        self.assertEqual(pipe2.closed_nodes, [])   # 主动切换不断旧连接

    def test_on_scan_skips_proactive_when_current_not_candidate(self):
        g, pipe = self._guard('自动选择(Smart Group)', ('a', 'b'))
        self.assertFalse(g.on_scan({'a': 100, 'b': 50}, 1000.0))
        self.assertEqual(pipe.set_calls, [])

    def test_trigger_respects_cooldown_and_full_fail(self):
        g, pipe = self._guard('a', ('a', 'b'))
        g.cooldown_until = 2000.0
        self.assertFalse(g.trigger('x', 1000.0))
        self.assertEqual(pipe.current, 'a')
        self.assertEqual(pipe.set_calls, [])

        g2, pipe2 = self._guard('a', ('a', 'b'))
        g2.probe_fn = lambda *a: (False, 0.1, '')
        self.assertFalse(g2.trigger('x', 1000.0))
        self.assertAlmostEqual(g2.cooldown_until, 1120.0, delta=1.0)
        self.assertFalse(g2.trigger('x', 1050.0))
        self.assertEqual(pipe2.set_calls, ['b'])

    def test_trigger_cooldown_accounts_for_elapsed_switch_time(self):
        from unittest import mock
        g, pipe = self._guard('a', ('a', 'b'))
        with mock.patch('guard.time.monotonic', side_effect=[1000.0, 1125.0]):
            self.assertTrue(g.trigger('probe', 2000.0))
        self.assertEqual(g.cooldown_until, 2185.0)

    def test_on_scan_ignores_nodes_no_longer_in_candidates(self):
        g, pipe = self._guard('a', ('a', 'b'))
        g.monitor.record('ghost', 10)   # 已从订阅移除的幽灵节点，分数最低
        self.assertFalse(g.on_scan({'a': 100, 'b': 80}, 1000.0))
        self.assertEqual(pipe.set_calls, [])
        self.assertNotIn('ghost', g.monitor.samples)

    def test_resume_does_not_replay_events_from_pause(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, 'logs.sqlite')
            con = _make_log_db(db)
            con.commit()
            con.close()
            cfg = dict(guard.DEFAULTS, codex_log_db=db)
            g = guard.Guard(cfg, pipe=FakePipe(current='a'),
                            probe_fn=lambda *a: (True, 0.1, ''), sleep_fn=lambda s: None)
            g.watcher.poll(1000.0)   # 初始化 last_id
            g.set_enabled(False)
            con = sqlite3.connect(db)
            con.execute("INSERT INTO logs (ts, level, target, feedback_log_body) "
                        "VALUES (2, 'WARN', 'codex_core::client', 'request_timeout')")
            con.commit()
            con.close()
            g.set_enabled(True)
            trig, reason = g.watcher.poll(1001.0)
            self.assertFalse(trig)   # 暂停期间的超时事件不应在恢复时触发切换


if __name__ == '__main__':
    unittest.main()
