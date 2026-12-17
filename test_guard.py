import http.server
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path

import guard


class TestConfigAndPipeParsing(unittest.TestCase):
    def test_load_config_defaults_when_key_missing(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / 'config.json'
            p.write_text(json.dumps({'probe_interval': 30}), encoding='utf-8')
            cfg = guard.load_config(p)
            self.assertEqual(cfg['probe_interval'], 30)
            self.assertEqual(cfg['fail_threshold'], guard.DEFAULTS['fail_threshold'])
            self.assertEqual(cfg['group'], '主代理')
            self.assertIn('中转线路2-日本01', cfg['nodes'])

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


if __name__ == '__main__':
    unittest.main()
