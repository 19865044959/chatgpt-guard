#!/usr/bin/env python3
"""ChatGPT 节点守护：监控 ChatGPT 连通性，超时自动切换 Clash Party 节点。"""
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / 'config.json'
LOG_PATH = BASE_DIR / 'guard.log'
PIPE_ROOT = '\\\\.\\pipe'

DEFAULTS = {
    "proxy": "http://127.0.0.1:7899",
    "probe_url": "https://chatgpt.com/cdn-cgi/trace",
    "probe_timeout": 5,
    "probe_interval": 10,
    "fail_threshold": 2,
    "codex_log_db": "C:/Users/zhanghuanyu/.codex/logs_2.sqlite",
    "codex_log_poll": 5,
    "stream_retry_window": 60,
    "stream_retry_threshold": 3,
    "cooldown": 60,
    "full_fail_cooldown": 120,
    "switch_verify_delay": 2,
    "group": "主代理",
    "nodes": ["中转线路2-日本01", "美国aw4", "中转线路2-韩国01", "日本aw4", "美国aw3",
              "新加坡aw3", "中转线路2-新加坡01", "中转线路2-新加坡02", "中转线路2-法国01"],
}

_log_lock = threading.Lock()


def load_config(path=None):
    path = Path(path) if path is not None else CONFIG_PATH
    loaded = json.loads(path.read_text(encoding='utf-8'))
    return {**DEFAULTS, **loaded}


def log(msg):
    line = datetime.now().strftime('%Y-%m-%d %H:%M:%S') + ' ' + msg
    with _log_lock:
        try:
            if LOG_PATH.exists() and LOG_PATH.stat().st_size > 5 * 1024 * 1024:
                LOG_PATH.write_text('', encoding='utf-8')
            with open(LOG_PATH, 'a', encoding='utf-8') as f:
                f.write(line + '\n')
        except OSError:
            pass
        if sys.stdout:
            try:
                print(line)
            except Exception:
                pass


def decode_chunked(data):
    out = bytearray()
    while data:
        line, sep, rest = data.partition(b'\r\n')
        if not sep:
            break
        try:
            size = int(line.split(b';')[0], 16)
        except ValueError:
            break
        if size == 0:
            break
        out += rest[:size]
        data = rest[size + 2:]
    return bytes(out)


def parse_response(raw):
    head, sep, body = raw.partition(b'\r\n\r\n')
    if not sep:
        raise ValueError('malformed HTTP response')
    status_line = head.split(b'\r\n', 1)[0].decode('latin1')
    parts = status_line.split()
    if len(parts) < 2:
        raise ValueError('malformed status line')
    status = int(parts[1])
    if b'transfer-encoding: chunked' in head.lower():
        body = decode_chunked(body)
    return status, body


class ClashPipe:
    def __init__(self, group='主代理'):
        self.group = group
        self._pipe = None

    def _find(self):
        try:
            for name in os.listdir(PIPE_ROOT):
                if 'MihomoParty' in name and 'mihomo-admin-' in name:
                    return PIPE_ROOT + '\\' + name
        except OSError:
            return None
        return None

    def _send(self, pipe, method, path, body):
        data = json.dumps(body, ensure_ascii=False).encode('utf-8') if body is not None else b''
        head = (f'{method} {path} HTTP/1.1\r\nHost: localhost\r\n'
                f'Content-Type: application/json\r\nContent-Length: {len(data)}\r\n'
                f'Connection: close\r\n\r\n').encode('utf-8')
        with open(pipe, 'r+b', buffering=0) as f:
            f.write(head + data)
            chunks = []
            while True:
                c = f.read(4096)
                if not c:
                    break
                chunks.append(c)
        return b''.join(chunks)

    def _request(self, method, path, body=None):
        last_err = None
        for attempt in range(2):
            pipe = self._pipe or self._find()
            if not pipe:
                raise ConnectionError('Clash Party pipe not found')
            try:
                raw = self._send(pipe, method, path, body)
                self._pipe = pipe
                return parse_response(raw)
            except OSError as e:
                last_err = e
                self._pipe = None
                if attempt == 1:
                    raise
        raise last_err

    def current_node(self):
        try:
            status, body = self._request('GET', '/proxies/' + urllib.parse.quote(self.group))
        except (OSError, ConnectionError, ValueError):
            return None
        if status != 200:
            return None
        try:
            return json.loads(body).get('now')
        except (ValueError, AttributeError):
            return None

    def set_node(self, node):
        status, _ = self._request('PUT', '/proxies/' + urllib.parse.quote(self.group),
                                  {'name': node})
        return status == 204


def probe(url, proxy_url=None, timeout=5.0):
    t0 = time.monotonic()
    try:
        if proxy_url:
            proxy = urllib.request.ProxyHandler({'http': proxy_url, 'https': proxy_url})
        else:
            proxy = urllib.request.ProxyHandler({})
        opener = urllib.request.build_opener(proxy)
        req = urllib.request.Request(url, headers={'User-Agent': 'chatgpt-guard/1.0'})
        with opener.open(req, timeout=timeout) as r:
            r.read(64)
            ok = r.status == 200
            return ok, time.monotonic() - t0, f'HTTP {r.status}'
    except Exception as e:
        return False, time.monotonic() - t0, repr(e)


class CodexLogWatcher:
    def __init__(self, db_path, window=60.0, threshold=3):
        self.db_path = str(db_path)
        self.window = window
        self.threshold = threshold
        self.last_id = None
        self.retry_ts = deque()

    def poll(self, now=None):
        now = time.time() if now is None else now
        uri = 'file:' + Path(self.db_path).as_posix() + '?mode=ro'
        try:
            con = sqlite3.connect(uri, uri=True, timeout=1)
        except (sqlite3.Error, OSError):
            return False, ''
        try:
            if self.last_id is None:
                row = con.execute('select coalesce(max(id), 0) from logs').fetchone()
                self.last_id = row[0]
                return False, ''
            rows = con.execute(
                'select id, ts, level, target, feedback_log_body from logs '
                'where id > ? order by id limit 500', (self.last_id,)).fetchall()
        except (sqlite3.Error, OSError):
            return False, ''
        finally:
            try:
                con.close()
            except sqlite3.Error:
                pass
        triggered = False
        reason = ''
        for row_id, _ts, _level, target, body in rows:
            self.last_id = row_id
            body = body or ''
            if target == 'codex_core::client' and 'request_timeout' in body:
                triggered = True
                reason = 'codex request_timeout'
            elif (target == 'codex_core::responses_retry'
                  and 'retrying response stream' in body):
                self.retry_ts.append(now)
        while self.retry_ts and now - self.retry_ts[0] > self.window:
            self.retry_ts.popleft()
        if len(self.retry_ts) >= self.threshold:
            triggered = True
            if not reason:
                reason = 'codex stream retries'
        if triggered:
            self.retry_ts.clear()
        return triggered, reason


def next_node(current, nodes):
    if current in nodes:
        return nodes[(nodes.index(current) + 1) % len(nodes)]
    return nodes[0]


def do_switch(pipe, nodes, cfg, probe_fn=None, sleep_fn=None):
    probe_fn = probe_fn or probe
    sleep_fn = sleep_fn or time.sleep
    current = pipe.current_node()
    start = (nodes.index(current) + 1) % len(nodes) if current in nodes else 0
    for i in range(len(nodes)):
        node = nodes[(start + i) % len(nodes)]
        try:
            if not pipe.set_node(node):
                continue
        except Exception:
            continue
        sleep_fn(cfg['switch_verify_delay'])
        ok, _elapsed, _detail = probe_fn(cfg['probe_url'], cfg['proxy'],
                                         cfg['probe_timeout'])
        if ok:
            return True, node
    return False, None


class Guard:
    def __init__(self, cfg, pipe=None, probe_fn=None, sleep_fn=None):
        self.cfg = cfg
        self.pipe = pipe if pipe is not None else ClashPipe(cfg['group'])
        self.probe_fn = probe_fn or probe
        self.sleep_fn = sleep_fn or time.sleep
        self.enabled = True
        self.fail_count = 0
        self.cooldown_until = 0.0
        self.last_probe = 0.0
        self.last_codex_poll = 0.0
        self.watcher = CodexLogWatcher(cfg['codex_log_db'], cfg['stream_retry_window'],
                                       cfg['stream_retry_threshold'])

    def set_enabled(self, enabled):
        self.enabled = enabled
        if enabled:
            self.fail_count = 0
            self.last_probe = 0.0
        log('监控开启' if enabled else '监控已暂停')

    def on_probe(self, ok, now):
        if ok:
            self.fail_count = 0
            return False
        self.fail_count += 1
        if self.fail_count >= self.cfg['fail_threshold']:
            return self.trigger(f'probe failed x{self.fail_count}', now)
        return False

    def on_codex(self, reason, now):
        return self.trigger('codex: ' + reason, now)

    def trigger(self, reason, now):
        if now < self.cooldown_until:
            log(f'冷却中，跳过切换（{reason}）')
            return False
        try:
            ok, node = do_switch(self.pipe, self.cfg['nodes'], self.cfg,
                                 probe_fn=self.probe_fn, sleep_fn=self.sleep_fn)
        except Exception as e:
            log(f'切换异常（{reason}）：{e!r}')
            self.cooldown_until = now + self.cfg['cooldown']
            return False
        if ok:
            log(f'已切换到节点 {node}（原因：{reason}）')
            self.fail_count = 0
            self.cooldown_until = now + self.cfg['cooldown']
            return True
        log(f'所有候选节点均失败（原因：{reason}）')
        self.cooldown_until = now + self.cfg['full_fail_cooldown']
        return False
