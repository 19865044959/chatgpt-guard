#!/usr/bin/env python3
"""ChatGPT 节点守护：监控 ChatGPT 连通性，超时自动切换 Clash Party 节点。"""
import concurrent.futures
import json
import os
import sqlite3
import statistics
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
    "proxy": "http://127.0.0.1:7890",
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
    "scan_interval": 60,
    "scan_timeout_ms": 3000,
    "scan_concurrency": 4,
    "history_size": 3,
    "high_latency_ms": 400,
    "switch_improve_ratio": 0.6,
    "switch_min_gain_ms": 50,
    "exclude_keywords": ["香港"],
    "exclude_nodes": ["美国专属", "中转线路2-美国"],
    "close_old_connections": True,
}

NON_NODE_TYPES = {'Selector', 'URLTest', 'Fallback', 'Smart', 'LoadBalance',
                  'Direct', 'Reject', 'Pass', 'Compatible'}

_log_lock = threading.Lock()


def load_config(path=None):
    path = Path(path) if path is not None else CONFIG_PATH
    loaded = json.loads(path.read_text(encoding='utf-8'))
    return {**DEFAULTS, **loaded}


def candidate_nodes(members, proxies, cfg):
    excluded = set(cfg.get('exclude_nodes') or [])
    keywords = cfg.get('exclude_keywords') or []
    out = []
    for name in members:
        meta = proxies.get(name)
        if not meta or meta.get('type') in NON_NODE_TYPES:
            continue
        if name in excluded or any(k in name for k in keywords):
            continue
        out.append(name)
    return out


def filter_connection_ids(connections, node):
    return [c['id'] for c in connections
            if c.get('id') and node in (c.get('chains') or [])]


class NodeMonitor:
    def __init__(self, history_size=3):
        self.history_size = history_size
        self.samples = {}

    def record(self, node, delay_ms):
        dq = self.samples.get(node)
        if dq is None:
            dq = self.samples[node] = deque(maxlen=self.history_size)
        dq.append(delay_ms)

    def retain(self, nodes):
        keep = set(nodes)
        for node in list(self.samples):
            if node not in keep:
                del self.samples[node]

    def _alive(self, node):
        s = list(self.samples.get(node, ()))
        if not s or s[-1] is None:
            return False
        ok = sum(1 for x in s if x is not None)
        return ok >= max(1, (len(s) + 1) // 2)

    def healthy(self, node):
        return self._alive(node)

    def score(self, node):
        if not self._alive(node):
            return None
        vals = [x for x in self.samples[node] if x is not None]
        return int(statistics.median(vals))

    def ranking(self):
        out = []
        for node in self.samples:
            sc = self.score(node)
            if sc is not None:
                out.append((node, sc))
        out.sort(key=lambda item: (item[1], item[0]))
        return out

    def best(self, exclude=()):
        for node, sc in self.ranking():
            if node not in exclude:
                return node, sc
        return None


def scan_nodes(pipe, nodes, url, timeout_ms, concurrency=4):
    def run(node):
        try:
            return node, pipe.delay_test(node, url, timeout_ms)
        except Exception:
            return node, None
    results = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        for node, delay in ex.map(run, nodes):
            results[node] = delay
    return results


def scan_candidates(pipe, cfg):
    cands = candidate_nodes(pipe.group_members(), pipe.all_proxies(), cfg)
    if not cands:
        return [], {}
    results = scan_nodes(pipe, cands, cfg['probe_url'], cfg['scan_timeout_ms'],
                         cfg['scan_concurrency'])
    return cands, results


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

    def group_members(self):
        try:
            status, body = self._request('GET', '/proxies/' + urllib.parse.quote(self.group))
        except (OSError, ConnectionError, ValueError):
            return []
        if status != 200:
            return []
        try:
            return list(json.loads(body).get('all') or [])
        except (ValueError, AttributeError, TypeError):
            return []

    def all_proxies(self):
        try:
            status, body = self._request('GET', '/proxies')
        except (OSError, ConnectionError, ValueError):
            return {}
        if status != 200:
            return {}
        try:
            return json.loads(body).get('proxies') or {}
        except (ValueError, AttributeError, TypeError):
            return {}

    def delay_test(self, node, url, timeout_ms):
        q = (f'/proxies/{urllib.parse.quote(node)}/delay'
             f'?url={urllib.parse.quote(url)}&timeout={int(timeout_ms)}')
        try:
            status, body = self._request('GET', q)
        except Exception:
            return None
        if status != 200:
            return None
        try:
            return int(json.loads(body)['delay'])
        except (ValueError, KeyError, TypeError):
            return None

    def connections(self):
        try:
            status, body = self._request('GET', '/connections')
        except (OSError, ConnectionError, ValueError):
            return []
        if status != 200:
            return []
        try:
            return list(json.loads(body).get('connections') or [])
        except (ValueError, AttributeError, TypeError):
            return []

    def close_connections_for_node(self, node):
        closed = 0
        for cid in filter_connection_ids(self.connections(), node):
            try:
                status, _ = self._request(
                    'DELETE', '/connections/' + urllib.parse.quote(cid, safe=''))
                if status in (200, 204):
                    closed += 1
            except Exception:
                continue
        return closed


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


def do_switch(pipe, candidates, cfg, probe_fn=None, sleep_fn=None):
    probe_fn = probe_fn or probe
    sleep_fn = sleep_fn or time.sleep
    current = pipe.current_node()
    for node in candidates:
        if node == current:
            continue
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
    def __init__(self, cfg, pipe=None, probe_fn=None, sleep_fn=None, on_change=None):
        self.cfg = cfg
        self.pipe = pipe if pipe is not None else ClashPipe(cfg['group'])
        self.probe_fn = probe_fn or probe
        self.sleep_fn = sleep_fn or time.sleep
        self.on_change = on_change
        self.enabled = True
        self.fail_count = 0
        self.cooldown_until = 0.0
        self.last_probe = 0.0
        self.last_codex_poll = 0.0
        self.monitor = NodeMonitor(cfg.get('history_size', 3))
        self.candidates = []
        self.pending_scan = None
        self.manual_requested = False
        self.watcher = CodexLogWatcher(cfg['codex_log_db'], cfg['stream_retry_window'],
                                       cfg['stream_retry_threshold'])

    def set_enabled(self, enabled):
        self.enabled = enabled
        if enabled:
            self.fail_count = 0
            self.last_probe = 0.0
            self.last_codex_poll = 0.0
            self.watcher.last_id = None
            self.watcher.retry_ts.clear()
        log('监控开启' if enabled else '监控已暂停')

    def on_probe(self, ok, now):
        if ok:
            self.fail_count = 0
            return False
        self.fail_count += 1
        if self.fail_count >= self.cfg['fail_threshold']:
            return self.trigger(f'probe failed x{self.fail_count}', now, reactive=True)
        return False

    def on_codex(self, reason, now):
        return self.trigger('codex: ' + reason, now, reactive=True)

    def manual_switch(self, now):
        try:
            cands, results = scan_candidates(self.pipe, self.cfg)
        except Exception as e:
            log(f'手动测速异常：{e!r}')
            cands, results = [], {}
        if cands:
            self.candidates = list(cands)
            self.monitor.retain(cands)
            for node, delay in results.items():
                self.monitor.record(node, delay)
            best = self.monitor.best()
            if best and best[0] == self.pipe.current_node():
                log(f'当前节点已是最快：{best[0]}（{best[1]}ms）')
                return True
        self.cooldown_until = 0.0
        return self.trigger('手动', now, reactive=False)

    def on_scan(self, results, now):
        self.monitor.retain(results.keys())
        for node, delay in results.items():
            self.monitor.record(node, delay)
        current = self.pipe.current_node()
        if current not in results:
            return False
        if not self.monitor.healthy(current):
            return self.trigger('scan: 当前节点测速失败', now, reactive=True)
        cur = self.monitor.score(current)
        best = self.monitor.best(exclude=(current,))
        if cur is None or best is None:
            return False
        best_node, best_score = best
        high = self.cfg['high_latency_ms']
        if cur > high and best_score < min(high, cur):
            return self.trigger(
                f'延迟过高 {cur}ms → {best_node} {best_score}ms',
                now, reactive=True)
        if (best_score <= cur * self.cfg['switch_improve_ratio']
                and cur - best_score >= self.cfg['switch_min_gain_ms']):
            return self.trigger(
                f'更快节点 {best_node} {best_score}ms < 当前 {cur}ms',
                now, reactive=False)
        return False

    def trigger(self, reason, now, reactive=True):
        if now < self.cooldown_until:
            log(f'冷却中，跳过切换（{reason}）')
            return False
        try:
            current = self.pipe.current_node()
        except Exception:
            current = None
        ordered = [n for n, _ in self.monitor.ranking() if n != current]
        ordered += [n for n in self.candidates if n != current and n not in ordered]
        t0 = time.monotonic()
        try:
            ok, node = do_switch(self.pipe, ordered, self.cfg,
                                 probe_fn=self.probe_fn, sleep_fn=self.sleep_fn)
        except Exception as e:
            log(f'切换异常（{reason}）：{e!r}')
            self.cooldown_until = now + (time.monotonic() - t0) + self.cfg['cooldown']
            return False
        finished = now + (time.monotonic() - t0)
        if ok:
            old_score = self.monitor.score(current) if current else None
            new_score = self.monitor.score(node)
            extra = (f'，延迟 {old_score}→{new_score}ms'
                     if old_score is not None and new_score is not None else '')
            log(f'已切换到节点 {node}（原因：{reason}{extra}）')
            if (reactive and self.cfg.get('close_old_connections', True)
                    and current):
                try:
                    n = self.pipe.close_connections_for_node(current)
                    log(f'已断开旧节点 {current} 的 {n} 条连接')
                except Exception as e:
                    log(f'断开旧节点连接失败：{e!r}')
            self.fail_count = 0
            self.cooldown_until = finished + self.cfg['cooldown']
            self._notify_change()
            return True
        log(f'所有候选节点均失败（原因：{reason}）')
        self.cooldown_until = finished + self.cfg['full_fail_cooldown']
        self._notify_change()
        return False

    def _notify_change(self):
        if self.on_change:
            try:
                self.on_change()
            except Exception:
                pass


def scan_worker(guard):
    try:
        cands, results = scan_candidates(guard.pipe, guard.cfg)
        guard.pending_scan = (cands, results)
    except Exception as e:
        log(f'测速异常：{e!r}')
        guard.pending_scan = ([], {})


def monitor_loop(guard, stop_event):
    cfg = guard.cfg
    last_ok_log = 0.0
    last_scan = 0.0
    scan_in_flight = False
    while not stop_event.wait(1.0):
        now = time.time()
        if guard.manual_requested:
            guard.manual_requested = False
            try:
                guard.manual_switch(now)
            except Exception as e:
                log(f'手动切换异常：{e!r}')
        if not guard.enabled:
            continue
        if guard.pending_scan is not None:
            cands, results = guard.pending_scan
            guard.pending_scan = None
            scan_in_flight = False
            if cands:
                guard.candidates = list(cands)
                guard.on_scan(results, now)
        if now - last_scan >= cfg['scan_interval'] and not scan_in_flight:
            last_scan = now
            scan_in_flight = True
            threading.Thread(target=scan_worker, args=(guard,), daemon=True).start()
        if now - guard.last_probe >= cfg['probe_interval']:
            guard.last_probe = now
            try:
                ok, elapsed, detail = guard.probe_fn(
                    cfg['probe_url'], cfg['proxy'], cfg['probe_timeout'])
            except Exception as e:
                ok, elapsed, detail = False, 0.0, repr(e)
            if not ok:
                log(f'探测失败 {elapsed:.1f}s {detail}')
            elif now - last_ok_log >= 60:
                log(f'探测成功 {elapsed:.1f}s')
                last_ok_log = now
            guard.on_probe(ok, now)
        if now - guard.last_codex_poll >= cfg['codex_log_poll']:
            guard.last_codex_poll = now
            try:
                trig, reason = guard.watcher.poll(now)
            except Exception:
                trig, reason = False, ''
            if trig:
                guard.on_codex(reason, now)


def run_tray(guard):
    import pystray
    from PIL import Image, ImageDraw

    stop_event = threading.Event()
    state = {'node': '…'}

    def make_icon(enabled):
        img = Image.new('RGBA', (64, 64), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        color = (34, 197, 94, 255) if enabled else (128, 128, 128, 255)
        draw.ellipse((6, 6, 58, 58), fill=color)
        return img

    def refresh_node_text():
        try:
            n = guard.pipe.current_node()
        except Exception:
            n = None
        state['node'] = n or '未知'
        try:
            icon.update_menu()
        except Exception:
            pass

    guard.on_change = refresh_node_text

    def toggle(icon, item):
        guard.set_enabled(not guard.enabled)
        icon.icon = make_icon(guard.enabled)
        icon.title = 'ChatGPT 节点守护' + ('' if guard.enabled else '（已暂停）')
        icon.update_menu()

    def manual_next(icon, item):
        guard.manual_requested = True

    def open_log(icon, item):
        try:
            os.startfile(str(LOG_PATH))
        except OSError:
            pass

    def quit_app(icon, item):
        stop_event.set()
        icon.stop()

    menu = pystray.Menu(
        pystray.MenuItem(lambda item: '暂停监控' if guard.enabled else '恢复监控', toggle),
        pystray.MenuItem('立即切换到最快节点', manual_next),
        pystray.MenuItem(lambda item: f'当前节点：{state["node"]}', None, enabled=False),
        pystray.MenuItem('打开日志', open_log),
        pystray.MenuItem('退出', quit_app),
    )
    icon = pystray.Icon('chatgpt-guard', make_icon(guard.enabled), 'ChatGPT 节点守护', menu)

    def setup(icon):
        icon.visible = True
        threading.Thread(target=monitor_loop, args=(guard, stop_event), daemon=True).start()
        log('托盘已启动，监控中')
        refresh_node_text()

    icon.run(setup=setup)


def main():
    import argparse

    parser = argparse.ArgumentParser(description='ChatGPT 节点守护')
    parser.add_argument('--check', action='store_true', help='探测一次并打印当前节点')
    parser.add_argument('--scan', action='store_true', help='测速并打印候选节点延迟排名')
    parser.add_argument('--next', action='store_true', help='立即测速并切换到最快节点')
    args = parser.parse_args()
    cfg = load_config(CONFIG_PATH)
    if args.check:
        pipe = ClashPipe(cfg['group'])
        print(f'当前节点：{pipe.current_node()}')
        ok, elapsed, detail = probe(cfg['probe_url'], cfg['proxy'], cfg['probe_timeout'])
        print(f'探测：{"成功" if ok else "失败"} {elapsed:.2f}s {detail}')
        sys.exit(0 if ok else 1)
    if args.scan:
        pipe = ClashPipe(cfg['group'])
        cands, results = scan_candidates(pipe, cfg)
        if not cands:
            print('没有可用候选节点')
            sys.exit(1)
        rows = sorted(results.items(),
                      key=lambda kv: (kv[1] is None, kv[1] if kv[1] is not None else 0))
        for node, delay in rows:
            print(f'{node}\t{delay}ms' if delay is not None else f'{node}\t失败')
        sys.exit(0)
    if args.next:
        g = Guard(cfg)
        try:
            ok = g.manual_switch(time.time())
        except Exception as e:
            print(f'切换失败：{e!r}')
            sys.exit(1)
        if ok:
            print(f'切换成功：{g.pipe.current_node()}')
        else:
            print('切换失败：所有候选节点均失败')
        sys.exit(0 if ok else 1)
    run_tray(Guard(cfg))


if __name__ == '__main__':
    main()
