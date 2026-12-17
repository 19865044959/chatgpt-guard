# ChatGPT 节点守护 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 常驻 Windows 托盘的监控程序：ChatGPT 请求超时/探测失败时，自动把 Clash Party「主代理」切到下一个候选节点，并可在托盘随时开/关。

**Architecture:** 单文件 `guard.py`（Windows 系统 Python 3.13，仅额外依赖 `pystray`），通过 Clash Party 的命名管道（HTTP over named pipe）读/切节点；主动探测 `chatgpt.com/cdn-cgi/trace`（走 7899 代理）+ 只读轮询 `~/.codex/logs_2.sqlite` 中的超时事件；状态机处理失败阈值、冷却与候选轮换；`test_guard.py` 用 unittest 覆盖纯逻辑。

**Tech Stack:** Python 3.13 (Windows `C:\Users\zhanghuanyu\AppData\Local\Programs\Python\Python313\python.exe`), urllib, sqlite3, pystray + Pillow, named pipe via builtin `open(r'\\.\pipe\...', 'r+b', buffering=0)`.

**Spec:** `C:\Users\zhanghuanyu\chatgpt-guard\DESIGN.md`

## Global Constraints

- 项目目录：`C:\Users\zhanghuanyu\chatgpt-guard\`（WSL 路径 `/mnt/c/Users/zhanghuanyu/chatgpt-guard/`）
- 测试命令（在 WSL 里通过 Windows Python 跑）：
  `powershell.exe -NoProfile -Command "python C:\Users\zhanghuanyu\chatgpt-guard\test_guard.py -v"`
- 只有 `pystray` 是新依赖；`pystray` 只在 `run_tray()` 内部 import（测试/CLI 不依赖它）
- 候选节点默认顺序（config.json 可改）：`中转线路2-日本01, 美国aw4, 中转线路2-韩国01, 日本aw4, 美国aw3, 新加坡aw3, 中转线路2-新加坡01, 中转线路2-新加坡02, 中转线路2-法国01`
- 组名 `主代理`；代理 `http://127.0.0.1:7899`；探测地址 `https://chatgpt.com/cdn-cgi/trace`
- 所有代码文件 UTF-8；日志 `guard.log` 追加写，时间戳 `YYYY-mm-dd HH:MM:SS`
- 命名管道路径动态查找：`os.listdir(r'\\.\pipe')` 中匹配含 `MihomoParty` 且含 `mihomo-admin-` 的项，完整路径 = `r'\\.\pipe\\' + name`

## Review Focus

1. Clash Party 重启后管道名（含 PID）变化 → `ClashPipe` 必须自动重找管道并重试一次，而不是永久报错。
2. Codex 日志 DB 被占用/只读失败/文件不存在（应用没开过）→ `CodexLogWatcher.poll` 返回 `(False, '')` 不抛异常，下次继续。
3. `主代理` 当前值可能是组名（如「自动选择(Smart Group)」）而非节点 → `do_switch` 从候选列表第 1 个开始轮换，PUT 仍正常。
4. 切换后验证探测仍失败 → 继续试下一个候选（不是试一个就放弃）；全失败返回 `(False, None)`。
5. 探测异常（超时/DNS/TLS/代理拒连）→ 统一 `(False, elapsed, detail)`；单次失败不触发（需连续 `fail_threshold` 次）。

---

### Task 1: 骨架 + 配置加载 + 命名管道客户端

**Files:**
- Create: `C:\Users\zhanghuanyu\chatgpt-guard\guard.py`
- Create: `C:\Users\zhanghuanyu\chatgpt-guard\config.json`
- Create: `C:\Users\zhanghuanyu\chatgpt-guard\.gitignore`
- Create: `C:\Users\zhanghuanyu\chatgpt-guard\test_guard.py`

**Interfaces:**
- Consumes: 无
- Produces: `DEFAULTS: dict`；`load_config(path: Path) -> dict`；`log(msg: str) -> None`；`decode_chunked(data: bytes) -> bytes`；`parse_response(raw: bytes) -> tuple[int, bytes]`；`class ClashPipe(group: str = '主代理')` 带 `current_node() -> str | None`、`set_node(node: str) -> bool`；内部 `_find() -> str | None`、`_send(pipe, method, path, body) -> bytes`、`_request(method, path, body=None) -> tuple[int, bytes]`

- [ ] **Step 1: 初始化仓库与忽略文件**

在 `/mnt/c/Users/zhanghuanyu/chatgpt-guard/`：`git init`，写 `.gitignore` 内容为 `guard.log`、`__pycache__/`、`*.pyc`、`.pytest_cache/`。

- [ ] **Step 2: 写失败测试（test_guard.py）**

```python
import json, os, tempfile, unittest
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


if __name__ == '__main__':
    unittest.main()
```

- [ ] **Step 3: 运行测试确认失败**

Run: `powershell.exe -NoProfile -Command "python C:\Users\zhanghuanyu\chatgpt-guard\test_guard.py -v"`
Expected: FAIL（`ModuleNotFoundError` 或 AttributeError，guard 还没实现）

- [ ] **Step 4: 实现 guard.py（Task 1 部分）**

`DEFAULTS`（全部键）：
```python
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
```
要点：
- `BASE_DIR = Path(__file__).resolve().parent`；`CONFIG_PATH = BASE_DIR / 'config.json'`；`LOG_PATH = BASE_DIR / 'guard.log'`
- `load_config(path)`: `json.loads(path.read_text(encoding='utf-8'))` 后用 `DEFAULTS` 补缺键（`{**DEFAULTS, **loaded}`）
- `log(msg)`: 追加 `datetime.now().strftime('%Y-%m-%d %H:%M:%S') + ' ' + msg + '\n'` 到 LOG_PATH（`encoding='utf-8'`，加模块级 `threading.Lock`）；控制台输出用 `if sys.stdout: print(msg)`（pythonw 下 sys.stdout 是 None）；`guard.log` 超过 5MB 时先截断重写
- `decode_chunked(data)`: 逐块解析十六进制长度（`line.split(b';')[0]`），`size == 0` 停止
- `parse_response(raw)`: 以 `b'\r\n\r\n'` 切 header/body；状态码取首行第 2 个字段；header 含 `transfer-encoding: chunked` 则 body 走 `decode_chunked`；格式不对 `raise ValueError`
- `ClashPipe`:
  - `_find()`: `for name in os.listdir(r'\\.\pipe')`，匹配 `'MihomoParty' in name and 'mihomo-admin-' in name` → 返回 `r'\\.\pipe\\' + name`；找不到/异常返回 None
  - `_send(pipe, method, path, body)`: `data = json.dumps(body).encode() if body is not None else b''`；请求头 `Host: localhost`、`Content-Type: application/json`、`Content-Length`、`Connection: close`；`open(pipe, 'r+b', buffering=0)` 写入后循环 `read(4096)` 到 EOF，返回拼接字节
  - `_request(method, path, body=None)`: 最多尝试 2 次：`pipe = self._pipe or self._find()`（None 则 `raise ConnectionError('Clash Party pipe not found')`）；`self._send` 抛 `OSError` 时清 `self._pipe = None` 并重试一次，第二次仍失败则 re-raise；成功则 `self._pipe = pipe` 并返回 `parse_response(raw)`
  - `current_node()`: GET `'/proxies/' + urllib.parse.quote(self.group)`；status==200 返回 `json.loads(body).get('now')`，否则 None
  - `set_node(node)`: PUT 同路径，body `{'name': node}`；返回 `status == 204`

并写 `config.json`（UTF-8，ensure_ascii=False），内容 = DEFAULTS 的完整键值。

- [ ] **Step 5: 运行测试确认通过**

Run: 同 Step 3；Expected: 6 个测试全部 PASS

- [ ] **Step 6: Commit**

```bash
cd /mnt/c/Users/zhanghuanyu/chatgpt-guard && git add . && git commit -m "feat: guard skeleton - config, pipe client, response parsing"
```

---

### Task 2: 探测函数 probe

**Files:**
- Modify: `guard.py`
- Modify: `test_guard.py`

**Interfaces:**
- Produces: `probe(url: str, proxy_url: str | None = None, timeout: float = 5.0) -> tuple[bool, float, str]`（ok, elapsed_seconds, detail）

- [ ] **Step 1: 写失败测试**

```python
import http.server, threading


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

    def test_probe_fail_closed_port(self):
        ok, elapsed, detail = guard.probe('http://127.0.0.1:1/', None, 1)
        self.assertFalse(ok)
```

- [ ] **Step 2: 运行测试确认失败**（`AttributeError: module 'guard' has no attribute 'probe'`）

- [ ] **Step 3: 实现 `probe`**

- `proxy_url` 为真时 `urllib.request.ProxyHandler({'http': proxy_url, 'https': proxy_url})`，否则 `ProxyHandler({})`（禁用环境变量代理）
- `build_opener(...).open(Request(url, headers={'User-Agent': 'chatgpt-guard/1.0'}), timeout=timeout)`，读最多 64 字节；`ok = (status == 200)`，`detail = f'HTTP {status}'`
- 任何异常 → `(False, elapsed, repr(e))`；`elapsed = time.monotonic() - t0`

- [ ] **Step 4: 运行测试确认通过**（全部 PASS）

- [ ] **Step 5: Commit** `git add . && git commit -m "feat: add chatgpt.com probe"`

---

### Task 3: CodexLogWatcher（只读轮询 logs_2.sqlite）

**Files:**
- Modify: `guard.py`
- Modify: `test_guard.py`

**Interfaces:**
- Produces: `class CodexLogWatcher(db_path, window=60.0, threshold=3)`，方法 `poll(now: float | None = None) -> tuple[bool, str]`

- [ ] **Step 1: 写失败测试**

```python
import sqlite3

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
            # 1001 时记录的 2 次已过期（1002-1001... 用大幅时间验证）
            self.assertEqual(w.poll(1100.0), (False, ''))  # 1001 的 + 1002 的(ts=4) 共... 窗口按 poll 时间算：1001 记 2 次，1100 时淘汰
```

> 注：窗口按 `poll(now)` 的 now 记时间戳；`1100` 时旧的 2 次被淘汰，只剩新 1 次 → 不触发。

- [ ] **Step 2: 运行测试确认失败**（`AttributeError: ... CodexLogWatcher`）

- [ ] **Step 3: 实现 `CodexLogWatcher`**

- `self.last_id = None`；`self.retry_ts: deque[float] = deque()`
- `poll(now=None)`: `now = time.time() if now is None else now`
- 连接：`uri = 'file:' + Path(self.db_path).as_posix() + '?mode=ro'` → `sqlite3.connect(uri, uri=True, timeout=1)`；任何 `sqlite3.Error`（含打不开的坏文件/不存在路径另加 OSError）→ `return False, ''`
- `last_id is None` 时：`select coalesce(max(id), 0) from logs` → 设为 last_id → `return False, ''`
- 否则 `select id, ts, level, target, feedback_log_body from logs where id > ? order by id limit 500`，逐行更新 `last_id = id`：
  - `target == 'codex_core::client'` 且 `'request_timeout' in (body or '')` → `triggered=True; reason='codex request_timeout'`
  - `target == 'codex_core::responses_retry'` 且 `'retrying response stream' in (body or '')` → `self.retry_ts.append(now)`
- 循环后淘汰 `now - self.retry_ts[0] > self.window`；`len(self.retry_ts) >= self.threshold` → `triggered=True; reason = reason or 'codex stream retries'`
- 只要 triggered → `self.retry_ts.clear()`；返回 `(triggered, reason)`

- [ ] **Step 4: 运行测试确认通过**（全部 PASS）

- [ ] **Step 5: Commit** `git add . && git commit -m "feat: watch codex logs for request timeout events"`

---

### Task 4: 轮换逻辑 + Guard 状态机

**Files:**
- Modify: `guard.py`
- Modify: `test_guard.py`

**Interfaces:**
- Produces: `next_node(current: str | None, nodes: list[str]) -> str`；`do_switch(pipe, nodes, cfg, probe_fn=probe, sleep_fn=time.sleep) -> tuple[bool, str | None]`；`class Guard(cfg, pipe=None, probe_fn=probe, sleep_fn=time.sleep)` 属性 `enabled: bool`、`fail_count: int`、`cooldown_until: float`、`last_probe: float`、`last_codex_poll: float`、`watcher: CodexLogWatcher`；方法 `on_probe(ok: bool, now: float) -> bool`、`on_codex(reason: str, now: float) -> bool`、`trigger(reason: str, now: float) -> bool`、`set_enabled(enabled: bool) -> None`

- [ ] **Step 1: 写失败测试**

```python
class FakePipe:
    def __init__(self, current='a', set_ok=True):
        self.current = current; self.set_calls = []; self.set_ok = set_ok
    def current_node(self): return self.current
    def set_node(self, node):
        self.set_calls.append(node)
        if self.set_ok: self.current = node
        return self.set_ok


class TestRotationAndGuard(unittest.TestCase):
    def test_next_node_rotation(self):
        nodes = ['a', 'b', 'c']
        self.assertEqual(guard.next_node('a', nodes), 'b')
        self.assertEqual(guard.next_node('c', nodes), 'a')
        self.assertEqual(guard.next_node('not-in-list', nodes), 'a')
        self.assertEqual(guard.next_node(None, nodes), 'a')

    def test_do_switch_tries_candidates_until_verify_ok(self):
        pipe = FakePipe(current='a')
        calls = []
        def fake_probe(url, proxy, timeout):
            calls.append(pipe.current)
            return (pipe.current == 'c', 0.1, '')
        ok, node = guard.do_switch(pipe, ['a', 'b', 'c'], {'probe_url': 'x', 'proxy': 'y',
                                      'probe_timeout': 1, 'switch_verify_delay': 0},
                                   probe_fn=fake_probe, sleep_fn=lambda s: None)
        self.assertTrue(ok); self.assertEqual(node, 'c')
        self.assertEqual(pipe.set_calls, ['b', 'c'])

    def test_do_switch_all_candidates_fail(self):
        pipe = FakePipe(current='a')
        ok, node = guard.do_switch(pipe, ['a', 'b'], {'probe_url': 'x', 'proxy': 'y',
                                    'probe_timeout': 1, 'switch_verify_delay': 0},
                                   probe_fn=lambda *a: (False, 0.1, ''),
                                   sleep_fn=lambda s: None)
        self.assertFalse(ok); self.assertIsNone(node)
        self.assertEqual(pipe.set_calls, ['b', 'a'])  # 从当前的下一个开始，绕一圈

    def test_guard_threshold_and_cooldown(self):
        pipe = FakePipe(current='a')
        cfg = dict(guard.DEFAULTS, nodes=['a', 'b'], fail_threshold=2, cooldown=60,
                   full_fail_cooldown=120, switch_verify_delay=0)
        g = guard.Guard(cfg, pipe=pipe, probe_fn=lambda *a: (True, 0.1, ''), sleep_fn=lambda s: None)
        self.assertFalse(g.on_probe(False, 1000.0))      # 1 次失败不触发
        self.assertTrue(g.on_probe(False, 1001.0))        # 连续 2 次 → 切换
        self.assertEqual(pipe.set_calls, ['b'])
        self.assertTrue(g.on_probe(False, 1010.0) is False)  # 冷却内不再切（即使失败)
        self.assertEqual(pipe.set_calls, ['b'])
        self.assertTrue(g.on_codex('codex request_timeout', 1070.0))  # 冷却过后再触发
        self.assertEqual(pipe.set_calls, ['b', 'a'])

    def test_guard_probe_ok_resets_fail_count(self):
        pipe = FakePipe(current='a')
        cfg = dict(guard.DEFAULTS, nodes=['a', 'b'], fail_threshold=2)
        g = guard.Guard(cfg, pipe=pipe, probe_fn=lambda *a: (True, 0.1, ''), sleep_fn=lambda s: None)
        g.on_probe(False, 1000.0); g.on_probe(True, 1001.0); g.on_probe(False, 1002.0)
        self.assertEqual(pipe.set_calls, [])

    def test_guard_all_fail_extends_cooldown(self):
        pipe = FakePipe(current='a')
        cfg = dict(guard.DEFAULTS, nodes=['a', 'b'], fail_threshold=1, cooldown=60,
                   full_fail_cooldown=120, switch_verify_delay=0)
        state = {'fail': True}
        def probe_fn(*a):
            return (not state['fail'], 0.1, '')
        g = guard.Guard(cfg, pipe=pipe, probe_fn=probe_fn, sleep_fn=lambda s: None)
        self.assertFalse(g.trigger('probe', 1000.0))   # 全失败
        self.assertEqual(len(pipe.set_calls), 2)
        self.assertFalse(g.trigger('probe', 1060.0))   # 120s 冷却内：直接跳过，不再尝试
        self.assertEqual(len(pipe.set_calls), 2)
        state['fail'] = False
        self.assertTrue(g.trigger('probe', 1120.0))    # 冷却结束，下一次成功
```

- [ ] **Step 2: 运行测试确认失败**

- [ ] **Step 3: 实现**

- `next_node(current, nodes)`: current 在 nodes → 下一个（循环）；否则 `nodes[0]`
- `do_switch(pipe, nodes, cfg, probe_fn=probe, sleep_fn=time.sleep)`:
  - `current = pipe.current_node()`；`start = (nodes.index(current) + 1) % len(nodes)`（不在列表则 0）
  - 依次尝试 `nodes[(start+i) % len(nodes)]`：`pipe.set_node(node)` 失败就 continue；成功则 `sleep_fn(cfg['switch_verify_delay'])`，调 `probe_fn(cfg['probe_url'], cfg['proxy'], cfg['probe_timeout'])`；`ok` 为真 → `return True, node`
  - 全部失败 → `return False, None`
- `Guard.__init__`: 保存 cfg/pipe/probe_fn/sleep_fn；`enabled=True`；`fail_count=0`；`cooldown_until=0.0`；`last_probe=0.0`；`last_codex_poll=0.0`；`watcher = CodexLogWatcher(cfg['codex_log_db'], cfg['stream_retry_window'], cfg['stream_retry_threshold'])`
- `set_enabled(enabled)`: 更新 `enabled`；`log('监控开启' if enabled else '监控已暂停')`；`enabled` 变 True 时重置 `fail_count = 0`、`last_probe = 0.0`
- `on_probe(ok, now)`: ok → `fail_count = 0`，返回 False；否则 `fail_count += 1`，`>= cfg['fail_threshold']` 时 `return self.trigger(f'probe failed x{self.fail_count}', now)`
- `on_codex(reason, now)`: `return self.trigger('codex: ' + reason, now)`
- `trigger(reason, now)`:
  - `if now < self.cooldown_until: log(f'冷却中，跳过切换（{reason}）'); return False`
  - `ok, node = do_switch(self.pipe, cfg['nodes'], cfg, probe_fn=self.probe_fn, sleep_fn=self.sleep_fn)`
  - 成功：`log(f'已切换到节点 {node}（原因：{reason}）')`；`fail_count = 0`；`cooldown_until = now + cfg['cooldown']`
  - 失败：`log(f'所有候选节点均失败（原因：{reason}）')`；`cooldown_until = now + cfg['full_fail_cooldown']`
  - ignore `do_switch` 里的管道异常？加 try/except 包住 do_switch，异常时 log 并设 `cooldown_until = now + cfg['cooldown']`、return False

- [ ] **Step 4: 运行测试确认通过**

- [ ] **Step 5: Commit** `git add . && git commit -m "feat: node rotation and guard state machine"`

---

### Task 5: 监控线程 + 托盘 + CLI + 启动脚本 + 冒烟

**Files:**
- Modify: `guard.py`
- Create: `启动 ChatGPT 节点守护.vbs`（同目录）

**Interfaces:**
- Produces: `monitor_loop(guard: Guard, stop_event: threading.Event) -> None`；`run_tray(guard: Guard) -> None`；`main() -> None`（argparse：`--check`、`--next`、无参数=tray）

- [ ] **Step 1: 安装 pystray**

Run: `powershell.exe -NoProfile -Command "python -m pip install pystray"`（走系统代理；若慢可加 `-i https://pypi.tuna.tsinghua.edu.cn/simple`）
Expected: `Successfully installed pystray ...`；再验证 `python -c "import pystray"` 无报错（可用临时 py 文件，避免 PowerShell 引号问题）

- [ ] **Step 2: 实现 monitor_loop / run_tray / main**

- `monitor_loop(guard, stop_event)`:
  ```python
  cfg = guard.cfg
  while not stop_event.wait(1.0):
      if not guard.enabled: continue
      now = time.time()
      if now - guard.last_probe >= cfg['probe_interval']:
          guard.last_probe = now
          ok, elapsed, detail = guard.probe_fn(cfg['probe_url'], cfg['proxy'], cfg['probe_timeout'])
          log(f'探测 {"成功" if ok else "失败"} {elapsed:.1f}s {detail}')
          guard.on_probe(ok, now)
      if now - guard.last_codex_poll >= cfg['codex_log_poll']:
          guard.last_codex_poll = now
          trig, reason = guard.watcher.poll(now)
          if trig: guard.on_codex(reason, now)
  ```
  （probe 日志可只在失败/切换时打，避免刷屏——实现时成功探测不打日志或 1 分钟打一次；失败必打）
- `run_tray(guard)`:
  - `import pystray` + `from PIL import Image, ImageDraw`
  - `make_icon(enabled) -> Image`: 64x64 透明底 + 圆：enabled 绿色 `(34,197,94)`，否则灰色 `(128,128,128)`
  - `icon = pystray.Icon('chatgpt-guard', make_icon(True), 'ChatGPT 节点守护', menu)`
  - menu（用 lambda 动态文案）：
    - `pystray.MenuItem(lambda i: '暂停监控' if guard.enabled else '恢复监控', toggle)`
    - `pystray.MenuItem('立即切换到下一个节点', manual_next)`
    - `pystray.MenuItem(lambda i: f'当前节点：{current_node_text}', None, enabled=False)`（`current_node_text` 为可变变量，切/刷新时更新）
    - `pystray.MenuItem('打开日志', lambda i, it: os.startfile(str(LOG_PATH)))`
    - `pystray.MenuItem('退出', quit_app)`
  - `toggle(icon, item)`: `guard.set_enabled(not guard.enabled)`; `icon.icon = make_icon(guard.enabled)`; `icon.title = 'ChatGPT 节点守护' + ('' if guard.enabled else '（已暂停）')`; `icon.update_menu()`
  - `manual_next(icon, item)`: 后台线程里 `guard.cooldown_until = 0; guard.trigger('手动', time.time())`，完成后刷新当前节点文案并 `icon.update_menu()`
  - `quit_app(icon, item)`: `stop_event.set(); icon.stop()`
  - `setup(icon)`: 设 `icon.visible = True`，启动 daemon 线程跑 `monitor_loop(guard, stop_event)`，并 log 一条 `'托盘已启动，监控中'`
  - `icon.run(setup=setup)`
- `main()`: argparse：
  - `--check`：load config；`pipe=ClashPipe(cfg['group'])`；打印 `当前节点：{pipe.current_node()}`；`ok, el, detail = probe(cfg['probe_url'], cfg['proxy'], cfg['probe_timeout'])`；打印 `探测：{'成功' if ok else '失败'} {el:.2f}s {detail}`；`sys.exit(0 if ok else 1)`
  - `--next`：`ok, node = do_switch(pipe, cfg['nodes'], cfg)`；打印结果；exit 0/1
  - 无参数：`guard = Guard(load_config(CONFIG_PATH))` → `run_tray(guard)`
- `启动 ChatGPT 节点守护.vbs`（ASCII 文件名可自定；内容）：
  ```vbs
  CreateObject("WScript.Shell").Run """%LOCALAPPDATA%\Programs\Python\Python313\pythonw.exe"" """ & CreateObject("Scripting.FileSystemObject").GetParentFolderName(WScript.ScriptFullName) & "\guard.py""", 0, False
  ```
  （VBS 中 `%LOCALAPPDATA%` 不展开 → 改用绝对路径 `C:\Users\zhanghuanyu\AppData\Local\Programs\Python\Python313\pythonw.exe`）

- [ ] **Step 3: 单元测试全量通过**

Run: 同 Global Constraints；Expected: 全部 PASS

- [ ] **Step 4: 冒烟测试（手动）**

1. `python C:\Users\zhanghuanyu\chatgpt-guard\guard.py --check` → 输出 `当前节点：中转线路2-日本01` + `探测：成功`（exit 0）
2. `python ...\guard.py --next` → 打印切换到下一个候选（如 `美国aw4`）；用 `--check` 确认 `当前节点` 已变
3. 用 Python 一行把节点切回 `中转线路2-日本01`：`python -c "import sys; sys.path.insert(0, r'C:\Users\zhanghuanyu\chatgpt-guard'); import guard; print(guard.ClashPipe('主代理').set_node('中转线路2-日本01'))"` → True；`--check` 确认
4. 双击 `启动 ChatGPT 节点守护.vbs` → 托盘出现绿点图标；`tasklist | findstr pythonw` 有进程；`guard.log` 有 `托盘已启动`；`--check` 仍正常
5. 关闭（托盘右键退出）或保留运行

- [ ] **Step 5: Commit** `git add . && git commit -m "feat: monitor thread, tray UI, CLI, launcher"`

---

### Task 6: 收尾检查

**Files:**
- Modify: `guard.py`（如需，仅修启动日志里的小问题）

- [ ] **Step 1: 全量测试再次通过**（同 Global Constraints）
- [ ] **Step 2: 检查 `guard.log` 启动后 30s 内没有异常堆栈**
- [ ] **Step 3: Commit**（如有改动）`git add . && git commit -m "chore: final cleanup"`
