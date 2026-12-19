# VPN 网络守护设计（全网自动选最快节点）

日期：2026-12-19
状态：待确认
基线：`chatgpt-guard`（`D:\software\chatgpt-guard\`）

## 背景

- 现有 guard 只守 ChatGPT：每 10s 探测 `chatgpt.com/cdn-cgi/trace`，轮询 Codex 日志的超时事件，按固定顺序在 9 个候选节点里轮换。
- 2026-12-19 实测发现：
  - Codex「正在重新连接」的根因是 Responses WebSocket 约 15s 超时，重试 5 次后回落 HTTP 即成功，**与节点无关**（换哪个节点都超时）。
  - 节点之间差异很大（经 Clash delay API 测 `chatgpt.com/cdn-cgi/trace`）：aw anytls 58–73ms、中转线路2 中位 157ms、中转节点0 中位 188ms、中转线路1 中位 239ms（2 个超时）、中转线路3 中位 326ms；美国 aw4 783ms。
- 用户诉求：整个 VPN 网络环境的守护，哪个快连哪个；察觉网络异常或延迟过高就自动切换；无感。

## 目标 / 非目标

目标：
- 候选池 = Clash「主代理」组里全部非香港节点，排除已确认 403 的 `美国专属`、`中转线路2-美国`，每次扫描动态从 Clash API 读取（当前 45 个）。
- 后台对全部候选测延迟（不切换当前节点），维护每个节点的健康与分数。
- 触发条件：探测失败 / 当前节点不健康 / 延迟过高 / 出现明显更快的节点 / Codex 超时 / 手动。
- 异常触发的切换成功后，断开旧节点上的存量连接，让应用立刻在新节点重连；因「更快」而主动切换时不断开。
- 托盘保留：暂停/恢复监控、立即切换到最快节点、当前节点显示、打开日志、退出。

非目标：
- 不改 Clash 配置、规则、订阅。
- 不修 Codex WebSocket 超时（单独问题，与本守护无关）。
- 不引入新依赖（只用标准库）。

反目标：
- 不因为测速噪声来回抖动切换。
- 不打断正在正常工作的连接（仅在异常切换时断旧连接）。
- 不和用户手动选择的非候选节点打架。

## 方案选择

- **A（选定）扩展现有 `guard.py`（单文件）**：复用 `ClashPipe`、`probe`、`CodexLogWatcher`、托盘与配置。已运行、已验证、改动集中、无新依赖。
- B 直接用 Clash 自带的「自动选择」url-test 组：零代码，但无法排除香港/403 节点、无法结合 Codex 超时事件、无法控制旧连接清理、无法按我们的口径记录日志。放弃。
- C 新建独立守护服务：与现有 guard 重叠冲突、重复轮子。放弃。

## 节点好坏评判

- 测速接口：Clash API `GET /proxies/{node}/delay?url=<probe_url>&timeout=<scan_timeout_ms>`，经该节点发起一次请求，**不切换当前节点**。
- 测速 URL：`probe_url` = `https://chatgpt.com/cdn-cgi/trace`（同时覆盖基本连通与 ChatGPT 可达性）。
- 每个节点保留最近 `history_size` = 3 次样本（延迟毫秒数，失败记 `None`）。
- **健康**：最近一次样本成功，且成功次数 ≥ 样本数的一半（1 个样本需 1 次成功；2 个需 ≥1；3 个需 ≥2）。
- **分数**：最近 3 次成功样本的中位数（ms）。
- **最优节点**：所有健康且有分数的候选中分数最低者（比较时排除当前节点）。

## 什么时候切换

| 触发 | 条件 | 行为 | 断旧连接 |
|---|---|---|---|
| 本地探测失败 | 经本地代理 probe 连续 `fail_threshold`=2 次失败 | 切到最优健康节点 | 是 |
| 当前节点不健康 | 扫描后当前节点按上述口径不健康 | 切到最优健康节点 | 是 |
| 延迟过高 | 当前分数 > `high_latency_ms`=400ms，且最优节点分数 < min(400, 当前分数) | 切到最优 | 是 |
| 更快节点（主动） | 最优分数 ≤ 当前分数 × `switch_improve_ratio`(0.6) 且比当前快 ≥ `switch_min_gain_ms`(50ms) | 切到最优 | 否 |
| Codex 超时 | `request_timeout`，或 60s 内 ≥3 次 stream retry（沿用现状） | 切到最优健康节点 | 是 |
| 手动 | 托盘「立即切换到最快节点」或 `--next` | 立即测速并切到最优 | 否 |

共同规则：
- **冷却**：任意切换成功后 `cooldown`=60s 内不再自动切换（记日志「冷却中，跳过切换」）；一次切换尝试中所有候选都验证失败 → `full_fail_cooldown`=120s。
- **切换流程**：候选按分数升序排列（排除当前）→ PUT `/proxies/主代理` → 等 `switch_verify_delay`=2s → probe 验证；失败则试下一个；全部失败进入全失败冷却。
- **当前节点不在候选池**（例如用户手动选了「自动选择」组、香港节点或 403 节点）：只响应异常触发（探测失败/Codex 超时），不做主动测速切换。
- 切换成功后 `fail_count` 清零。
- `close_old_connections`=true 时，异常触发切换成功后调用 Clash API 关闭 `chains` 含旧节点名的连接；主动切换不断开。

## 后台执行节奏

| 任务 | 周期 | 说明 |
|---|---|---|
| 主循环 tick | 1s | 监控线程 |
| 本地健康探测 | 10s（`probe_interval`） | 经 `http://127.0.0.1:7890` GET `probe_url`，超时 5s |
| Codex 日志轮询 | 5s（`codex_log_poll`） | 只读 sqlite，只看新增行 |
| 全量候选测速 | 60s（`scan_interval`） | 启动后立即跑一次；后台线程执行，并发 4（`scan_concurrency`），单节点超时 3000ms（`scan_timeout_ms`）；结果交回主循环做决策 |
| 切换验证 | 切换后 2s（`switch_verify_delay`） | 再 probe 一次 |
| 冷却 | 60s / 全失败 120s | 见上 |

## 配置变更（config.json）

新增键及默认值：

```json
"scan_interval": 60,
"scan_timeout_ms": 3000,
"scan_concurrency": 4,
"history_size": 3,
"high_latency_ms": 400,
"switch_improve_ratio": 0.6,
"switch_min_gain_ms": 50,
"exclude_keywords": ["香港"],
"exclude_nodes": ["美国专属", "中转线路2-美国"],
"close_old_connections": true
```

移除静态 `nodes` 列表（候选改为从 Clash API 动态读取）。其余键保持：`proxy`、`probe_url`、`probe_timeout`、`probe_interval`、`fail_threshold`、`codex_log_db`、`codex_log_poll`、`stream_retry_window`、`stream_retry_threshold`、`cooldown`、`full_fail_cooldown`、`switch_verify_delay`、`group`。

## 日志

- 切换：`已切换到节点 {new}（原因：{reason}，延迟 {old_ms}→{new_ms}ms）`
- 断旧连接：`已断开旧节点 {old} 的 {n} 条连接`
- 测速/决策：当前节点不健康、延迟过高、发现更快节点
- 原有：探测失败、探测成功（≥60s 一条）、冷却跳过、所有候选失败、托盘启动

## 风险与边界

- 扫描线程与主循环的并发：扫描线程只写 `pending_scan`，`NodeMonitor` 更新与切换决策都在主循环线程串行执行；Clash API 每次调用独立打开命名管道句柄。
- Clash Party 重启 / 管道换名 / 订阅更新后节点增删：动态读注册表，失败时保留上次候选、跳过本轮。
- Clash delay API 单次样本受网络波动影响：用最近 3 次中位数与「健康」门槛压制抖动，主动切换需同时满足比例与最小差值。
- 该延迟是到 Cloudflare 端点的 RTT，不等于大文件下载带宽。
