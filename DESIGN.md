# ChatGPT 节点守护（chatgpt-guard）设计

日期：2026-12-18
状态：待确认

## 目的

Codex 桌面端用 ChatGPT 模型时，流式请求容易在某条代理线路上 timeout（界面「正在重新连接 5/5」）。
本工具常驻后台实时监控：发现 ChatGPT 无响应 → 自动把 Clash Party 的「主代理」切到下一个候选节点；
用户可在系统托盘随时开启/暂停监控。

## 目标 / 非目标

目标：
- 托盘常驻，图标显示 监控中(绿) / 已暂停(灰)
- 实时探测 ChatGPT 连通性 + 监听 Codex 日志里的超时信号
- 自动切节点：按候选列表轮换，带冷却/验证
- 托盘菜单：开启/暂停、立即换下一个节点、当前节点显示、打开日志、退出
- 操作记入日志文件

非目标：
- 不修改 Clash 配置/订阅，不改规则
- 不做全量测速重排（候选顺序写在配置里，可手动改）
- 默认不开机自启（以后需要可往启动文件夹放快捷方式）
- 不管非 ChatGPT 流量

## 方案（已选 A：Python 托盘小程序）

- A. Python 托盘小程序（pystray）—— 已选
- B. 无界面脚本 + 桌面 bat 开关 —— 无图标/菜单，体验差
- C. PowerShell 计划任务 —— 读 Codex 日志 sqlite 麻烦

## 设计要点

位置：`C:\Users\zhanghuanyu\chatgpt-guard\`

- `guard.py`     主程序（单文件；Windows Python 3.13；仅额外依赖 `pystray`，Pillow/pywin32 已有）
- `config.json`  可编辑配置：候选节点、探测间隔、失败阈值、冷却时间、代理端口、组名
- `启动 ChatGPT 节点守护.vbs`  无窗口启动 pythonw guard.py
- `guard.log`    运行日志

控制 Clash Party：
- 通过命名管道 `\\.\pipe\MihomoParty\mihomo-admin-<user>-<pid>`（每次动态查找，PID 变化后自动重连）
- 读当前节点：GET `/proxies/主代理` → `.now`
- 切节点：PUT `/proxies/主代理` body `{"name": "<节点>"}`（204 为成功）
- 当前节点若不在候选列表里（如手动选的），轮换从候选列表第 1 个开始

判定「ChatGPT 未响应」（满足任一即触发）：
1. 主动探测失败：每 10s 用 urllib 经 `http://127.0.0.1:7899` 代理 GET `https://chatgpt.com/cdn-cgi/trace`（超时 5s），
   连续 2 次失败
2. Codex 日志超时事件：每 5s 只读轮询 `~/.codex/logs_2.sqlite` 的新增 WARN/ERROR 行：
   - `codex_core::client` 且含 `request_timeout` —— 立即触发（对应「falling back to HTTP reason="request_timeout"」）
   - 或在 60s 窗口内出现 ≥3 次 `codex_core::responses_retry` 的 `retrying response stream`
   （启动时记录 max(id)，只看新增，忽略历史）

切换流程：
- 候选列表（config.json 默认顺序）：
  中转线路2-日本01 → 美国aw4 → 中转线路2-韩国01 → 日本aw4 → 美国aw3 → 新加坡aw3 →
  中转线路2-新加坡01 → 中转线路2-新加坡02 → 中转线路2-法国01
  （排除：所有香港节点 —— OpenAI 不支持 HK；美国专属/中转线路2-美国 —— 同一被 403 风控的 IP）
- 取当前节点的下一个候选 → PUT 切换 → 等 2s 探测验证；不恢复就试下一个候选；一轮全失败则冷却 120s
- 两次切换间隔 ≥ 60s（防抖动）；切换后重置失败计数

托盘（pystray）：
- 图标：绿点=监控中，灰点=已暂停（PIL 画）
- 菜单：暂停监控/恢复监控、立即切换到下一个节点、当前节点：xxx（只读）、打开日志、退出
- 启动后默认处于监控中；暂停只停止检测与切换，不退出进程

测试：
- `unittest` 覆盖纯逻辑：候选轮换、失败计数阈值、管道响应 chunked 解析、日志 DB 事件识别（临时 sqlite 构造）
- 在 Windows Python 上跑测试
- 手动冒烟：`--check`（探测一次、打印当前节点+结果）、`--next`（立即切一次，走同一代码路径）、
  托盘启动确认日志/菜单可用

日志（guard.log）：启动、暂停/恢复、探测失败、切换原因与结果、错误堆栈摘要。

## 2026-12-19 升级：全网守护（v2）

完整设计见 `docs/superpowers/specs/2026-12-19-vpn-guard-design.md`，实施记录见 `docs/superpowers/plans/2026-12-19-vpn-guard.md`。

- 候选池：动态读取 Clash「主代理」组全部非香港节点，排除 `美国专属`、`中转线路2-美国`（当前 45 个）；配置项 `exclude_keywords`、`exclude_nodes`。
- 节点评分：Clash API `/proxies/{node}/delay?url=<probe_url>&timeout=<scan_timeout_ms>` 不切节点测速；每节点保留最近 `history_size`=3 次样本；健康 = 最近一次成功且成功数 ≥ 一半；分数 = 最近 3 次成功延迟中位数。
- 切换触发：

| 触发 | 条件 | 断旧连接 |
|---|---|---|
| 本地探测失败 | 连续 `fail_threshold`=2 次 | 是 |
| 当前节点不健康 | 扫描后当前节点不健康 | 是 |
| 延迟过高 | 当前 > `high_latency_ms`=400ms 且最优 < min(400ms, 当前) | 是 |
| 更快节点（主动） | 最优 ≤ 当前×`switch_improve_ratio`(0.6) 且快 ≥ `switch_min_gain_ms`(50ms) | 否 |
| Codex 超时 | `request_timeout` 或 60s 内 ≥3 次 stream retry | 是 |
| 手动 | 托盘「立即切换到最快节点」/ `--next` | 否 |

- 切换流程：候选按分数升序（排除当前）→ PUT 切节点 → 等 2s → probe 验证，失败试下一名；冷却 `cooldown`=60s，全失败 `full_fail_cooldown`=120s。
- 当前节点不在候选池（手动选了「自动选择」/香港/403 节点）时只响应异常触发，不主动测速切换。
- 后台节奏：主循环 1s、本地探测 10s、Codex 轮询 5s、全量测速 `scan_interval`=60s（启动即跑一次，后台线程、并发 4、单节点超时 3s）。
- 新增配置键：`scan_interval`、`scan_timeout_ms`、`scan_concurrency`、`history_size`、`high_latency_ms`、`switch_improve_ratio`、`switch_min_gain_ms`、`exclude_keywords`、`exclude_nodes`、`close_old_connections`；移除静态 `nodes`。
- CLI：`--scan`（打印延迟排名）、`--next`（测速并切到最快）、`--check` 不变。
