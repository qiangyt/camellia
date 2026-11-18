# Redisson 版本族锁脚本采集（plan Task 0.4 Step 1，spec 定案 49 前置）

本目录是 camellia fork（wx 分支）对 Redisson 全部 3.x tag 的 `RedissonLock`
解锁类 Lua 脚本采集产物，用途有二：

1. **审计留痕**：spec 定案 49（Redisson 预置规则按脚本结构族登记）的数据依据——
   每个版本每个方法的脚本原文、KEYS 序、发布命令来源都可回溯到 CSV 单行；
2. **0.4b Lua 规则引擎的规则源与 fixture**：`redisson-*.json` 是预置规则
   （0.4b 实现按 `match` 档位与 `operations` 驱动改写），CSV 内 canonical 串
   是 0.4b Java 规范化实现的一致性测试 fixture（必须产出同一 digest）。

本目录纯数据与工具，不含 Java 改动。

## 文件清单

| 文件 | 内容 |
|---|---|
| `collect.py` | 采集脚本（python3 标准库）。文件头注释是 **canonical 规范化定义 v1** 的唯一文字定义，0.4b Java 实现引用同一份。幂等可重跑，全量重算并覆写 `redisson-locks.csv`、`redisson-*.json`、`families-table.md` |
| `redisson-locks.csv` | 每 tag × 每方法一行：154 tag × 2 方法 = 308 行（含 1 行缺失标注），RFC 4180 转义。列 = tag / method / has_script / script_type(=族id) / lua(复原完整单串) / keys(分号分隔) / publish / canonical / digest / note(缺失原因) |
| `redisson-*.json` | 每结构族一条规则 JSON（6 族 6 份）。`digest` = canonical 串 SHA-256 hex 小写；`operations` 中 PUBLISH 的 channel 参数 = `prepend-slot-prefix`，其余 KEYS/ARGV = `keep-original`；`minProxyVersion=1.4.3-wx.1`、`maxProxyVersion=null`（字段占位定型） |
| `families-table.md` | collect.py 机械生成的结构族结论表（勿手改） |

## 复跑方式

```bash
# 源仓缺省 /tmp/redisson-src（270 tag，其中 154 个 redisson-3.*）；
# git show <tag>:<path> 直读，不改源仓工作树。产物写在本脚本所在目录。
cd /tmp/redisson-src && python3 <fork>/docs/redisson-script-survey/collect.py /tmp/redisson-src
```

重跑后 `families-table.md` 会刷新；本 README 中的结论表为提交时快照，
若脚本/版本集合有变需手工同步本节。

## 结构族结论表（6 族，提交时快照，机械生成版见 families-table.md）

| 族名(id) | 方法 | 版本段 | 键数 | channel 参数位置 | publish 来源 | 成员 tag 数 |
|---|---|---|---|---|---|---|
| redisson-force-unlock-2keys-literal-publish | forceUnlockAsync | 3.1.0 .. 3.21.3 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) | 105 |
| redisson-force-unlock-2keys-dynamic-publish | forceUnlockAsync | 3.22.0 .. 3.52.0 | 2 | KEYS[2] | redis.call(ARGV[2], KEYS[2], ARGV[1]) | 49 |
| redisson-unlock-inner-2keys-exists-branch-literal-publish | unlockInnerAsync | 3.2.0 .. 3.10.5 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) ;; redis.call('publish', KEYS[2], ARGV[1]) | 44 |
| redisson-unlock-inner-2keys-literal-publish | unlockInnerAsync | 3.10.6 .. 3.21.3 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) | 60 |
| redisson-unlock-inner-2keys-dynamic-publish | unlockInnerAsync | 3.22.0 .. 3.23.5 | 2 | KEYS[2] | redis.call(ARGV[4], KEYS[2], ARGV[1]) | 8 |
| redisson-unlock-inner-3keys-dynamic-publish | unlockInnerAsync | 3.24.0 .. 3.52.0 | 3 | KEYS[2] | redis.call(ARGV[4], KEYS[2], ARGV[1]) | 41 |

行数对账：105+49+44+60+8+41 = 307 行有脚本 + 1 行缺失（redisson-3.1.0
unlockInnerAsync，该版本 unlock Lua 内联在 `unlock()`/`unlockAsync(long)` 中）
= 308 行。族划分完备：每个 tag 恰好落在 1 个 unlock-inner 族 + 1 个
force-unlock 族，无重叠无遗漏。

各版本 KEYS 实参（`Arrays.asList(...)` 原文，见 CSV keys 列）：

- 两键族：`getName(), getChannelName()`（3.1.0–3.15.3 风格）或
  `getRawName(), getChannelName()`（3.15.4+ 风格，3.15.4 起锁名从 getName() 切
  getRawName()）——KEYS[1]=锁 key、KEYS[2]=channel；
- 三键族：`getRawName(), getChannelName(), getUnlockLatchName(requestId)`——
  KEYS[3]=unlock latch（3.24.0 引入，配合 ARGV[5]=timeout 落 `set KEYS[3] 0/1 px`）。

## 与 spec 定案 49 的差异点

spec 定案 49 原文（对照基准）：「3.21.0 两键直写 publish、3.22.0 起 sharded
Pub/Sub 可选 SPUBLISH、3.32.0 起三键普通/两键强制且发布命令由
getPublishCommand() 动态决定、3.52.0 同三键结构」。

| # | spec 表述 | 实际采集结果 | 判定 |
|---|---|---|---|
| 1 | 3.21.0 两键直写 publish | 属实，但直写区段实为 3.2.0–3.21.3（unlockInnerAsync 自 3.2.0 引入；3.1.0 无此方法），且**直写族内部还有一个 spec 未提及的结构分裂**：3.2.0–3.10.5 的脚本开头带 `exists == 0 → publish; return 1` 分支（锁不存在也发通知），3.10.6 起删除——同一直写区间实际是两个 digest 两族 | 部分一致 + 补充分裂 |
| 2 | 3.22.0 起 SPUBLISH 可选 | 一致：3.22.0 起 unlock/force 的发布命令全部改动态 `ARGV[n]`（unlock ARGV[4]、force ARGV[2]），运行时经 `getPublishCommand()` 决定 publish/spublish | 一致 |
| 3 | 3.32.0 起三键普通 | **不符**：三键 latch 结构自 **3.24.0** 起（3.24.0 与 3.32.0 的 Lua 完全同 digest）。3.32.0 只改了 Java 侧调用包装（unlockInnerAsync 的 `evalWriteAsync` → `evalWriteSyncedAsync`），脚本本体零变化——按脚本结构族口径，三键族的起点是 3.24.0 | **差异，以采集为准** |
| 4 | 两键强制 | 一致：forceUnlockAsync 全历史恒两键（KEYS[1]=锁 key、KEYS[2]=channel），仅 publish 命令 3.22.0 起转动态 | 一致 |
| 5 | 3.52.0 同三键结构 | 一致：3.52.0 与 3.24.0 的 unlockInnerAsync 同 digest | 一致 |
| 6 | （spec 未涉及） | 上游 tag 集合无 redisson-3.31.0（3.30.0 直接跳 3.32.0），采集按实际 tag 清单 154 个全覆盖 | 补充事实 |

规则生成已按采集结果为准（三键族 members 从 3.24.0 起）；0.4b 消费本目录
JSON 时以 `digest` 精确匹配脚本，版本区间语义由 `members` 与本表承载。
