#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Redisson 版本族锁脚本采集（plan Task 0.4 Step 1，定案 49 前置；Task 4.3 补加锁方向）。

复跑方式：
    cd /tmp/redisson-src && python3 <本仓>/docs/redisson-script-survey/collect.py /tmp/redisson-src
    （或无参运行，默认源仓 /tmp/redisson-src；产物写在本脚本所在目录）
幂等：全量重算并覆写 redisson-locks.csv / redisson-*.json / README 中的表由人工维护。

采集对象：/tmp/redisson-src 中全部 redisson-3.* tag（154 个），每 tag 从
redisson/src/main/java/org/redisson/RedissonLock.java（经 `git show <tag>:<path>` 直读，
不改工作树）提取 forceUnlockAsync / unlockInnerAsync / tryLockInnerAsync 三个方法体内的
EVAL Lua 字符串（Java 多段字符串拼接复原为完整单串）与 KEYS 实参表达式，按 canonical
串去重分族。tryLockInnerAsync（加锁）是 Task 4.3 IT 暴露的 0.4a 采集盲区后补入
（2026-11-20）——0.4a 只按 spec 定案 49 字面采了解锁方向两方法，漏了加锁方向；
三处源码形态与解锁方向不同，均已泛化支持：
  1. 方法声明是包级私有泛型 `<T> RFuture<T>`（解锁方向是 protected/public RFuture<Boolean>）；
  2. EVAL 的脚本参数经 RedisStrictCommand 参数变量 `command` 传入（解锁方向直传
     RedisCommands.EVAL_XXX 常量）；
  3. KEYS 是 `Collections.singletonList(...)`（解锁方向是 Arrays.asList(...)）。

================================================================================
Canonical 规范化定义 v1（采集脚本与 0.4b Java 规范化实现的唯一文字定义）
================================================================================
1. 源串统一 UTF-8；`\\r\\n` 与 `\\r` 归一为 `\\n`。
2. 逐字符扫描，区分 Lua 字符串字面量内外：
   - 单引号 `'...'` / 双引号 `"..."` 起止，支持 `\\` 转义（`\\\\`、`\\'`、`\\"`、`\\n` 等，
     转义字符对原样保留、不解释）；
   - 长字符串 `[[...]]` 与 `[=[...]=]` 等层级形式（`[` 后跟 n 个 `=` 再 `[`，
     由 n 个 `=` 再 `]` 收尾）按完整 Lua 语义识别，内部逐字节原样保留（含换行）。
3. 字符串外：
   - 行注释 `--`（到行尾）删除——与其收尾换行一起删除（注释删除不补空白：注释前若有空白，
     该空白仍按下一行的折叠规则保留；注释紧邻的后一 token 与前方直接衔接）；
     块注释 `--[[...]]`（含 `--[=[...]=]` 层级形式）删除；
   - 连续空白（空格/tab/换行）折叠为单个空格；首尾 trim。
4. 字符串内：原样保留（转义序列不解释、不改动）。
5. canonical 串的 SHA-256 hex 小写 = digest。

Java 字符串字面量反转义（复原 Lua 原文用）：`\\b \\t \\n \\f \\r \\" \\' \\\\` 与
`\\uXXXX`；脚本中实际出现的仅普通字符拼接，无上述转义时原样通过。

规则 JSON schema（0.4b Lua 规则引擎消费）：见 redisson-*.json；
operations 中 PUBLISH 的 channel 参数 = prepend-slot-prefix，其余 KEYS/ARGV = keep-original。
解锁方向两方法有 PUBLISH（channel 加前缀）；加锁方向 tryLockInnerAsync 无发布命令，
KEYS/ARGV 全部 keep-original（纯 key 脚本，代理只放行不改写参数）。
"""

import csv
import hashlib
import json
import os
import re
import subprocess
import sys

REPO_DEFAULT = "/tmp/redisson-src"
TAG_PREFIX = "redisson-3."
LOCK_PATH = "redisson/src/main/java/org/redisson/RedissonLock.java"

# (方法名, 方法声明正则)；清单序即 CSV 行序与规则生成序（既有两方法在前，
# tryLockInnerAsync 追加在后——重跑后既有行位置与内容都不动，新行按 tag 组尾插入）。
METHODS = [
    ("forceUnlockAsync", r"(?:protected|public)\s+RFuture<Boolean>\s+forceUnlockAsync\s*\("),
    ("unlockInnerAsync", r"(?:protected|public)\s+RFuture<Boolean>\s+unlockInnerAsync\s*\("),
    ("tryLockInnerAsync", r"<T>\s+RFuture<T>\s+tryLockInnerAsync\s*\("),
]
OUT_DIR = os.path.dirname(os.path.abspath(__file__))


# ---------------------------------------------------------------- redisson repo

def list_tags(repo):
    out = subprocess.run(["git", "-C", repo, "tag"], capture_output=True, text=True, check=True).stdout
    tags = [t for t in out.splitlines() if t.startswith(TAG_PREFIX)]
    tags.sort(key=version_key)
    return tags


def version_key(tag):
    m = re.match(r"redisson-(\d+)\.(\d+)\.(\d+)$", tag)
    if not m:
        return (0, 0, 0)
    return tuple(int(x) for x in m.groups())


def read_file_at_tag(repo, tag, path):
    """git show <tag>:<path> 直读，不动工作树。路径缺失时全树搜同名文件。"""
    r = subprocess.run(["git", "-C", repo, "show", f"{tag}:{path}"],
                       capture_output=True, text=True, check=False)
    if r.returncode == 0:
        return r.stdout, path
    r = subprocess.run(["git", "-C", repo, "ls-tree", "-r", "--name-only", tag],
                       capture_output=True, text=True, check=True)
    for line in r.stdout.splitlines():
        if line.endswith("RedissonLock.java"):
            r2 = subprocess.run(["git", "-C", repo, "show", f"{tag}:{line}"],
                                capture_output=True, text=True, check=True)
            return r2.stdout, line
    return None, path


# ------------------------------------------------------------- java 源码解析

def find_method_span(src, decl_regex):
    """定位方法声明，返回 (起始下标, 花括号配平后的结束下标)。跳过字符串/注释内花括号。"""
    m = re.search(decl_regex, src)
    if not m:
        return None
    i = src.index("{", m.end())
    depth = 0
    j = i
    n = len(src)
    while j < n:
        c = src[j]
        if c == '"':
            j = skip_java_string(src, j)
            continue
        if c == "'":
            j = skip_java_char(src, j)
            continue
        if src.startswith("//", j):
            j = src.index("\n", j) + 1 if "\n" in src[j:] else n
            continue
        if src.startswith("/*", j):
            j = src.index("*/", j) + 2
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return m.start(), j + 1
        j += 1
    return None


def skip_java_string(src, i):
    """i 指向开引号，返回闭引号后一位。"""
    q = src[i]
    j = i + 1
    while j < len(src):
        if src[j] == "\\":
            j += 2
            continue
        if src[j] == q:
            return j + 1
        j += 1
    raise ValueError("unterminated java string")


def skip_java_char(src, i):
    return skip_java_string(src, i)


def unescape_java(s):
    """Java 字符串字面量内容 → 实际串值。"""
    out = []
    i = 0
    while i < len(s):
        c = s[i]
        if c != "\\":
            out.append(c)
            i += 1
            continue
        n = s[i + 1]
        simple = {"b": "\b", "t": "\t", "n": "\n", "f": "\f", "r": "\r",
                  '"': '"', "'": "'", "\\": "\\", "s": " "}
        if n in simple:
            out.append(simple[n])
            i += 2
        elif n == "u":
            out.append(chr(int(s[i + 2:i + 6], 16)))
            i += 6
        else:
            raise ValueError(f"unsupported java escape: \\{n}")
    return "".join(out)


def extract_lua(body):
    """方法体内 EVAL 后的 Java 字符串拼接表达式 → 复原完整 Lua 单串。

    EVAL 标记两种形态：解锁方向直传 RedisCommands.EVAL_XXX 常量；加锁方向
    （tryLockInnerAsync）经 RedisStrictCommand 参数变量 command 传入。
    返回 (lua, 状态)。状态=ok 时 lua 为完整串；找不到时状态为原因。
    """
    m = re.search(r"(?:RedisCommands\.EVAL_[A-Z_]+|command),\s*", body)
    if not m:
        return None, "no-eval-call"
    i = m.end()
    parts = []
    while True:
        while i < len(body) and body[i] in " \t\r\n":
            i += 1
        if i >= len(body) or body[i] != '"':
            break
        j = skip_java_string(body, i)
        parts.append(unescape_java(body[i + 1:j - 1]))
        i = j
        k = i
        while k < len(body) and body[k] in " \t\r\n":
            k += 1
        if k < len(body) and body[k] == "+":
            i = k + 1
            continue
        break
    if not parts:
        return None, "lua-string-not-found-after-eval"
    return "".join(parts), "ok"


def extract_keys_expr(body):
    """方法体内 KEYS 实参表达式列表（顶层逗号切分）。

    解锁方向是 Arrays.asList(...)；加锁方向（tryLockInnerAsync）是
    Collections.singletonList(...)（3.1.0/3.5.0 为 Collections.<Object>singletonList）。
    """
    m = re.search(r"(?:asList|singletonList)\(", body)
    if not m:
        return None
    i = m.end()
    depth = 1
    j = i
    while j < len(body):
        c = body[j]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                break
        j += 1
    inner = body[i:j]
    args, buf, depth = [], [], 0
    k = 0
    while k < len(inner):
        c = inner[k]
        if c in "(<":
            depth += 1
        elif c in ")>":
            depth -= 1
        elif c == "," and depth == 0:
            args.append("".join(buf).strip())
            buf = []
            k += 1
            continue
        buf.append(c)
        k += 1
    if "".join(buf).strip():
        args.append("".join(buf).strip())
    return args


def extract_publish_source(lua):
    """提取发布命令调用原文：redis.call('publish'/\"publish\"/ARGV[n], KEYS[x], ...) 形态。

    这些脚本内 redis.call 无嵌套括号，`[^()]*` 安全；多个命中按出现序以 ' ;; ' 连接。
    """
    hits = []
    for m in re.finditer(r"redis\.call\(\s*('publish'|\"publish\"|'ppublish'|\"ppublish\"|ARGV\[\d+\])[^()]*\)", lua):
        hits.append(re.sub(r"\s+", " ", m.group(0)).strip())
    return " ;; ".join(hits) if hits else ""


# ------------------------------------------------------------------- canonical

def canonicalize(lua):
    """Canonical 规范化 v1，定义见文件头。"""
    s = lua.replace("\r\n", "\n").replace("\r", "\n")
    out = []
    i = 0
    n = len(s)
    ws = " \t\n"
    while i < n:
        c = s[i]
        if c in "'\"":
            j = scan_quoted(s, i)
            out.append(s[i:j])
            i = j
            continue
        if c == "[":
            lvl = long_bracket_level(s, i)
            if lvl is not None:
                j = scan_long_string(s, i, lvl)
                out.append(s[i:j])
                i = j
                continue
            out.append(c)
            i += 1
            continue
        if s.startswith("--", i):
            lvl = long_bracket_level(s, i + 2)
            if lvl is not None:
                j = scan_long_close(s, i + 2, lvl)
                i = j
            else:
                nl = s.find("\n", i)
                i = n if nl == -1 else nl + 1
            continue
        if c in ws:
            while i < n and s[i] in ws:
                i += 1
            out.append(" ")
            continue
        out.append(c)
        i += 1
    return "".join(out).strip()


def scan_quoted(s, i):
    """扫描单/双引号字符串，返回结束下标（含闭引号）。内部转义对原样保留。"""
    q = s[i]
    j = i + 1
    while j < len(s):
        c = s[j]
        if c == "\\":
            j += 2
            continue
        if c == q:
            return j + 1
        j += 1  # Lua 允许引号串内字面换行，原样保留
    raise ValueError("unterminated lua string at %d" % i)


def long_bracket_level(s, i):
    """i 处若为 `[`/`[`=`...`[` 的长括号开头，返回层级 n（0 即 [[ ），否则 None。"""
    if i >= len(s) or s[i] != "[":
        return None
    j = i + 1
    while j < len(s) and s[j] == "=":
        j += 1
    if j < len(s) and s[j] == "[":
        return j - i - 1
    return None


def scan_long_string(s, i, lvl):
    """i 指向长字符串开括号，返回匹配闭括号后下标。"""
    close = "]" + "=" * lvl + "]"
    j = s.find(close, i)
    if j == -1:
        raise ValueError("unterminated lua long string")
    return j + len(close)


def scan_long_close(s, i, lvl):
    """i 指向块注释 `--[[` 的 `[`，返回匹配 `]=*]` 后下标。"""
    return scan_long_string(s, i, lvl)


def sha256_hex(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ----------------------------------------------------------------------- main

def main():
    repo = sys.argv[1] if len(sys.argv) > 1 else REPO_DEFAULT
    tags = list_tags(repo)
    print(f"source repo: {repo}, {len(tags)} tags matched {TAG_PREFIX}*")

    rows = []
    for tag in tags:
        src, actual_path = read_file_at_tag(repo, tag, LOCK_PATH)
        if src is None:
            for m, decl in METHODS:
                rows.append(dict(tag=tag, method=m, has_script="no", reason="RedissonLock.java-not-found-in-tag",
                                 lua="", keys=[], publish="", family=""))
            continue
        for m, decl in METHODS:
            span = find_method_span(src, decl)
            if span is None:
                rows.append(dict(tag=tag, method=m, has_script="no",
                                 reason="method-not-present-in-this-version", lua="", keys=[], publish="", family=""))
                continue
            body = src[span[0]:span[1]]
            lua, st = extract_lua(body)
            if lua is None:
                rows.append(dict(tag=tag, method=m, has_script="no", reason=st,
                                 lua="", keys=[], publish="", family=""))
                continue
            keys = extract_keys_expr(body) or []
            pub = extract_publish_source(lua)
            rows.append(dict(tag=tag, method=m, has_script="yes", reason="",
                             lua=lua, keys=keys, publish=pub, family=""))
        print(f"  {tag}: done")

    # 分族：同一 canonical = 同一结构族（0.4b 以 digest 精确匹配脚本）
    digests = {}
    for r in rows:
        if r["has_script"] != "yes":
            continue
        r["canonical"] = canonicalize(r["lua"])
        r["digest"] = sha256_hex(r["canonical"])
        digests.setdefault(r["digest"], []).append(r)

    assign_families(digests)

    write_csv(rows, tags)
    write_rules(digests)
    write_family_summary(digests)
    print(f"\n{len(digests)} families (distinct canonical digests):")
    for d, members in sorted(digests.items(), key=lambda kv: (kv[1][0]["method"], version_key(kv[1][0]["tag"]))):
        first = members[0]
        last = members[-1]
        print(f"  {first['family']}: {len(members)} rows, {first['tag']} .. {last['tag']}")
    print(f"outputs in {OUT_DIR}")


def assign_families(digests):
    """按首见 tag 排序命名族：redisson-<method>-<结构语义>。

    结构语义从脚本特征机械推导：键数 + exists 分支有无 + 发布命令形态。
    （族名不含版本锚点——族的真实版本段见 members / families-table.md）
    """
    groups = sorted(digests.values(),
                    key=lambda ms: ({"forceUnlockAsync": 0, "unlockInnerAsync": 1, "tryLockInnerAsync": 2}[ms[0]["method"]],
                                    version_key(ms[0]["tag"])))
    for members in groups:
        first = members[0]
        nkeys = len(first["keys"])
        canon = first["canonical"]
        shape = []
        if "redis.call('exists', KEYS[1])" in canon or 'redis.call("exists", KEYS[1])' in canon:
            shape.append("exists-branch")
        if first["publish"]:
            shape.append("literal-publish" if "'publish'" in first["publish"] or '"publish"' in first["publish"]
                         else "dynamic-publish")
        elif "redis.call('hset', KEYS[1], ARGV[2], 1)" in canon:
            # 加锁方向（tryLockInnerAsync，无发布命令）：按首段写入命令与分支形态机械命名——
            # 3.1.0..3.12.2 首段 exists 分支用 hset 建 hash（hset-two-branch）
            shape.append("hset-two-branch")
        elif " or (redis.call(" in canon:
            # 3.19.0 起 exists 与 hexists 合并为单个 or 条件（or-merged）
            shape.append("or-merged")
        else:
            # 3.12.3..3.18.1 两段独立 if、均用 hincrby（two-branch）
            shape.append("two-branch")
        base = {"forceUnlockAsync": "force-unlock", "unlockInnerAsync": "unlock-inner",
                "tryLockInnerAsync": "try-lock-inner"}[first["method"]]
        fam = f"redisson-{base}-{nkeys}keys-" + "-".join(shape)
        # 同名冲突（同形状多文本变体）时补序号，保证 id 唯一
        fams_seen = getattr(assign_families, "_seen", set())
        if fam in fams_seen:
            k = 2
            while f"{fam}-v{k}" in fams_seen:
                k += 1
            fam = f"{fam}-v{k}"
        fams_seen.add(fam)
        assign_families._seen = fams_seen
        for r in members:
            r["family"] = fam


def write_csv(rows, tags):
    path = os.path.join(OUT_DIR, "redisson-locks.csv")
    cols = ["tag", "method", "has_script", "script_type", "lua", "keys", "publish",
            "canonical", "digest", "note"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
        w.writerow(cols)
        for r in rows:
            w.writerow([
                r["tag"], r["method"], r["has_script"], r["family"] or "-",
                r["lua"], ";".join(r["keys"]), r["publish"],
                r.get("canonical", ""), r.get("digest", ""),
                r["reason"],
            ])
    covered = {r["tag"] for r in rows}
    missing = [t for t in tags if t not in covered]
    assert not missing, f"tags without rows: {missing}"
    print(f"csv: {path} ({len(rows)} rows, {len(covered)} tags)")


def family_operations(r):
    """按 brief：PUBLISH 的 channel 参数 prepend-slot-prefix，其余 KEYS/ARGV keep-original。

    channel 位置机械推导：脚本内发布调用的第二实参（KEYS[x]）。
    输出按 KEYS[i]/ARGV[j] 数字典序排列。
    """
    m = re.search(r"redis\.call\(\s*(?:'publish'|\"publish\"|'ppublish'|\"ppublish\"|ARGV\[\d+\])\s*,\s*KEYS\[(\d+)\]", r["lua"])
    channel_key = f"KEYS[{m.group(1)}]" if m else None
    seen = []
    for name in re.findall(r"\bKEYS\[\d+\]|\bARGV\[\d+\]", r["lua"]):
        if name not in seen:
            seen.append(name)
    def sort_key(name):
        kind, idx = name.split("[")
        return (0 if kind == "KEYS" else 1, int(idx.rstrip("]")))
    return [{"param": name, "action": "prepend-slot-prefix" if name == channel_key else "keep-original"}
            for name in sorted(seen, key=sort_key)]


def write_rules(digests):
    groups = sorted(digests.values(),
                    key=lambda ms: ({"forceUnlockAsync": 0, "unlockInnerAsync": 1, "tryLockInnerAsync": 2}[ms[0]["method"]],
                                    version_key(ms[0]["tag"])))
    for members in groups:
        r = members[0]
        rule = {
            "id": r["family"],
            "digest": r["digest"],
            "match": {
                "type": "exact-ast-pattern",
                "canonical": r["canonical"],
            },
            "operations": family_operations(r),
            "members": sorted({x["tag"] for x in members}, key=version_key),
            "method": r["method"],
            "keysExpressions": r["keys"],
            "publishCommandSource": r["publish"],
            "minProxyVersion": "1.4.3-wx.1",
            "maxProxyVersion": None,
        }
        path = os.path.join(OUT_DIR, f"{r['family']}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rule, f, ensure_ascii=False, indent=2)
            f.write("\n")
        print(f"rule: {path} ({len(members)} rows)")


def write_family_summary(digests):
    """供 README 结构族结论表引用的机械生成表（README 人工部分不自动覆写）。"""
    lines = ["# 结构族结论表（collect.py 机械生成，勿手改）", ""]
    lines.append("| 族名(id) | 方法 | 版本段 | 键数 | channel 参数位置 | publish 来源 | 成员 tag 数 |")
    lines.append("|---|---|---|---|---|---|---|")
    groups = sorted(digests.values(),
                    key=lambda ms: ({"forceUnlockAsync": 0, "unlockInnerAsync": 1, "tryLockInnerAsync": 2}[ms[0]["method"]],
                                    version_key(ms[0]["tag"])))
    for members in groups:
        r = members[0]
        tags = sorted({x["tag"] for x in members}, key=version_key)
        seg = f"{strip_p(tags[0])} .. {strip_p(tags[-1])}"
        chan = next((o["param"] for o in family_operations(r) if o["action"] == "prepend-slot-prefix"), "-")
        lines.append(f"| {r['family']} | {r['method']} | {seg} | {len(r['keys'])} | {chan} | "
                     f"{r['publish']} | {len(members)} |")
    path = os.path.join(OUT_DIR, "families-table.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"family table: {path}")


def strip_p(tag):
    return tag[len("redisson-"):]


if __name__ == "__main__":
    main()
