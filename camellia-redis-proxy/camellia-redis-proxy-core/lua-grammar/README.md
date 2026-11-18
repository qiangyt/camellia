# Lua grammar（tree-sitter-lua）自编译产物说明

本模块 `src/main/resources/luascript/native/linux-x86_64/libtree-sitter-lua-wx.so` 是从上游
[tree-sitter-grammars/tree-sitter-lua](https://github.com/tree-sitter-grammars/tree-sitter-lua)
**v0.5.0** tag 源码自编译的 Lua 语法 grammar 共享库，供 Lua 规则引擎（spec 定案 49）经
`TSLanguage.load(path, "tree_sitter_lua")` 加载。

## 为什么不用 Maven 上的 io.github.bonede:tree-sitter-lua

bonede 发布的 tree-sitter-lua（2.1.3 / 2.1.3a，2024 年构建）产物实测有缺陷：

- `f()` 这类最基本的合法 Lua 语句解析报 ERROR（语法表陈旧）；
- 同一脚本多次解析结果不稳定（ERR/OK 翻转），且受 GC/JIT 影响；
- 共享 TSParser 复用时在 `ts_tree_root_node` 发生 SIGILL 崩溃。

对照组：同一绑定核心（io.github.bonede:tree-sitter）+ json grammar 完全稳定，
说明缺陷在 bonede 打包的 lua grammar 产物本身，而非绑定核心。因此换用上游
grammar 源码自编译（仍是 tree-sitter，非正则替换——spec 红线不变）。

上游 v0.5.0 的 grammar ABI = 15，与核心 `io.github.bonede:tree-sitter:0.26.6`
（`TREE_SITTER_LANGUAGE_VERSION=15`）匹配。

## 复现构建

```bash
# 1. 下载上游源码（tag 钉死 v0.5.0）
curl -L -o lua-grammar.tar.gz \
  https://github.com/tree-sitter-grammars/tree-sitter-lua/archive/refs/tags/v0.5.0.tar.gz
tar xzf lua-grammar.tar.gz && cd tree-sitter-lua-0.5.0

# 2. 编译（无 -march 参数，x86-64 基线指令集；需 gcc，不依赖本机 tree-sitter CLI）
gcc -shared -fPIC -O2 -I src src/parser.c src/scanner.c -o libtree-sitter-lua-wx.so

# 3. 校验（源文件 sha256 应与本 README 记载一致，产物放回 resources）
sha256sum src/parser.c src/scanner.c
#   933206d96a78f7785c13b2600182f1527dcd755c200b1271bb5bc4d8da4b17b3  src/parser.c
#   35bbd630b5a7421d46d2e91185eeea09bf78565d44cb676b63ca20d0f1b54bbd  src/scanner.c
# 产物 sha256（gcc 12.2.0 / Debian 12 实测）：
#   788f361f257ae1779b32a52a5186a81005b59ad251b6e4d17413cb13624913f0  libtree-sitter-lua-wx.so
```

产物 sha256 随 gcc 版本可能变化——变化本身无害（同为 C 源码编译产物），但每次更新本 .so
必须：① 重跑本模块全部 LuaScript 系测试（含 CSV 全量一致性测试）确认解析行为不变；
② 在本 README 更新记载。

## 平台范围

当前只编译并随包分发 `linux-x86_64`。其他平台（arm64/mac/windows）启动加载 grammar
时会 fail-fast 报错（Lua 规则引擎不可用，代理拒绝启动）——需要时按本 README 同流程补产物。
