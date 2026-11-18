package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.treesitter.TSLanguage;
import org.treesitter.TSNode;
import org.treesitter.TSParser;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Lua 语法解析器（tree-sitter）。spec 定案 49：脚本匹配必须基于 AST（tree-sitter 或等价成熟
 * Lua AST 工具），禁正则文本替换——本类是红线的技术载体。
 *
 * <p>grammar：仓内自编译产物（来源与复现流程见 lua-grammar/README.md，上游
 * tree-sitter-grammars/tree-sitter-lua v0.5.0，ABI 15），随包分发于
 * {@code luascript/native/linux-x86_64/libtree-sitter-lua-wx.so}，进程内一次性提取到临时文件后
 * 经 {@link TSLanguage#load} 加载，进程生命周期常驻。加载失败直接抛
 * {@link IllegalStateException}（fail-fast，代理拒启动——规则引擎是本 fork 的核心功能，不许降级）。
 *
 * <p>线程安全：tree-sitter 的 language 对象不可变、可多线程共享；TSParser 非线程安全，
 * 因此每次 parse 新建 parser（实测 8 线程 × 200 次并发解析零错）。语法不合法
 * （root.hasError()）由调用方按未匹配处理（默认拒绝）。
 */
public final class LuaSyntaxParser {

    private static final Logger logger = LoggerFactory.getLogger(LuaSyntaxParser.class);

    private static final String GRAMMAR_RESOURCE = "luascript/native/linux-x86_64/libtree-sitter-lua-wx.so";
    private static final String GRAMMAR_SYMBOL = "tree_sitter_lua";

    private static final TSLanguage LUA_LANGUAGE = loadLanguage();

    private LuaSyntaxParser() {
    }

    /**
     * 解析脚本，返回语法树根节点；root.hasError() = 语法不合法。
     */
    public static TSNode parse(String script) {
        TSParser parser = new TSParser();
        parser.setLanguage(LUA_LANGUAGE);
        return parser.parseString(null, script).getRootNode();
    }

    private static TSLanguage loadLanguage() {
        String os = System.getProperty("os.name", "").toLowerCase();
        String arch = System.getProperty("os.arch", "").toLowerCase();
        boolean linux = os.contains("linux");
        boolean x8664 = arch.equals("amd64") || arch.equals("x86_64");
        if (!linux || !x8664) {
            throw new IllegalStateException(
                    "[lua-script] tree-sitter-lua grammar 仅提供 linux-x86_64 产物，当前平台 os=" + os + ", arch=" + arch
                            + "；补产物流程见 lua-grammar/README.md");
        }
        try {
            Path temp = Files.createTempFile("tree-sitter-lua-wx", ".so");
            temp.toFile().deleteOnExit();
            try (InputStream in = LuaSyntaxParser.class.getClassLoader().getResourceAsStream(GRAMMAR_RESOURCE)) {
                if (in == null) {
                    throw new IllegalStateException("[lua-script] grammar 资源缺失：" + GRAMMAR_RESOURCE);
                }
                Files.copy(in, temp, StandardCopyOption.REPLACE_EXISTING);
            }
            TSLanguage language = TSLanguage.load(temp.toAbsolutePath().toString(), GRAMMAR_SYMBOL);
            if (logger.isInfoEnabled()) {
                logger.info("[lua-script] tree-sitter-lua grammar loaded, abi={}, symbols={}",
                        language.abiVersion(), language.symbolCount());
            }
            return language;
        } catch (IllegalStateException e) {
            ErrorLogCollector.collect(LuaSyntaxParser.class, e.getMessage(), e);
            throw e;
        } catch (Exception e) {
            ErrorLogCollector.collect(LuaSyntaxParser.class, "[lua-script] grammar 加载失败，代理拒启动", e);
            throw new IllegalStateException("[lua-script] tree-sitter-lua grammar 加载失败：" + e.getMessage(), e);
        }
    }
}
