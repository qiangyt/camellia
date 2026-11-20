package com.netease.nim.camellia.redis.proxy.luascript;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Lua 脚本规范化器——canonical 规范化定义 v1。
 *
 * <p>定义的文字真源是 0.4a 交付物 docs/redisson-script-survey/collect.py 文件头（采集脚本与本类是
 * 同一份定义的两个实现，一致性由 LuaNormalizerConsistencyTest 对 CSV 审计全集逐行钉住——462 行 =
 * 解锁/强制解锁 307 + 加锁 154 有脚本行共 461 行全对账，文件另有 1 行无脚本；终审 Minor-10 起加锁
 * 区段并入逐行对账，此前只有预置规则 digest 层对账）。要点：
 * <ol>
 *   <li>\r\n 与 \r 归一为 \n；</li>
 *   <li>区分 Lua 字符串字面量内外：单/双引号串（支持 \ 转义、转义序列原样保留不解释）与
 *       [[...]]/[=[...]=] 长字符串（内部逐字节原样保留，含换行）；</li>
 *   <li>字符串外：行注释 {@code -- ...}（与其收尾换行一起删除）、块注释 {@code --[[...]]}（含层级
 *       形式）删除；连续空白折叠为单个空格；首尾 trim；</li>
 *   <li>canonical 串的 SHA-256 hex 小写 = digest。</li>
 * </ol>
 *
 * <p>digest 是 exact-ast-pattern 档的匹配键——归一化 token 流摘要，不是 AST 整树指纹：
 * canonical 相同 = 消除空白/注释差异后的 token 流一致，它是 AST 结构相等的充分条件
 * （canonical 相等则 AST 结构必相等；反向不成立——AST 相等的脚本 canonical 未必相同，表现为不命中），
 * 方向 fail-closed 严格（digest 不等一律不命中，宁可少匹配不误匹配）。本类不做任何正则文本替换——
 * 匹配以规范化 + AST 为准（spec 红线）。
 */
public final class LuaScriptNormalizer {

    private LuaScriptNormalizer() {
    }

    /**
     * 规范化出 canonical 形态（详见类注释的定义 v1）。
     *
     * @throws IllegalArgumentException 脚本含未终结的字符串字面量/长字符串（视为不合法脚本，
     *                                  调用方按未匹配处理）
     */
    public static String canonical(String lua) {
        //定义第 1 条：统一换行
        String s = lua.replace("\r\n", "\n").replace("\r", "\n");
        StringBuilder out = new StringBuilder(s.length());
        int i = 0;
        int n = s.length();
        while (i < n) {
            char c = s.charAt(i);
            //引号字符串：整体原样保留（含转义序列，不解释）
            if (c == '\'' || c == '"') {
                int j = scanQuoted(s, i);
                out.append(s, i, j);
                i = j;
                continue;
            }
            //长字符串 [[...]] / [=[...]=]：内部逐字节原样保留（含换行）
            if (c == '[') {
                Integer level = longBracketLevel(s, i);
                if (level != null) {
                    int j = scanLongString(s, i, level);
                    out.append(s, i, j);
                    i = j;
                    continue;
                }
                out.append(c);
                i++;
                continue;
            }
            //注释：块注释整体删除；行注释与其收尾换行一起删除
            if (c == '-' && i + 1 < n && s.charAt(i + 1) == '-') {
                Integer level = longBracketLevel(s, i + 2);
                if (level != null) {
                    i = scanLongString(s, i + 2, level);
                } else {
                    int nl = s.indexOf('\n', i);
                    i = nl == -1 ? n : nl + 1;
                }
                continue;
            }
            //字符串外连续空白折叠为单个空格
            if (c == ' ' || c == '\t' || c == '\n') {
                while (i < n) {
                    char w = s.charAt(i);
                    if (w != ' ' && w != '\t' && w != '\n') {
                        break;
                    }
                    i++;
                }
                out.append(' ');
                continue;
            }
            out.append(c);
            i++;
        }
        return out.toString().trim();
    }

    /**
     * canonical 串（或任意文本）的 SHA-256 hex 小写 = digest。
     */
    public static String sha256Hex(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16));
                hex.append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            //JDK 必带 SHA-256，理论不可达
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }

    //扫描单/双引号字符串，返回结束下标（闭引号后一位）。内部转义对原样保留；Lua 允许引号串内字面换行
    private static int scanQuoted(String s, int i) {
        char quote = s.charAt(i);
        int j = i + 1;
        int n = s.length();
        while (j < n) {
            char c = s.charAt(j);
            if (c == '\\') {
                j += 2;
                continue;
            }
            if (c == quote) {
                return j + 1;
            }
            j++;
        }
        throw new IllegalArgumentException("unterminated lua string at " + i);
    }

    //i 处若为长括号开头（[ 或 [=[ 等），返回层级 n（[[ 为 0），否则 null
    private static Integer longBracketLevel(String s, int i) {
        if (i >= s.length() || s.charAt(i) != '[') {
            return null;
        }
        int j = i + 1;
        while (j < s.length() && s.charAt(j) == '=') {
            j++;
        }
        if (j < s.length() && s.charAt(j) == '[') {
            return j - i - 1;
        }
        return null;
    }

    //i 指向长字符串/块注释的开括号，返回匹配闭括号后的下标
    private static int scanLongString(String s, int i, int level) {
        StringBuilder close = new StringBuilder("]");
        for (int k = 0; k < level; k++) {
            close.append('=');
        }
        close.append(']');
        int j = s.indexOf(close.toString(), i);
        if (j == -1) {
            throw new IllegalArgumentException("unterminated lua long string at " + i);
        }
        return j + close.length();
    }
}
