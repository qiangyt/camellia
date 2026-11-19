package com.netease.nim.camellia.redis.proxy.luascript;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 规则 JSON 的 match 段。三档（与 spec/plan 的三档语义一一对应）：
 * <ul>
 *   <li>{@link #TYPE_EXACT}：归一化 token 流摘要比对——canonical 相同即 token 流一致（AST 结构相等的
 *       充分条件），digest 相等命中；字段 {@code canonical}（canonical 原文，digest 自洽性由加载器校验）。</li>
 *   <li>{@link #TYPE_CALL_SEQUENCE}：受控调用序——AST 提取的 redis.call/redis.pcall 命令名序列
 *       与 {@code calls} 声明完全相等才命中（多一个/少一个/顺序不同都不命中）。</li>
 *   <li>{@link #TYPE_CONSTRAINED}：单层变量追踪——{@code bindings} 声明的每个变量必须存在
 *       块顶层的 {@code local var = KEYS[n]} / {@code var = KEYS[n]} 形式直接赋值（遇函数调用/
 *       拼接等任何非 KEYS 直取来源、或赋值在分支/循环/函数体等块内部，即不匹配——块内赋值可能
 *       运行时不生效，前缀会加错位置）。</li>
 * </ul>
 */
public final class LuaRuleMatch {

    public static final String TYPE_EXACT = "exact-ast-pattern";
    public static final String TYPE_CALL_SEQUENCE = "call-sequence";
    public static final String TYPE_CONSTRAINED = "constrained-pattern";

    /** constrained 档 binding 的来源（from）只允许 KEYS 索引：频道必须静态可追溯到 KEYS 位置 */
    public static final Pattern FROM_PATTERN = Pattern.compile("^KEYS\\[[1-9][0-9]*\\]$");

    private final String type;
    private final String canonical;
    private final List<String> calls;
    private final List<Binding> bindings;

    public LuaRuleMatch(String type, String canonical, List<String> calls, List<Binding> bindings) {
        if (!TYPE_EXACT.equals(type) && !TYPE_CALL_SEQUENCE.equals(type) && !TYPE_CONSTRAINED.equals(type)) {
            throw new IllegalArgumentException("unknown rule match type: " + type);
        }
        this.type = type;
        this.canonical = canonical;
        this.calls = calls;
        this.bindings = bindings;
    }

    public static final class Binding {

        private final String var;
        private final String from;

        public Binding(String var, String from) {
            if (var == null || var.isEmpty()) {
                throw new IllegalArgumentException("rule binding var must not be empty");
            }
            if (from == null || !FROM_PATTERN.matcher(from).matches()) {
                throw new IllegalArgumentException("rule binding from must be KEYS[n], got: " + from);
            }
            this.var = var;
            this.from = from;
        }

        public String getVar() {
            return var;
        }

        public String getFrom() {
            return from;
        }

        @Override
        public String toString() {
            return var + "=" + from;
        }
    }

    public String getType() {
        return type;
    }

    /** exact 档的 canonical 原文；其他档为 null */
    public String getCanonical() {
        return canonical;
    }

    /** call-sequence/constrained 档的受控调用序；exact 档为 null */
    public List<String> getCalls() {
        return calls;
    }

    /** constrained 档的变量绑定；其他档为 null */
    public List<Binding> getBindings() {
        return bindings;
    }

    @Override
    public String toString() {
        if (TYPE_EXACT.equals(type)) {
            return "exact(" + (canonical == null ? -1 : canonical.length()) + " chars)";
        }
        if (TYPE_CALL_SEQUENCE.equals(type)) {
            return "call-sequence" + calls;
        }
        return "constrained" + bindings;
    }
}
