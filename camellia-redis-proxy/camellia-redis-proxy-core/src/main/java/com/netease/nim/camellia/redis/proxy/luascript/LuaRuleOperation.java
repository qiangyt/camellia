package com.netease.nim.camellia.redis.proxy.luascript;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 单个参数位置的操作声明（规则 JSON 的 operations[] 元素）：param 指向 EVAL 命令实参数组中的
 * 位置（KEYS[n]/ARGV[m] 形态，spec 定案：改写是对命令参数数组的改写，不是重写 Lua 文本）。
 *
 * <p>{@code allowedValues}（可选，终审 Critical-2 补）：声明「该参数是运行时命令名」的合法值集
 * （大小写不敏感等值比较）。用于动态命令位——如 Redisson 解锁脚本的
 * {@code redis.call(ARGV[4], KEYS[2], ARGV[1])}，ARGV[4] 由客户端传入，若不校验，攻击者可把
 * PUBLISH 换成 INFO/CONFIG 等任意命令（脚本 AST 命中规则 ≠ 参数命令面可控）。声明后
 * {@link ScriptRewriter#rewrite} 在改写/放行前校验参数值 ∈ 合法集，不在集内 → 整脚本拒
 * （fail-closed）。未声明则无运行时值约束（既有语义不变）。
 */
public final class LuaRuleOperation {

    /** KEYS[n]/ARGV[m]，n/m 为 1 起始的正整数 */
    public static final Pattern PARAM_PATTERN = Pattern.compile("^(KEYS|ARGV)\\[[1-9][0-9]*\\]$");

    private final String param;
    private final LuaRuleAction action;
    private final List<String> allowedValues;

    public LuaRuleOperation(String param, LuaRuleAction action) {
        this(param, action, null);
    }

    public LuaRuleOperation(String param, LuaRuleAction action, List<String> allowedValues) {
        if (param == null || !PARAM_PATTERN.matcher(param).matches()) {
            throw new IllegalArgumentException("illegal rule operation param (expect KEYS[n]/ARGV[m]): " + param);
        }
        if (action == null) {
            throw new IllegalArgumentException("rule operation action must not be null, param = " + param);
        }
        if (allowedValues != null) {
            if (allowedValues.isEmpty()) {
                throw new IllegalArgumentException("rule operation allowedValues must not be empty when present, param = " + param);
            }
            for (String value : allowedValues) {
                if (value == null || value.isEmpty()) {
                    throw new IllegalArgumentException("rule operation allowedValues entries must not be empty, param = " + param);
                }
            }
            allowedValues = List.copyOf(allowedValues);
        }
        this.param = param;
        this.action = action;
        this.allowedValues = allowedValues;
    }

    public String getParam() {
        return param;
    }

    public LuaRuleAction getAction() {
        return action;
    }

    /** 运行时合法值集（null = 未声明值约束）；声明时调用方必须在放行前校验实际参数值 ∈ 本集 */
    public List<String> getAllowedValues() {
        return allowedValues;
    }

    @Override
    public String toString() {
        if (allowedValues == null) {
            return param + "->" + action.jsonName();
        }
        return param + "->" + action.jsonName() + "(allowedValues=" + allowedValues + ")";
    }
}
