package com.netease.nim.camellia.redis.proxy.luascript;

import java.util.regex.Pattern;

/**
 * 单个参数位置的操作声明（规则 JSON 的 operations[] 元素）：param 指向 EVAL 命令实参数组中的
 * 位置（KEYS[n]/ARGV[m] 形态，spec 定案：改写是对命令参数数组的改写，不是重写 Lua 文本）。
 */
public final class LuaRuleOperation {

    /** KEYS[n]/ARGV[m]，n/m 为 1 起始的正整数 */
    public static final Pattern PARAM_PATTERN = Pattern.compile("^(KEYS|ARGV)\\[[1-9][0-9]*\\]$");

    private final String param;
    private final LuaRuleAction action;

    public LuaRuleOperation(String param, LuaRuleAction action) {
        if (param == null || !PARAM_PATTERN.matcher(param).matches()) {
            throw new IllegalArgumentException("illegal rule operation param (expect KEYS[n]/ARGV[m]): " + param);
        }
        if (action == null) {
            throw new IllegalArgumentException("rule operation action must not be null, param = " + param);
        }
        this.param = param;
        this.action = action;
    }

    public String getParam() {
        return param;
    }

    public LuaRuleAction getAction() {
        return action;
    }

    @Override
    public String toString() {
        return param + "->" + action.jsonName();
    }
}
