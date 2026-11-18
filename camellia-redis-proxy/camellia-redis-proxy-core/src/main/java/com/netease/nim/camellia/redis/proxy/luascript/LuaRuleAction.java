package com.netease.nim.camellia.redis.proxy.luascript;

/**
 * 规则操作动作（spec 定案 49 的固定四选一）。jsonName 与规则 JSON 里 operations[].action 的
 * 取值一一对应。
 */
public enum LuaRuleAction {

    /** 该参数值前缀 slot 前缀（格式 {@code <bid>|<bgroup>|}，identity 来自连接身份 bid=1/bgroup=slotId） */
    PREPEND_SLOT_PREFIX("prepend-slot-prefix"),
    /** 该参数值剥掉 slot 前缀（只剥自己身份的前缀，非自己的前缀原样保留） */
    STRIP_SLOT_PREFIX("strip-slot-prefix"),
    /** 该参数逐字节原样保留（pinned key 红线动作） */
    KEEP_ORIGINAL("keep-original"),
    /** 命中该规则时整条命令拒绝（fail-closed） */
    REJECT("reject");

    private final String jsonName;

    LuaRuleAction(String jsonName) {
        this.jsonName = jsonName;
    }

    public static LuaRuleAction fromJsonName(String name) {
        for (LuaRuleAction action : values()) {
            if (action.jsonName.equals(name)) {
                return action;
            }
        }
        throw new IllegalArgumentException("unknown rule action: " + name);
    }

    public String jsonName() {
        return jsonName;
    }
}
