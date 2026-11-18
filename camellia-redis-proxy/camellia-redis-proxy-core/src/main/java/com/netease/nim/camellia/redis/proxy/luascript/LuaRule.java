package com.netease.nim.camellia.redis.proxy.luascript;

import java.util.List;

/**
 * 一条 Lua 脚本规则（规则 JSON 的引擎侧模型）：
 * <ul>
 *   <li>{@code digest}：exact 档 = canonical 的 SHA-256（加载器校验自洽）；动态档为规则唯一标识；
 *       digest 冲突（两条规则同 digest）在加载期直接失败——拒启动。</li>
 *   <li>{@code match}：三档匹配声明（见 {@link LuaRuleMatch}）。</li>
 *   <li>{@code operations}：参数位置动作声明（见 {@link LuaRuleOperation}）。</li>
 *   <li>{@code minProxyVersion}/{@code maxProxyVersion}：proxy 版本兼容闭区间（null = 不限），
 *       规则版本化管理的一部分（spec 定案 49）。</li>
 * </ul>
 * 规则 JSON 里的审计字段（members/method/keysExpressions/publishCommandSource）引擎不消费，
 * 解析时忽略（审计留痕以 docs/redisson-script-survey/ 原件为准）。
 */
public final class LuaRule {

    private final String id;
    private final String digest;
    private final LuaRuleMatch match;
    private final List<LuaRuleOperation> operations;
    private final String minProxyVersion;
    private final String maxProxyVersion;

    public LuaRule(String id, String digest, LuaRuleMatch match, List<LuaRuleOperation> operations,
                   String minProxyVersion, String maxProxyVersion) {
        if (id == null || id.isEmpty()) {
            throw new IllegalArgumentException("rule id must not be empty");
        }
        if (digest == null || digest.isEmpty()) {
            throw new IllegalArgumentException("rule digest must not be empty, id = " + id);
        }
        if (match == null) {
            throw new IllegalArgumentException("rule match must not be null, id = " + id);
        }
        if (operations == null || operations.isEmpty()) {
            throw new IllegalArgumentException("rule operations must not be empty, id = " + id);
        }
        this.id = id;
        this.digest = digest;
        this.match = match;
        this.operations = List.copyOf(operations);
        this.minProxyVersion = minProxyVersion;
        this.maxProxyVersion = maxProxyVersion;
    }

    public String getId() {
        return id;
    }

    public String getDigest() {
        return digest;
    }

    public LuaRuleMatch getMatch() {
        return match;
    }

    public List<LuaRuleOperation> getOperations() {
        return operations;
    }

    public String getMinProxyVersion() {
        return minProxyVersion;
    }

    public String getMaxProxyVersion() {
        return maxProxyVersion;
    }

    @Override
    public String toString() {
        return "LuaRule{" + id + ", match=" + match + "}";
    }
}
