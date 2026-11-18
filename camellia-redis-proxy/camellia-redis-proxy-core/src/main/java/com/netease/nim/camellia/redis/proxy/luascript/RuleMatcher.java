package com.netease.nim.camellia.redis.proxy.luascript;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.treesitter.TSNode;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 规则匹配器（plan Task 0.4 Step 3「RuleMatcher 按规则档位匹配」）。
 *
 * <p>匹配序：① exact-ast-pattern（整树指纹）——O(1) digest 直查；② call-sequence /
 * constrained-pattern 两档线性扫描（规则数少，且每条都要真实对 AST 提取结果判等）。
 * 全部规则都不命中 → 返回 null → 调用方按「未注册」默认拒绝（spec 定案 49）。
 *
 * <p>前置：脚本必须通过 tree-sitter 语法解析（语法不合法直接不匹配——不合法脚本不可能被
 * 可审核规则覆盖）；canonical/digest 计算与 0.4a 采集端一致（见 LuaScriptNormalizer）。
 */
public final class RuleMatcher {

    private static final Logger logger = LoggerFactory.getLogger(RuleMatcher.class);

    private final LuaRuleRepository repository;

    public RuleMatcher(LuaRuleRepository repository) {
        if (repository == null) {
            throw new IllegalArgumentException("rule repository must not be null");
        }
        this.repository = repository;
    }

    /**
     * 按三档匹配脚本；无规则命中返回 null（= 默认拒绝）。
     */
    public LuaRule match(String script) {
        //语法解析前置：不合法脚本一律不匹配（fail-closed）
        TSNode root = LuaSyntaxParser.parse(script);
        if (root.hasError()) {
            if (logger.isDebugEnabled()) {
                logger.debug("[lua-script] script has syntax error, no rule can match it");
            }
            return null;
        }
        String canonical = LuaScriptNormalizer.canonical(script);
        String digest = LuaScriptNormalizer.sha256Hex(canonical);
        String currentVersion = LuaRuleRepository.currentProxyVersion();

        //① exact 档：整树指纹直查
        LuaRule exact = repository.byDigest(digest);
        if (exact != null && LuaRuleRepository.inVersionRange(exact, currentVersion)) {
            return exact;
        }

        //② 动态两档：AST 提取一次，逐条规则匹配
        ScriptInfo info = ScriptInfo.extract(root, script);
        for (LuaRule rule : repository.getDynamicRules()) {
            if (!LuaRuleRepository.inVersionRange(rule, currentVersion)) {
                continue;
            }
            if (matchesDynamic(rule, info)) {
                return rule;
            }
        }
        return null;
    }

    private boolean matchesDynamic(LuaRule rule, ScriptInfo info) {
        LuaRuleMatch match = rule.getMatch();
        //受控调用序：两档都要求命令名序列与声明完全相等（动态命令名占位永远不会与字面声明相等）
        if (!info.callCommands().equals(match.getCalls())) {
            return false;
        }
        if (LuaRuleMatch.TYPE_CALL_SEQUENCE.equals(match.getType())) {
            return true;
        }
        //constrained 档：单层变量绑定逐条核对（来源必须恰为声明的 KEYS[n]；污染/缺失都不算）
        for (LuaRuleMatch.Binding binding : match.getBindings()) {
            String bound = info.bindings().get(binding.getVar());
            if (!binding.getFrom().equals(bound)) {
                return false;
            }
        }
        //脚本的全部 publish 频道实参必须静态可解析（出现动态形态 = 不可审核 = 不命中）
        for (String channel : info.channelKeys()) {
            if (ScriptInfo.DYNAMIC_CHANNEL.equals(channel)) {
                return false;
            }
        }
        //规则声明的前缀参数集合必须恰好覆盖脚本实际的频道参数集合——规则只作用于它声明过的频道位置
        Set<String> prependParams = new LinkedHashSet<>();
        for (LuaRuleOperation operation : rule.getOperations()) {
            if (operation.getAction() == LuaRuleAction.PREPEND_SLOT_PREFIX) {
                prependParams.add(operation.getParam());
            }
        }
        return prependParams.equals(info.channelKeys());
    }
}
