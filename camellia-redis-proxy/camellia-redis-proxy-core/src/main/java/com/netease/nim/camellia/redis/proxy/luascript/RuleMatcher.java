package com.netease.nim.camellia.redis.proxy.luascript;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.treesitter.TSNode;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 规则匹配器（plan Task 0.4 Step 3「RuleMatcher 按规则档位匹配」）。
 *
 * <p>匹配序：① exact-ast-pattern（归一化 token 流摘要——canonical 相等是 AST 结构相等的充分条件、
 * 方向 fail-closed 严格，见 LuaScriptNormalizer）——O(1) digest 直查；② call-sequence /
 * constrained-pattern 两档线性扫描（规则数少，且每条都要真实对 AST 提取结果判等）。
 * 全部规则都不命中 → 返回 null → 调用方按「未注册」默认拒绝（spec 定案 49）。
 *
 * <p>前置：脚本必须通过 tree-sitter 语法解析（语法不合法直接不匹配——不合法脚本不可能被
 * 可审核规则覆盖）；canonical/digest 计算与 0.4a 采集端一致（见 LuaScriptNormalizer）。
 *
 * <p>非 final：无可变状态，开放继承仅用于测试替身（如模拟 canonical 分歧抛异常验证门禁防线）。
 */
public class RuleMatcher {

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
        String canonical;
        try {
            canonical = LuaScriptNormalizer.canonical(script);
        } catch (IllegalArgumentException e) {
            //分歧脚本（语法树判合法、规范化扫描器判字符串/长字符串未终结）按未匹配处理：
            //fail-closed，绝不让异常穿透到调用方（调用方会按连接错误处理而非脚本拒绝）
            if (logger.isWarnEnabled()) {
                logger.warn("[lua-script] canonical diverged from syntax tree (scanner reports unterminated string),"
                        + " treat as unmatched, reason = {}", e.getMessage());
            }
            return null;
        }
        String digest = LuaScriptNormalizer.sha256Hex(canonical);
        String currentVersion = LuaRuleRepository.currentProxyVersion();

        //① exact 档：归一化 token 流摘要直查（非 AST 整树指纹，语义见类注释）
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
        Set<String> prependParams = new LinkedHashSet<>();
        for (LuaRuleOperation operation : rule.getOperations()) {
            if (operation.getAction() == LuaRuleAction.PREPEND_SLOT_PREFIX) {
                prependParams.add(operation.getParam());
            }
        }
        //频道静态解析校验（防「改写脱靶」）：规则要加前缀时，脚本出现任何动态频道实参（拼接/
        //函数调用/未绑定变量）= 不可审核 = 不命中；且规则声明的前缀参数集合必须恰好覆盖脚本实际
        //的频道参数集合——否则前缀会加到无关位置而真频道位置裸发（如脚本 publish 用 KEYS[9] 而
        //规则只声明 KEYS[2]，调用序却完全相同）。规则不含 prepend（纯 keep/strip/reject）时无
        //加前缀动作，无脱靶面，不施加频道约束（strip 目标位与频道位本就允许不同）
        boolean prefixing = !prependParams.isEmpty();
        boolean constrained = LuaRuleMatch.TYPE_CONSTRAINED.equals(match.getType());
        if (prefixing || constrained) {
            for (String channel : info.channelKeys()) {
                if (ScriptInfo.DYNAMIC_CHANNEL.equals(channel)) {
                    return false;
                }
            }
            if (!prependParams.equals(info.channelKeys())) {
                return false;
            }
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
        return true;
    }
}
