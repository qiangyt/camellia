package com.netease.nim.camellia.redis.proxy.luascript;

import org.treesitter.TSNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 脚本 AST 信息提取（供 {@link RuleMatcher} 动态两档匹配用）。全部信息从 tree-sitter-lua
 * （v0.5.0 语法，来源见 lua-grammar/README.md）真实语法树提取，不做文本正则：
 * <ul>
 *   <li>{@link #callCommands()}：按出现序提取 redis.call / redis.pcall 的命令名实参——字面量取其值，
 *       非字面量（如 ARGV[n] 传命令名的动态形态）记为 {@link #DYNAMIC_COMMAND}（不可能与任何
 *       字面调用序声明相等）；</li>
 *   <li>{@link #bindings()}：块顶层 {@code local var = expr} / {@code var = expr} 的直接赋值追踪
 *       （单层）——值恰为 KEYS[n] 时记 var→KEYS[n]；值是其他来源（函数调用/拼接等）记 var→null，
 *       且分支/循环/函数体等块内部的赋值一律记 var→null（防分支赋值假阳性：运行时条件不成立时
 *       实际值并非 KEYS，前缀会加错位置）；后一次赋值覆盖前一次（Lua 语义，污染覆盖绑定）；</li>
 *   <li>{@link #channelKeys()}：所有 publish/ppublish 调用的频道实参静态解析结果——KEYS 字面量、
 *       经绑定表可解析的变量记入；任何动态形态（拼接/函数调用/未绑定变量）记入
 *       {@link #DYNAMIC_CHANNEL}（脚本含动态频道 = 不可审核 = 拒绝）。</li>
 * </ul>
 */
final class ScriptInfo {

    /** 命令名实参非字面量时的占位（不可能匹配任何字面声明） */
    static final String DYNAMIC_COMMAND = "?";
    /** 频道实参不可静态解析时的占位 */
    static final String DYNAMIC_CHANNEL = "?";

    /**
     * 块引入节点：赋值语句的父链上出现这些节点时，赋值不在块顶层（可能受分支/循环条件控制、
     * 或在延迟执行的函数体内），一律按污染处理（spec「仅直接赋值」的收紧口径——防分支赋值
     * 假阳性：运行时条件不成立时实际发布到别的值，前缀却加在分支位置）。
     */
    private static final Set<String> BLOCK_NODES = Set.of(
            "if_statement", "while_statement", "repeat_statement", "do_statement",
            "for_statement", "function_declaration", "function_definition");

    private final List<String> callCommands;
    private final Map<String, String> bindings;
    private final Set<String> channelKeys;

    private ScriptInfo(List<String> callCommands, Map<String, String> bindings, Set<String> channelKeys) {
        this.callCommands = callCommands;
        this.bindings = bindings;
        this.channelKeys = channelKeys;
    }

    List<String> callCommands() {
        return callCommands;
    }

    Map<String, String> bindings() {
        return bindings;
    }

    Set<String> channelKeys() {
        return channelKeys;
    }

    static ScriptInfo extract(TSNode root, String script) {
        byte[] bytes = script.getBytes(StandardCharsets.UTF_8);
        List<String> callCommands = new ArrayList<>();
        Map<String, String> bindings = new HashMap<>();
        Set<String> channelKeys = new LinkedHashSet<>();
        walk(root, bytes, false, callCommands, bindings, channelKeys);
        return new ScriptInfo(callCommands, bindings, channelKeys);
    }

    //按源码顺序深度优先遍历（child 序即源码序），提取三类信息；inBlock = 当前位置已进入某块引入节点内部
    private static void walk(TSNode node, byte[] bytes, boolean inBlock, List<String> callCommands,
                             Map<String, String> bindings, Set<String> channelKeys) {
        String type = node.getType();
        if ("function_call".equals(type)) {
            collectCall(node, bytes, callCommands, bindings, channelKeys);
        } else if ("assignment_statement".equals(type)) {
            collectAssignment(node, bytes, inBlock, bindings);
        }
        boolean childInBlock = inBlock || BLOCK_NODES.contains(type);
        int count = node.getChildCount();
        for (int i = 0; i < count; i++) {
            walk(node.getChild(i), bytes, childInBlock, callCommands, bindings, channelKeys);
        }
    }

    //function_call：name 字段为 dot_index_expression（redis.call / redis.pcall）时提取命令序与频道实参
    private static void collectCall(TSNode node, byte[] bytes, List<String> callCommands,
                                    Map<String, String> bindings, Set<String> channelKeys) {
        TSNode name = node.getChildByFieldName("name");
        if (name == null || !"dot_index_expression".equals(name.getType())) {
            return;
        }
        TSNode table = name.getChildByFieldName("table");
        TSNode field = name.getChildByFieldName("field");
        if (table == null || field == null || !"redis".equals(text(table, bytes))) {
            return;
        }
        String func = text(field, bytes);
        boolean isCall = "call".equals(func);
        boolean isPcall = "pcall".equals(func);
        if (!isCall && !isPcall) {
            return;
        }
        TSNode arguments = node.getChildByFieldName("arguments");
        if (arguments == null) {
            return;
        }
        //实参命名节点序列（跳过括号/逗号等匿名节点）
        List<TSNode> args = namedChildren(arguments);
        if (args.isEmpty()) {
            return;
        }
        //命令名实参：字面量取值，非字面量记动态占位（命令名本身动态 = 调用序不可静态审核）
        TSNode commandArg = args.get(0);
        if ("string".equals(commandArg.getType())) {
            callCommands.add(stringValue(commandArg, bytes));
        } else {
            callCommands.add(DYNAMIC_COMMAND);
        }
        //publish/ppublish 的频道实参（第 2 个实参）静态解析
        if (args.size() >= 2 && ("publish".equals(stringValue(commandArg, bytes)) || "ppublish".equals(stringValue(commandArg, bytes)))) {
            channelKeys.add(resolveChannelKey(args.get(1), bytes, bindings));
        }
    }

    //assignment_statement（local 声明与普通赋值同型，该节点无字段名，按类型定位两个子节点）：
    //variable_list 的各 name 对 expression_list 的各 value（多变量多值按位置对应）。
    //inBlock = 赋值在分支/循环/函数体等块内部：不是「直接赋值」，按污染处理（spec 单层变量追踪收紧）
    private static void collectAssignment(TSNode node, byte[] bytes, boolean inBlock, Map<String, String> bindings) {
        TSNode variableList = null;
        TSNode expressionList = null;
        int count = node.getChildCount();
        for (int i = 0; i < count; i++) {
            TSNode child = node.getChild(i);
            if (!child.isNamed()) {
                continue;
            }
            if ("variable_list".equals(child.getType())) {
                variableList = child;
            } else if ("expression_list".equals(child.getType())) {
                expressionList = child;
            }
        }
        if (variableList == null || expressionList == null) {
            return;
        }
        List<TSNode> vars = namedChildren(variableList);
        List<TSNode> values = namedChildren(expressionList);
        int n = Math.min(vars.size(), values.size());
        for (int i = 0; i < n; i++) {
            if ("identifier".equals(vars.get(i).getType())) {
                String var = text(vars.get(i), bytes);
                if (!var.isEmpty()) {
                    //块顶层的 KEYS 直取才记绑定；否则记污染（null 覆盖任何早先的 KEYS 绑定——
                    //last-wins 且污染优先，保证「运行时可能不是 KEYS 值」的变量绝不通过绑定校验）
                    bindings.put(var, inBlock ? null : keysIndex(values.get(i), bytes));
                }
            }
        }
    }

    //值表达式恰为 KEYS[n] 时返回 "KEYS[n]"，否则返回 null（污染：该来源不可作为 KEYS 静态追溯）
    private static String keysIndex(TSNode expression, byte[] bytes) {
        if (!"bracket_index_expression".equals(expression.getType())) {
            return null;
        }
        return indexExpression(expression, bytes, "KEYS");
    }

    //频道实参解析：KEYS 字面量 → KEYS[n]；变量 → 经绑定表解析；其他（拼接/函数调用/未绑定）→ 动态
    private static String resolveChannelKey(TSNode expression, byte[] bytes, Map<String, String> bindings) {
        if ("bracket_index_expression".equals(expression.getType())) {
            String index = indexExpression(expression, bytes, "KEYS");
            return index != null ? index : DYNAMIC_CHANNEL;
        }
        if ("identifier".equals(expression.getType())) {
            String bound = bindings.get(text(expression, bytes));
            return bound != null ? bound : DYNAMIC_CHANNEL;
        }
        return DYNAMIC_CHANNEL;
    }

    //bracket_index_expression → "TABLE[n]"（table 必须等于期望名）；否则 null
    private static String indexExpression(TSNode expression, byte[] bytes, String expectTable) {
        TSNode table = expression.getChildByFieldName("table");
        TSNode field = expression.getChildByFieldName("field");
        if (table == null || field == null || !expectTable.equals(text(table, bytes))) {
            return null;
        }
        String index = text(field, bytes).trim();
        if (!index.matches("[0-9]+")) {
            return null;
        }
        return expectTable + "[" + index + "]";
    }

    //string 节点的字面量值：取 content 字段原文（转义不解释，与 canonical 语义一致）；形态缺失时退化为剥首尾引号
    private static String stringValue(TSNode stringNode, byte[] bytes) {
        TSNode content = stringNode.getChildByFieldName("content");
        if (content != null) {
            return text(content, bytes);
        }
        String raw = text(stringNode, bytes);
        if (raw.length() >= 2) {
            return raw.substring(1, raw.length() - 1);
        }
        return raw;
    }

    private static String text(TSNode node, byte[] bytes) {
        return new String(bytes, node.getStartByte(), node.getEndByte() - node.getStartByte(), StandardCharsets.UTF_8);
    }

    private static List<TSNode> namedChildren(TSNode node) {
        List<TSNode> children = new ArrayList<>();
        int count = node.getChildCount();
        for (int i = 0; i < count; i++) {
            TSNode child = node.getChild(i);
            if (child.isNamed()) {
                children.add(child);
            }
        }
        return children;
    }
}
