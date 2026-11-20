package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.util.Utils;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 脚本命令参数改写器（plan Task 0.4 Step 3「Rewriter 按 operations 改写参数数组后回填 Command」；
 * controller 裁定 6：改写是对 EVAL 命令实参数组的改写（KEYS/ARGV 传入位置），脚本原文本身不改）。
 *
 * <p>EVAL 系命令实参数组形态：{@code [命令名, script, numkeys, KEYS[1..n], ARGV[1..m]]}。
 * KEYS[i] 定位 {@code objects[2 + i]}，ARGV[j] 定位 {@code objects[2 + numkeys + j]}。
 * keep-original 参数复用原 byte[] 实例（逐字节不变，pinned key 红线）；有任一参数实际变化时
 * 返回新数组，零变化返回 null（调用方保持原命令，EVALSHA 不换名）。
 */
public final class ScriptRewriter {

    private ScriptRewriter() {
    }

    /**
     * 连接身份 → slot 前缀字节（格式 {@code <bid>|<bgroup>|}；identity 模型：bid=1，bgroup=slotId）。
     * 身份缺失/不完整（bid 空或非正、bgroup 空）返回 null——调用方按 fail-closed 拒绝脚本。
     */
    public static byte[] slotPrefix(Long bid, String bgroup) {
        if (bid == null || bid <= 0 || bgroup == null || bgroup.isEmpty()) {
            return null;
        }
        return (bid + "|" + bgroup + "|").getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 按规则改写 EVAL 系命令实参数组。改写前先做动态命令位校验：operation 声明了
     * {@code allowedValues} 的参数，实际值不在集内（大小写不敏感）→ 整脚本拒（fail-closed）。
     *
     * @param objects 命令实参数组（含命令名）
     * @param rule    已命中的规则
     * @param prefix  slot 前缀字节（{@link #slotPrefix} 的非 null 结果）
     * @return 改写后的新数组（原数组元素按动作复用/替换）；零实际改动返回 null（保持原命令）
     * @throws LuaScriptRejectException 规则声明的参数位置越界（规则与实际命令不匹配）、
     *                                  allowedValues 校验不过、operations 声明 reject——一律 fail-closed
     */
    public static byte[][] rewrite(byte[][] objects, LuaRule rule, byte[] prefix) {
        long numkeys = parseNumKeys(objects);
        //numkeys 必须是 0..实际 KEYS 数，且在 long 域完成比较后再收窄 int——先收窄会被
        //2^32+1 这类值回绕成小整数绕过范围检查（改写按错位下标落到别的参数槽）
        if (numkeys < 0 || numkeys > (long) objects.length - 3L) {
            throw new LuaScriptRejectException("numkeys out of range: " + numkeys + ", args = " + (objects.length - 3));
        }
        int keyCount = (int) numkeys;
        byte[][] out = new byte[objects.length][];
        boolean changed = false;
        for (LuaRuleOperation operation : rule.getOperations()) {
            if (operation.getAction() == LuaRuleAction.REJECT) {
                throw new LuaScriptRejectException("rule declares reject, id = " + rule.getId());
            }
            int index = paramIndex(operation.getParam(), keyCount, objects.length);
            //动态命令位运行时校验（终审 Critical-2）：规则声明了合法值集的参数（如 Redisson 解锁脚本的
            //ARGV 命令位），实际值不在集内 → 整脚本拒——AST 命中规则不等于参数命令面可控，客户端可以把
            //PUBLISH 换成 INFO/CONFIG 等任意命令带过门禁。fail-closed，在改写/放行之前执行。
            checkAllowedValues(rule, operation, objects[index]);
            byte[] original = objects[index];
            byte[] rewritten;
            switch (operation.getAction()) {
                case PREPEND_SLOT_PREFIX:
                    rewritten = concat(prefix, original);
                    break;
                case STRIP_SLOT_PREFIX:
                    rewritten = stripPrefix(original, prefix);
                    break;
                case KEEP_ORIGINAL:
                    rewritten = original;
                    break;
                default:
                    throw new LuaScriptRejectException("unsupported rule action " + operation.getAction()
                            + ", rule = " + rule.getId());
            }
            out[index] = rewritten;
            if (rewritten != original) {
                changed = true;
            }
        }
        if (!changed) {
            return null;
        }
        //未被 operations 声明的位置一律原样保留（规则没碰的参数绝不改写）
        for (int i = 0; i < objects.length; i++) {
            if (out[i] == null) {
                out[i] = objects[i];
            }
        }
        return out;
    }

    private static long parseNumKeys(byte[][] objects) {
        try {
            return Utils.bytesToNum(objects[2]);
        } catch (Exception e) {
            throw new LuaScriptRejectException("numkeys not a number", e);
        }
    }

    //KEYS[i] → objects[2 + i]；ARGV[j] → objects[2 + numkeys + j]；越界 = 规则与命令不匹配
    private static int paramIndex(String param, int keyCount, int length) {
        boolean isKeys = param.startsWith("KEYS");
        int number = Integer.parseInt(param.substring(param.indexOf('[') + 1, param.length() - 1));
        int index = isKeys ? 2 + number : 2 + keyCount + number;
        if (number <= 0 || index < 0 || index >= length) {
            throw new LuaScriptRejectException("rule param out of range: " + param + ", keys = " + keyCount);
        }
        if (isKeys && number > keyCount) {
            throw new LuaScriptRejectException("rule param beyond numkeys: " + param + ", numkeys = " + keyCount);
        }
        return index;
    }

    //合法值集校验（大小写不敏感等值比较；错误信息不含参数原值——拒因细节只进日志，参数可能是敏感命令面探测）
    private static void checkAllowedValues(LuaRule rule, LuaRuleOperation operation, byte[] value) {
        List<String> allowedValues = operation.getAllowedValues();
        if (allowedValues == null) {
            return;
        }
        String actual = Utils.bytesToString(value);
        for (String allowed : allowedValues) {
            if (allowed.equalsIgnoreCase(actual)) {
                return;
            }
        }
        throw new LuaScriptRejectException("rule param value not in allowedValues, rule = " + rule.getId()
                + ", param = " + operation.getParam() + ", allowed = " + allowedValues);
    }

    private static byte[] concat(byte[] prefix, byte[] value) {
        byte[] out = new byte[prefix.length + value.length];
        System.arraycopy(prefix, 0, out, 0, prefix.length);
        System.arraycopy(value, 0, out, prefix.length, value.length);
        return out;
    }

    //只剥自己身份的前缀（字节序精确比较）；非自己的前缀原样保留（返回原数组实例）。
    //值恰好等于前缀时剥成空 byte[]（终审 Minor-8 定案：>= 而非 >，等值也是「自己的前缀」，
    //空值继续下游由 numkeys/命令语法拒，不许因为等值就把带前缀语义的值原样放行）
    private static byte[] stripPrefix(byte[] value, byte[] prefix) {
        if (value.length >= prefix.length) {
            boolean matches = true;
            for (int i = 0; i < prefix.length; i++) {
                if (value[i] != prefix[i]) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                byte[] out = new byte[value.length - prefix.length];
                System.arraycopy(value, prefix.length, out, 0, out.length);
                return out;
            }
        }
        return value;
    }
}
