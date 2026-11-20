package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.reply.ErrorReply;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Lua 规则引擎全场景测试（plan Task 0.4 Step 2，spec 定案 49）。
 *
 * <p>覆盖：canonical 规范化（换行/注释归一、字符串字面量不动）后 digest 稳定；
 * 三档匹配（exact-ast-pattern / call-sequence / constrained-pattern）各自正例；
 * 加锁方向三族（Task 4.3 补采的 tryLockInnerAsync——纯 key 全 keep-original，命中后
 * 参数逐字节不变、EVALSHA 零改动不换名）与未采集 lock 变体（ReadLock mode 脚本）拒绝；
 * 动态拼接频道（{@code local c='pub'..'lish'}）拒绝；未注册脚本拒绝且错误串逐字节精确；
 * {@code local channel = KEYS[2]} constrained 命中且改写只动该参数；keep-original 参数逐字节不变
 * （pinned key 红线）；规则加载 digest 冲突拒启动；EVAL/EVALSHA/EVAL_RO/EVALSHA_RO 四入口行为；
 * SCRIPT LOAD 记录 sha1 后 EVALSHA 命中改写转发。
 *
 * <p>全部纯 JVM 单测，不需要 Redis。
 */
public class LuaRuleEngineTest {

    // ==================================================================================
    // fixture：0.4a 采集的 Redisson 家族脚本原文（docs/redisson-script-survey/redisson-locks.csv）
    // ==================================================================================

    private static final String FORCE_UNLOCK_2KEYS_LITERAL = "if (redis.call('del', KEYS[1]) == 1) then redis.call('publish', KEYS[2], ARGV[1]); return 1 else return 0 end";
    private static final String UNLOCK_INNER_2KEYS_LITERAL = "if (redis.call('hexists', KEYS[1], ARGV[3]) == 0) then return nil;end; local counter = redis.call('hincrby', KEYS[1], ARGV[3], -1); if (counter > 0) then redis.call('pexpire', KEYS[1], ARGV[2]); return 0; else redis.call('del', KEYS[1]); redis.call('publish', KEYS[2], ARGV[1]); return 1; end; return nil;";
    private static final String UNLOCK_INNER_3KEYS_DYNAMIC = "local val = redis.call('get', KEYS[3]); if val ~= false then return tonumber(val);end; if (redis.call('hexists', KEYS[1], ARGV[3]) == 0) then return nil;end; local counter = redis.call('hincrby', KEYS[1], ARGV[3], -1); if (counter > 0) then redis.call('pexpire', KEYS[1], ARGV[2]); redis.call('set', KEYS[3], 0, 'px', ARGV[5]); return 0; else redis.call('del', KEYS[1]); redis.call(ARGV[4], KEYS[2], ARGV[1]); redis.call('set', KEYS[3], 1, 'px', ARGV[5]); return 1; end;";

    // 加锁方向三族原文（Task 4.3 补采，docs/redisson-script-survey/redisson-locks.csv 的
    // tryLockInnerAsync 行——Redisson lock()/tryLock() 实际发送的脚本，无 channel 操作）
    private static final String TRY_LOCK_HSET_TWO_BRANCH = "if (redis.call('exists', KEYS[1]) == 0) then redis.call('hset', KEYS[1], ARGV[2], 1); redis.call('pexpire', KEYS[1], ARGV[1]); return nil; end; if (redis.call('hexists', KEYS[1], ARGV[2]) == 1) then redis.call('hincrby', KEYS[1], ARGV[2], 1); redis.call('pexpire', KEYS[1], ARGV[1]); return nil; end; return redis.call('pttl', KEYS[1]);";
    private static final String TRY_LOCK_TWO_BRANCH = "if (redis.call('exists', KEYS[1]) == 0) then redis.call('hincrby', KEYS[1], ARGV[2], 1); redis.call('pexpire', KEYS[1], ARGV[1]); return nil; end; if (redis.call('hexists', KEYS[1], ARGV[2]) == 1) then redis.call('hincrby', KEYS[1], ARGV[2], 1); redis.call('pexpire', KEYS[1], ARGV[1]); return nil; end; return redis.call('pttl', KEYS[1]);";
    private static final String TRY_LOCK_OR_MERGED = "if ((redis.call('exists', KEYS[1]) == 0) or (redis.call('hexists', KEYS[1], ARGV[2]) == 1)) then redis.call('hincrby', KEYS[1], ARGV[2], 1); redis.call('pexpire', KEYS[1], ARGV[1]); return nil; end; return redis.call('pttl', KEYS[1]);";

    // RedissonReadLock 3.32.0 的加锁脚本开头（mode hash + KEYS[2] 拼接动态 key——
    // 未采集的 lock 变体，作为「不在预置规则内必须拒」的代表样本）
    private static final String READ_LOCK_MODE_SCRIPT_HEAD =
            "local mode = redis.call('hget', KEYS[1], 'mode'); if (mode == false) then "
                    + "redis.call('hset', KEYS[1], 'mode', 'read'); redis.call('hset', KEYS[1], ARGV[2], 1); "
                    + "redis.call('set', KEYS[2] .. ':1', 1); return nil; end; "
                    + "return redis.call('pttl', KEYS[1]);";

    // 3keys 家族的 rule id（预置规则，classpath luascript/rules/）
    private static final String RULE_3KEYS_DYNAMIC = "redisson-unlock-inner-3keys-dynamic-publish";
    private static final String RULE_TRY_LOCK_OR_MERGED = "redisson-try-lock-inner-1keys-exists-branch-or-merged";

    private static LuaRuleRepository presetRules() {
        return LuaRuleRepository.loadFromClasspath();
    }

    private static LuaRuleOperation op(String param, LuaRuleAction action) {
        return new LuaRuleOperation(param, action);
    }

    private static LuaRule rule(String id, LuaRuleMatch match, LuaRuleOperation... operations) {
        String digest = "fixed-digest-for-" + id;
        if (LuaRuleMatch.TYPE_EXACT.equals(match.getType())) {
            //exact 档的 digest 必须与 canonical 自洽（加载器强校验），测试里同样按真算
            digest = LuaScriptNormalizer.sha256Hex(match.getCanonical());
        }
        return new LuaRule(id, digest, match, Arrays.asList(operations), null, null);
    }

    private static ChannelInfo channel(Long bid, String bgroup) {
        ChannelInfo channelInfo = new ChannelInfo();
        channelInfo.setBid(bid);
        channelInfo.setBgroup(bgroup);
        return channelInfo;
    }

    private static Command cmd(String... args) {
        byte[][] objects = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            objects[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return new Command(objects);
    }

    private static String str(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    // ==================================================================================
    // 规范化：换行/注释归一后 digest 稳定；字符串字面量不动
    // ==================================================================================

    @Test
    public void normalizer_digestStable_acrossLineEndingsCommentsAndWhitespace() {
        String base = "local c = KEYS[2]\nredis.call('publish', c, ARGV[1])";
        //换行风格、行注释、块注释——canonical 归一后 digest 必须一致（扰动只发生在注释与既有空白处，
        //不新增独立空白：独立新增的换行会折叠成真实空格、改变 canonical，那是不同的脚本文本）
        String crlf = "local c = KEYS[2]\r\nredis.call('publish', c, ARGV[1])";
        String commented = "-- redisson unlock header\n" + base.replace("KEYS[2] redis", "KEYS[2] --[[ block\ncomment ]] redis") + " -- tail comment";
        String d1 = LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(base));
        String d2 = LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(crlf));
        String d3 = LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(commented));
        Assert.assertEquals("换行/注释差异必须归一为同一 digest", d1, d2);
        Assert.assertEquals("换行/注释差异必须归一为同一 digest", d1, d3);
        //归一后换行/注释必须消失（canonical 是单行折叠形态）
        Assert.assertFalse(LuaScriptNormalizer.canonical(base).contains("\n"));
        Assert.assertFalse(LuaScriptNormalizer.canonical(commented).contains("--"));
        //空白折叠语义（与 collect.py 逐字节一致）：字符串外连续空白折叠为单个空格但不删除——
        //真实存在于源码的空白是 canonical 内容的一部分（与 CSV 全量一致性测试互为印证）
        String spaced = "local   c\t= KEYS[2]\n\n\nredis.call( 'publish' ,  c , ARGV[1] )   ";
        Assert.assertEquals("local c = KEYS[2] redis.call( 'publish' , c , ARGV[1] )",
                LuaScriptNormalizer.canonical(spaced));
    }

    @Test
    public void normalizer_stringLiteralUntouched_andEscapePreserved() {
        //字符串字面量内容不参与归一：字面量变化 → digest 必须变化（不能被空白折叠吞掉）
        String a = "redis.call('set', KEYS[1], 'a b')";
        String b = "redis.call('set', KEYS[1], 'a  b')";
        String c = "redis.call('set', KEYS[1], 'a\\tb')";
        Assert.assertNotEquals("字符串字面量内部空白不许归一", LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(a)),
                LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(b)));
        Assert.assertNotEquals("字符串字面量内部转义不许解释", LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(a)),
                LuaScriptNormalizer.sha256Hex(LuaScriptNormalizer.canonical(c)));
        //canonical 里字面量原文逐字节保留（转义序列不解释、不改动）
        Assert.assertEquals("redis.call('set', KEYS[1], 'a\\tb')", LuaScriptNormalizer.canonical(c));
        //双引号与长字符串同样原样保留
        String longString = "local s = [[multi\nline]] redis.call('get', KEYS[1])";
        String canon = LuaScriptNormalizer.canonical(longString);
        Assert.assertTrue("长字符串内部逐字节保留（含换行）", canon.contains("[[multi\nline]]"));
        Assert.assertFalse("长字符串内部换行不许被折叠", canon.contains("multi line"));
    }

    @Test
    public void normalizer_lineCommentDeletedTogetherWithItsNewline() {
        //0.4a review 钉死语义：行注释与其收尾换行一起删除（注释不产生额外空白分隔）
        //"end;\nreturn" 注释在中间：'end;' + 注释(含换行) + 'return' → "end;return"
        Assert.assertEquals("end;return", LuaScriptNormalizer.canonical("end;-- comment\nreturn"));
        //注释前的空白仍按空白折叠规则产生一个空格
        Assert.assertEquals("a b", LuaScriptNormalizer.canonical("a -- comment\nb"));
        //末尾无换行的行注释：删到串尾
        Assert.assertEquals("a", LuaScriptNormalizer.canonical("a -- tail"));
        //--- 不是长注释开头（--[[ 才是），按行注释处理
        Assert.assertEquals("a", LuaScriptNormalizer.canonical("a ---[[ not block\n"));
    }

    // ==================================================================================
    // 三档匹配正例（plan Step 2：三档匹配各自正例）
    // ==================================================================================

    @Test
    public void exactTier_presetRule_hitsFamilyScriptWithFormattingNoise() {
        RuleMatcher matcher = new RuleMatcher(presetRules());
        //家族原文加注释与换行扰动后，canonical/digest 不变 → exact 档命中（扰动只允许出现在
        //注释与既有空白处——在无空白处插换行会产生新空格、改变 canonical，那是不同的脚本文本）
        String noisy = "-- redisson unlock\n" + UNLOCK_INNER_2KEYS_LITERAL.replace(";end;", ";end;\n") + " -- tail";
        LuaRule matched = matcher.match(noisy);
        Assert.assertNotNull("exact 档必须命中（归一化 token 流摘要 = canonical digest）", matched);
        Assert.assertEquals("redisson-unlock-inner-2keys-literal-publish", matched.getId());
        //不加扰动也命中
        Assert.assertEquals("redisson-unlock-inner-2keys-literal-publish", matcher.match(UNLOCK_INNER_2KEYS_LITERAL).getId());
    }

    @Test
    public void exactTier_presetTryLockRules_hitAllThreeAcquireFamilies() {
        //Task 4.3 补采的加锁方向三族：Redisson lock()/tryLock() 实际发送的脚本必须各自
        //命中预置规则（4.3 IT 修复前这里是 ERR lua script is not registered，全部 lock 操作挂）
        RuleMatcher matcher = new RuleMatcher(presetRules());
        Assert.assertEquals("3.1.0..3.12.2 hset 两分支族必须命中",
                "redisson-try-lock-inner-1keys-exists-branch-hset-two-branch", matcher.match(TRY_LOCK_HSET_TWO_BRANCH).getId());
        Assert.assertEquals("3.12.3..3.18.1 hincrby 两分支族必须命中",
                "redisson-try-lock-inner-1keys-exists-branch-two-branch", matcher.match(TRY_LOCK_TWO_BRANCH).getId());
        //3.32.0（IT 被测版本）在 or-merged 族；扰动（注释+既有空白处换行）后同样命中
        Assert.assertEquals("3.19.0+ or 合并族必须命中（3.32.0 形态）",
                RULE_TRY_LOCK_OR_MERGED, matcher.match(TRY_LOCK_OR_MERGED).getId());
        String noisy = "-- redisson tryLock\n" + TRY_LOCK_OR_MERGED.replace("; return nil;", ";\nreturn nil;") + " -- tail";
        Assert.assertEquals("加锁脚本扰动后 canonical 归一必须仍命中",
                RULE_TRY_LOCK_OR_MERGED, matcher.match(noisy).getId());
    }

    @Test
    public void tryLockRule_allKeepOriginal_paramsByteIdentical() {
        //加锁族 operations 全 keep-original（纯 key 脚本无 channel 操作）：EVAL 放行且
        //脚本/numkeys/KEYS/ARGV 全部逐字节不变（assertSame 钉 byte[] 实例不被换掉）
        byte[] lockKey = "it-lock-key".getBytes(StandardCharsets.UTF_8);
        byte[] leaseMillis = "30000".getBytes(StandardCharsets.UTF_8);
        byte[] lockName = "b8f0d7c2-1e2a-4f6b-9c3d-5a7e8f9a0b1c:31".getBytes(StandardCharsets.UTF_8);
        Command command = new Command(new byte[][]{
                "EVAL".getBytes(StandardCharsets.UTF_8),
                TRY_LOCK_OR_MERGED.getBytes(StandardCharsets.UTF_8),
                "1".getBytes(StandardCharsets.UTF_8),
                lockKey, leaseMillis, lockName});
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-4"), command);
        Assert.assertNull("加锁脚本命中预置族必须放行", reply);
        byte[][] out = command.getObjects();
        Assert.assertEquals("EVAL", str(out[0]));
        Assert.assertArrayEquals("脚本原文不改写", TRY_LOCK_OR_MERGED.getBytes(StandardCharsets.UTF_8), out[1]);
        Assert.assertEquals("numkeys 不变", "1", str(out[2]));
        Assert.assertSame("KEYS[1] keep-original 逐字节不变（锁 key 由客户端命名）", lockKey, out[3]);
        Assert.assertSame("ARGV[1] keep-original 逐字节不变（leaseTime）", leaseMillis, out[4]);
        Assert.assertSame("ARGV[2] keep-original 逐字节不变（lockName=持有者 hash 字段）", lockName, out[5]);

        //EVALSHA 零改动语义：SCRIPT LOAD 登记后 EVALSHA 命中 keep-original 规则 → 不换名、
        //参数数组保持原对象（Redisson 后续重入走 EVALSHA 的真实路径）
        ScriptShaRegistry registry = new ScriptShaRegistry(64);
        LuaScriptGate gate2 = new LuaScriptGate(new RuleMatcher(presetRules()), registry);
        Assert.assertNull(gate2.intercept(channel(1L, "slot-4"), cmd("SCRIPT", "LOAD", TRY_LOCK_OR_MERGED)));
        String sha = ScriptShaRegistry.sha1Hex(TRY_LOCK_OR_MERGED.getBytes(StandardCharsets.UTF_8));
        byte[][] original = new byte[][]{
                "EVALSHA".getBytes(StandardCharsets.UTF_8), sha.getBytes(StandardCharsets.UTF_8),
                "1".getBytes(StandardCharsets.UTF_8), lockKey, leaseMillis, lockName};
        Command evalsha = new Command(original);
        Assert.assertNull(gate2.intercept(channel(1L, "slot-4"), evalsha));
        Assert.assertSame("全 keep-original 零改动必须保持原命令对象原样（EVALSHA 不换名 EVAL）",
                original, evalsha.getObjects());
    }

    @Test
    public void uncollectedLockVariant_rejected() {
        //RedissonReadLock 3.32.0 的加锁脚本（mode hash + KEYS[2] 动态拼 key）不在预置规则内
        //（探查结论：动态拼 key 超出参数级改写模型，不纳入采集）——必须拒绝而非放行
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", READ_LOCK_MODE_SCRIPT_HEAD, "2", "rw-lock", "rw-timeout-prefix", "30000", "holder:1"));
        Assert.assertNotNull("未采集的 lock 变体脚本必须拒绝", reply);
        Assert.assertEquals("错误串逐字节精确", "ERR lua script is not registered", reply.getError());
    }

    @Test
    public void callSequenceTier_positive_hitsControlledCallOrder() {
        LuaRule seqRule = rule("seq-del-publish",
                matchCallSequence("del", "publish"),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(seqRule)));

        LuaRule matched = matcher.match("redis.call('del', KEYS[1])\nredis.call('publish', KEYS[2], ARGV[1])");
        Assert.assertNotNull("call-sequence 档必须命中同序脚本", matched);
        Assert.assertEquals("seq-del-publish", matched.getId());
    }

    @Test
    public void callSequenceTier_differentOrderOrExtraCalls_noMatch() {
        LuaRule seqRule = rule("seq-del-publish",
                matchCallSequence("del", "publish"),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(seqRule)));

        Assert.assertNull("调用序不同必须不命中", matcher.match("redis.call('publish', KEYS[2], ARGV[1]) redis.call('del', KEYS[1])"));
        Assert.assertNull("多出的调用必须不命中", matcher.match("redis.call('del', KEYS[1]) redis.call('publish', KEYS[2], ARGV[1]) redis.call('del', KEYS[1])"));
    }

    @Test
    public void callSequenceTier_offTargetChannel_noMatch() {
        //reviewer Important 1 反例：调用序与声明完全相等，但脚本的真实频道在规则未声明的位置
        //（KEYS[9]）——若只比命令名序列就命中，前缀会加到 KEYS[2] 而真频道 KEYS[9] 裸发
        LuaRule seqRule = rule("seq-del-publish",
                matchCallSequence("del", "publish"),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(seqRule)));
        LuaScriptGate gate = new LuaScriptGate(matcher, new ScriptShaRegistry(64));

        Assert.assertNull("频道位置与声明不符必须不命中（防改写脱靶）",
                matcher.match("redis.call('del', KEYS[1]) redis.call('publish', KEYS[9], ARGV[1])"));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "redis.call('del', KEYS[1]) redis.call('publish', KEYS[9], ARGV[1])", "2", "k1", "k2", "a1"));
        Assert.assertNotNull("脱靶脚本必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());

        //动态频道实参（变量未经块顶层 KEYS 直取绑定）同样不许命中
        Assert.assertNull("动态频道实参必须不命中",
                matcher.match("redis.call('del', KEYS[1]) local c = 'x' redis.call('publish', c, ARGV[1])"));

        //对照：频道位置与声明一致时照常命中（校验不误伤对齐场景）
        LuaRule hit = matcher.match("redis.call('del', KEYS[1]) redis.call('publish', KEYS[2], ARGV[1])");
        Assert.assertNotNull("对齐场景必须照常命中", hit);
        Assert.assertEquals("seq-del-publish", hit.getId());
    }

    @Test
    public void callSequenceTier_withoutPrepend_skipsChannelCheck() {
        //纯 strip/keep 规则无加前缀动作，无脱靶面：频道位置与 ops 不必对应，strip 目标位合法
        LuaRule stripRule = rule("seq-strip",
                matchCallSequence("publish"),
                op("KEYS[1]", LuaRuleAction.STRIP_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(stripRule))), new ScriptShaRegistry(64));
        Command command = cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "1|slot-7|chan", "v");
        Assert.assertNull(gate.intercept(channel(1L, "slot-7"), command));
        Assert.assertEquals("chan", str(command.getObjects()[3]));
    }

    @Test
    public void constrainedTier_positive_localChannelFromKeys() {
        LuaRule constrainedRule = rule("constrained-publish",
                matchConstrained(List.of("publish"), List.of(binding("channel", "KEYS[2]"))),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(constrainedRule)));

        LuaRule matched = matcher.match("local channel = KEYS[2]\nredis.call('publish', channel, ARGV[1])");
        Assert.assertNotNull("constrained 档必须命中（channel 直接赋值自 KEYS[2]）", matched);
        Assert.assertEquals("constrained-publish", matched.getId());
    }

    @Test
    public void constrainedTier_branchAssignment_noFalsePositive() {
        //reviewer Important 2 反例：分支内赋值可能运行时不生效——X=false 时脚本实际发布到
        //'dirty'（无前缀的裸频道），前缀却会加在 KEYS[2]。块内赋值一律按污染处理，不许命中
        LuaRule constrainedRule = rule("constrained-publish",
                matchConstrained(List.of("publish"), List.of(binding("channel", "KEYS[2]"))),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(constrainedRule)));
        LuaScriptGate gate = new LuaScriptGate(matcher, new ScriptShaRegistry(64));

        String branchScript = "local channel = 'dirty'\nif KEYS[3] == 'x' then channel = KEYS[2] end\nredis.call('publish', channel, ARGV[1])";
        Assert.assertNull("分支内赋值（可能不生效）必须不命中", matcher.match(branchScript));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", branchScript, "3", "k1", "k2", "k3", "a1"));
        Assert.assertNotNull("分支赋值脚本必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());

        //反向污染同样不命中：顶层绑定了 KEYS，分支里改成字面量（运行时可能发布裸值）
        String reverseScript = "local channel = KEYS[2]\nif KEYS[3] == 'x' then channel = 'dirty' end\nredis.call('publish', channel, ARGV[1])";
        Assert.assertNull("分支内改写为非 KEYS 来源必须不命中", matcher.match(reverseScript));

        //函数体内的赋值同样延迟执行，一律污染
        String functionScript = "local channel = KEYS[2]\nlocal f = function() channel = KEYS[5] end\nredis.call('publish', channel, ARGV[1])";
        Assert.assertNull("函数体内赋值必须不命中", matcher.match(functionScript));
    }

    // ==================================================================================
    // 默认拒绝（plan Step 2：动态拼接频道 reject；未注册脚本 reject 错误串精确）
    // ==================================================================================

    @Test
    public void dynamicConcatChannel_rejected() {
        //拼接来源的变量：单层变量追踪直接失败——binding 不成立、频道实参也是动态形态
        LuaRule constrainedRule = rule("constrained-publish",
                matchConstrained(List.of("publish"), List.of(binding("channel", "KEYS[2]"))),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(constrainedRule)));
        Assert.assertNull("拼接（..）来源的变量必须不命中 constrained 档",
                matcher.match("local c = 'pub' .. 'lish'\nredis.call('publish', c, ARGV[1])"));
        Assert.assertNull("函数调用来源的变量必须不命中 constrained 档",
                matcher.match("local c = get_channel()\nredis.call('publish', c, ARGV[1])"));
        Assert.assertNull("未绑定变量做频道实参必须不命中（动态频道 = 不可审核）",
                matcher.match("local channel = KEYS[2]\nlocal c = 'pub' .. 'lish'\nredis.call('publish', c, ARGV[1])"));

        //整脚本默认拒绝：预置规则不认拼接频道的脚本
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "local c = 'pub' .. 'lish'\nredis.call('publish', c, ARGV[1])", "1", "chan"));
        Assert.assertNotNull("动态拼接频道脚本必须拒绝", reply);
    }

    @Test
    public void unregisteredScript_rejectErrorStringExact() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "return redis.call('get', KEYS[1])", "1", "k"));
        Assert.assertNotNull("未注册脚本必须拒绝", reply);
        Assert.assertEquals("错误串逐字节精确", "ERR lua script is not registered", reply.getError());
    }

    @Test
    public void syntaxErrorScript_rejected() {
        RuleMatcher matcher = new RuleMatcher(presetRules());
        Assert.assertNull("语法不合法的脚本不许命中任何规则（fail-closed）", matcher.match("if then end end redis.call("));
    }

    // ==================================================================================
    // 改写：constrained 命中只改该参数；keep-original 逐字节不变（pinned key 红线）
    // ==================================================================================

    @Test
    public void constrainedHit_rewriteOnlyChannelParam() {
        LuaRule constrainedRule = rule("constrained-publish",
                matchConstrained(List.of("publish"), List.of(binding("channel", "KEYS[2]"))),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("KEYS[2]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(constrainedRule))), new ScriptShaRegistry(64));

        byte[] key1 = "lock-key".getBytes(StandardCharsets.UTF_8);
        byte[] key2 = "channel-key".getBytes(StandardCharsets.UTF_8);
        byte[] arg1 = "payload".getBytes(StandardCharsets.UTF_8);
        Command command = new Command(new byte[][]{
                "EVAL".getBytes(StandardCharsets.UTF_8),
                "local channel = KEYS[2]\nredis.call('publish', channel, ARGV[1])".getBytes(StandardCharsets.UTF_8),
                "2".getBytes(StandardCharsets.UTF_8),
                key1, key2, arg1});

        ErrorReply reply = gate.intercept(channel(1L, "slot-9"), command);
        Assert.assertNull("命中规则必须放行（改写后转发）", reply);
        byte[][] out = command.getObjects();
        Assert.assertEquals("命令名不变（EVAL 本来就是 EVAL）", "EVAL", str(out[0]));
        Assert.assertArrayEquals("脚本原文不改写", "local channel = KEYS[2]\nredis.call('publish', channel, ARGV[1])".getBytes(StandardCharsets.UTF_8), out[1]);
        Assert.assertEquals("numkeys 不变", "2", str(out[2]));
        Assert.assertSame("KEYS[1] keep-original 必须逐字节不变（红线：同一 byte[] 实例）", key1, out[3]);
        Assert.assertEquals("KEYS[2] 加 slot 前缀，前缀格式 1|<slotId>|", "1|slot-9|channel-key", str(out[4]));
        Assert.assertSame("ARGV[1] keep-original 必须逐字节不变", arg1, out[5]);
    }

    @Test
    public void keepOriginalParams_byteIdentical_in3KeysRule() {
        //3keys 家族规则：KEYS[1]/KEYS[2]/KEYS[3]/ARGV 全部原样，只有 KEYS[2]（channel）加前缀
        byte[] k1 = "lock".getBytes(StandardCharsets.UTF_8);
        byte[] k2 = "chan".getBytes(StandardCharsets.UTF_8);
        byte[] k3 = "latch".getBytes(StandardCharsets.UTF_8);
        byte[] a1 = "v1".getBytes(StandardCharsets.UTF_8);
        byte[] publish = "publish".getBytes(StandardCharsets.UTF_8);
        byte[] a5 = "v5".getBytes(StandardCharsets.UTF_8);
        Command command = new Command(new byte[][]{
                "EVAL".getBytes(StandardCharsets.UTF_8),
                UNLOCK_INNER_3KEYS_DYNAMIC.getBytes(StandardCharsets.UTF_8),
                "3".getBytes(StandardCharsets.UTF_8),
                k1, k2, k3, a1, "v2".getBytes(StandardCharsets.UTF_8),
                "v3".getBytes(StandardCharsets.UTF_8), publish, a5});

        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-3"), command);
        Assert.assertNull(reply);
        byte[][] out = command.getObjects();
        Assert.assertEquals("3keys 规则应命中", RULE_3KEYS_DYNAMIC, matcherOf(presetRules()).match(UNLOCK_INNER_3KEYS_DYNAMIC).getId());
        Assert.assertSame("KEYS[1] 逐字节不变", k1, out[3]);
        Assert.assertEquals("KEYS[2]（channel）加前缀", "1|slot-3|chan", str(out[4]));
        Assert.assertSame("KEYS[3] 逐字节不变", k3, out[5]);
        Assert.assertSame("ARGV[4]（动态命令位）合法值逐字节不变", publish, out[9]);
        Assert.assertSame("ARGV[5] 逐字节不变（位置 = 3 + numkeys + 5，下标 10）", a5, out[10]);
    }

    // ==================================================================================
    // 动态命令位运行时校验（终审 Critical-2：ARGV 命令位换任意命令必须整脚本拒）
    // ==================================================================================

    private static final String FORCE_UNLOCK_2KEYS_DYNAMIC =
            "if (redis.call('del', KEYS[1]) == 1) then redis.call(ARGV[2], KEYS[2], ARGV[1]); return 1 else return 0 end";

    @Test
    public void dynamicCommandPosition_outOfAllowedSet_rejected() {
        //AST 命中规则 ≠ 参数命令面可控：ARGV[2] 声明为命令名位（合法集 publish/spublish），
        //客户端把它换成 SET/INFO/CONFIG 都必须整脚本拒（fail-closed），错误串与其他拒绝统一
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        Assert.assertEquals("redisson-force-unlock-2keys-dynamic-publish",
                matcherOf(presetRules()).match(FORCE_UNLOCK_2KEYS_DYNAMIC).getId());
        for (String illegal : new String[]{"set", "INFO", "CONFIG", "keys", "eval"}) {
            ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                    cmd("EVAL", FORCE_UNLOCK_2KEYS_DYNAMIC, "2", "k1", "k2", "payload", illegal));
            Assert.assertNotNull("动态命令位非法值必须拒: " + illegal, reply);
            Assert.assertEquals("ERR lua script is not registered", reply.getError());
        }
    }

    @Test
    public void dynamicCommandPosition_allowedValues_passCaseInsensitive() {
        //合法集大小写不敏感：publish/PUBLISH/spublish/SPUBLISH 都放行，且命令位参数逐字节原样
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        for (String legal : new String[]{"publish", "PUBLISH", "spublish", "SPUBLISH"}) {
            byte[] commandArg = legal.getBytes(StandardCharsets.UTF_8);
            Command command = new Command(new byte[][]{
                    "EVAL".getBytes(StandardCharsets.UTF_8),
                    FORCE_UNLOCK_2KEYS_DYNAMIC.getBytes(StandardCharsets.UTF_8),
                    "2".getBytes(StandardCharsets.UTF_8),
                    "k1".getBytes(StandardCharsets.UTF_8), "k2".getBytes(StandardCharsets.UTF_8),
                    "payload".getBytes(StandardCharsets.UTF_8), commandArg});
            ErrorReply reply = gate.intercept(channel(1L, "slot-1"), command);
            Assert.assertNull("动态命令位合法值必须放行: " + legal, reply);
            //ARGV[2] 位置 = 2 + numkeys(2) + 2 = 下标 6；keep-original 逐字节不变（同实例）
            Assert.assertSame("命令位参数 keep-original 逐字节不变", commandArg, command.getObjects()[6]);
        }
    }

    @Test
    public void dynamicCommandPosition_allowedValuesOnKeys_rejectedToo() {
        //schema 正交性：allowedValues 声明在 KEYS 位同样生效（规则 JSON 目前只用在 ARGV 命令位，
        //但校验机制按 operation 生效，不按参数类别放宽）
        LuaRule seqRule = rule("seq-keys-allowed",
                matchCallSequence("publish"),
                new LuaRuleOperation("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL, List.of("chan-a")),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(seqRule))), new ScriptShaRegistry(64));

        ErrorReply pass = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "chan-a", "v"));
        Assert.assertNull("值在合法集内放行", pass);

        ErrorReply reject = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "chan-b", "v"));
        Assert.assertNotNull("值不在合法集内整脚本拒", reject);
        Assert.assertEquals("ERR lua script is not registered", reject.getError());
    }

    @Test
    public void ruleLoad_emptyAllowedValues_rejected() {
        //加载期 schema 校验：allowedValues 声明了就不许是空集/含空串（空约束是规则文件错误）
        try {
            new LuaRuleOperation("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL, List.of());
            Assert.fail("空 allowedValues 必须在构造期失败");
        } catch (IllegalArgumentException expected) {
            //expected
        }
        try {
            new LuaRuleOperation("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL, java.util.Arrays.asList("publish", ""));
            Assert.fail("含空串的 allowedValues 必须在构造期失败");
        } catch (IllegalArgumentException expected) {
            //expected
        }
    }

    @Test
    public void rewriteParamBeyondDeclaredArgs_failClosed() {
        //规则声明 KEYS[3] 但命令只给了 2 个 key：规则与实际命令不匹配 → 拒绝（不许越界改写）
        LuaRule bad = rule("seq-del-publish",
                matchCallSequence("del", "publish"),
                op("KEYS[3]", LuaRuleAction.PREPEND_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(bad))), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", "redis.call('del', KEYS[1]) redis.call('publish', KEYS[2], ARGV[1])", "2", "k1", "k2", "a1"));
        Assert.assertNotNull("参数越界必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());
    }

    @Test
    public void rejectActionOperation_failClosed() {
        LuaRule rejectRule = rule("reject-all",
                matchCallSequence("del"),
                op("KEYS[1]", LuaRuleAction.REJECT));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(rejectRule))), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"), cmd("EVAL", "redis.call('del', KEYS[1])", "1", "k"));
        Assert.assertNotNull("operations 声明 reject 的脚本必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());
    }

    @Test
    public void stripSlotPrefixAction_stripsOwnPrefixOnly() {
        LuaRule stripRule = rule("strip-test",
                matchCallSequence("publish"),
                op("KEYS[1]", LuaRuleAction.STRIP_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(stripRule))), new ScriptShaRegistry(64));

        Command command = cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "1|slot-7|chan", "v");
        Assert.assertNull(gate.intercept(channel(1L, "slot-7"), command));
        Assert.assertEquals("自己的前缀被剥掉", "chan", str(command.getObjects()[3]));

        Command foreign = cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "2|slot-x|chan", "v");
        Assert.assertNull(gate.intercept(channel(1L, "slot-7"), foreign));
        Assert.assertEquals("不是自己 slot 的前缀不许剥（原样保留）", "2|slot-x|chan", str(foreign.getObjects()[3]));
    }

    @Test
    public void stripSlotPrefix_valueEqualsPrefix_stripsToEmpty() {
        //终审 Minor-8 定案：值恰好等于前缀也是「自己的前缀」，剥成空 byte[]（>= 而非 >）——
        //空值继续由下游命令语法拒，不因等值边界把带前缀语义的值原样放行
        LuaRule stripRule = rule("strip-equal",
                matchCallSequence("publish"),
                op("KEYS[1]", LuaRuleAction.STRIP_SLOT_PREFIX),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(stripRule))), new ScriptShaRegistry(64));

        Command command = cmd("EVAL", "redis.call('publish', KEYS[1], ARGV[1])", "1", "1|slot-7|", "v");
        Assert.assertNull(gate.intercept(channel(1L, "slot-7"), command));
        Assert.assertEquals("前缀等值必须剥成空串", 0, command.getObjects()[3].length);
    }

    // ==================================================================================
    // 规则加载：digest 冲突拒启动；schema 校验；版本兼容区间
    // ==================================================================================

    @Test
    public void presetRules_nineLoadFromClasspath() {
        LuaRuleRepository repository = presetRules();
        Assert.assertEquals("0.4a 交付 6 条 + Task 4.3 补采加锁方向 3 条 = 9 条预置规则",
                9, repository.getAll().size());
        List<String> ids = new ArrayList<>();
        for (LuaRule r : repository.getAll()) {
            ids.add(r.getId());
        }
        Assert.assertTrue(ids.contains("redisson-force-unlock-2keys-literal-publish"));
        Assert.assertTrue(ids.contains("redisson-force-unlock-2keys-dynamic-publish"));
        Assert.assertTrue(ids.contains("redisson-unlock-inner-2keys-literal-publish"));
        Assert.assertTrue(ids.contains("redisson-unlock-inner-2keys-exists-branch-literal-publish"));
        Assert.assertTrue(ids.contains("redisson-unlock-inner-2keys-dynamic-publish"));
        Assert.assertTrue(ids.contains(RULE_3KEYS_DYNAMIC));
        Assert.assertTrue(ids.contains("redisson-try-lock-inner-1keys-exists-branch-hset-two-branch"));
        Assert.assertTrue(ids.contains("redisson-try-lock-inner-1keys-exists-branch-two-branch"));
        Assert.assertTrue(ids.contains(RULE_TRY_LOCK_OR_MERGED));
    }

    @Test
    public void ruleLoad_digestConflict_rejectStartup() {
        String canonical = "redis.call('get', KEYS[1])";
        String digest = LuaScriptNormalizer.sha256Hex(canonical);
        LuaRule r1 = new LuaRule("dup-a", digest, matchExact(canonical), List.of(op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL)), null, null);
        LuaRule r2 = new LuaRule("dup-b", digest, matchExact(canonical), List.of(op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL)), null, null);
        try {
            new LuaRuleRepository(List.of(r1, r2));
            Assert.fail("同 digest 两条规则必须在加载期失败（拒启动）");
        } catch (IllegalStateException expected) {
            //expected
        }
    }

    @Test
    public void ruleLoad_exactDigestMismatch_rejected() {
        //exact 档 digest 与 canonical 不自洽 → 拒绝（防手改规则文件破坏指纹语义）
        LuaRule bad = new LuaRule("bad", "0000deadbeef", matchExact("redis.call('get', KEYS[1])"),
                List.of(op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL)), null, null);
        try {
            new LuaRuleRepository(List.of(bad));
            Assert.fail("exact 档 digest 与 canonical 不一致必须在加载期失败");
        } catch (IllegalStateException expected) {
            //expected
        }
    }

    @Test
    public void ruleLoad_invalidOperationParam_rejected() {
        try {
            new LuaRuleRepository(List.of(rule("bad-param", matchCallSequence("del"), op("key1", LuaRuleAction.KEEP_ORIGINAL))));
            Assert.fail("非法 param（必须是 KEYS[n]/ARGV[m]）必须在加载期失败");
        } catch (IllegalArgumentException expected) {
            //expected
        }
        try {
            new LuaRuleRepository(List.of(rule("bad-action", matchCallSequence("del"), op("KEYS[1]", null))));
            Assert.fail("缺失 action 必须在加载期失败");
        } catch (IllegalArgumentException expected) {
            //expected
        }
    }

    @Test
    public void versionCompare_andRange() {
        Assert.assertEquals(0, LuaRuleRepository.compareVersion("1.4.3-wx.1", "1.4.3-wx.1"));
        Assert.assertTrue(LuaRuleRepository.compareVersion("1.4.3-wx.2", "1.4.3-wx.1") > 0);
        Assert.assertTrue(LuaRuleRepository.compareVersion("1.4.3", "1.4.3-wx.1") < 0);
        Assert.assertTrue(LuaRuleRepository.compareVersion("1.4.4", "1.4.3-wx.9") > 0);
        Assert.assertTrue(LuaRuleRepository.compareVersion("1.5.0", "1.4.99") > 0);

        LuaRule base = rule("v", matchCallSequence("del"), op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL));
        Assert.assertTrue("min/max 都空 = 恒在区间", LuaRuleRepository.inVersionRange(base, "9.9.9-wx.7"));

        LuaRule bounded = new LuaRule("bounded", base.getDigest(), base.getMatch(), base.getOperations(), "1.4.3-wx.2", "2.0.0");
        Assert.assertFalse("低于 min 不在区间", LuaRuleRepository.inVersionRange(bounded, "1.4.3-wx.1"));
        Assert.assertTrue("等于 min 在区间（闭区间）", LuaRuleRepository.inVersionRange(bounded, "1.4.3-wx.2"));
        Assert.assertTrue(LuaRuleRepository.inVersionRange(bounded, "1.9.9"));
        Assert.assertFalse("高于 max 不在区间", LuaRuleRepository.inVersionRange(bounded, "2.0.0-wx.1"));
    }

    @Test
    public void versionRangeExcludedRule_notMatched() {
        String canonical = "redis.call('del', KEYS[1]) redis.call('publish', KEYS[2], ARGV[1])";
        String digest = LuaScriptNormalizer.sha256Hex(canonical);
        LuaRule expired = new LuaRule("expired-rule", digest, matchExact(canonical),
                List.of(op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL)), null, "1.4.3-wx.0");
        RuleMatcher matcher = new RuleMatcher(new LuaRuleRepository(List.of(expired)));
        Assert.assertNull("超出 maxProxyVersion 的规则不许命中", matcher.match(canonical));
    }

    // ==================================================================================
    // EVAL 四入口门禁（EVAL/EVALSHA/EVAL_RO/EVALSHA_RO 同一路径）+ SCRIPT LOAD sha1 记录
    // ==================================================================================

    @Test
    public void eval_matchedRule_rewritesArgsAndForwards() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        Command command = cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "lock-key", "channel-key", "payload");
        ErrorReply reply = gate.intercept(channel(1L, "slot-5"), command);
        Assert.assertNull("命中规则放行", reply);
        byte[][] out = command.getObjects();
        Assert.assertEquals("EVAL", str(out[0]));
        Assert.assertEquals("1|slot-5|channel-key", str(out[4]));
        Assert.assertArrayEquals("lock-key 原样", "lock-key".getBytes(StandardCharsets.UTF_8), out[3]);
    }

    @Test
    public void evalsha_unknownSha_rejectErrorStringExact() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        String unknownSha = "0000000000000000000000000000000000000000";
        ErrorReply reply = gate.intercept(channel(1L, "slot-5"),
                cmd("EVALSHA", unknownSha, "2", "k1", "k2", "a1"));
        Assert.assertNotNull("map 未命中的 EVALSHA 必须保守拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());
    }

    @Test
    public void scriptLoad_recordsSha_evalshaThenRewritesForwardAsEval() {
        ScriptShaRegistry registry = new ScriptShaRegistry(64);
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), registry);

        //1) SCRIPT LOAD：放行透传，同时记录 sha1 → 脚本原文
        ErrorReply loadReply = gate.intercept(channel(1L, "slot-5"), cmd("SCRIPT", "LOAD", FORCE_UNLOCK_2KEYS_LITERAL));
        Assert.assertNull("SCRIPT LOAD 放行", loadReply);
        String sha = ScriptShaRegistry.sha1Hex(FORCE_UNLOCK_2KEYS_LITERAL.getBytes(StandardCharsets.UTF_8));
        Assert.assertEquals("LOAD 后 sha1 必须可查回原文（Redis 的 SHA1 算法 = 原文 bytes 的小写 hex）",
                FORCE_UNLOCK_2KEYS_LITERAL, str(registry.get(sha)));

        //2) EVALSHA：sha 查回原文 → 规则命中 → 改写 → 以 EVAL 原文转发（改写版 sha 后端没存过）
        Command evalsha = cmd("EVALSHA", sha, "2", "lock-key", "channel-key", "payload");
        ErrorReply reply = gate.intercept(channel(1L, "slot-5"), evalsha);
        Assert.assertNull(reply);
        byte[][] out = evalsha.getObjects();
        Assert.assertEquals("改写后必须换名 EVAL 转发（后端缓存的是原文 sha1，改写版没有 sha1）", "EVAL", str(out[0]));
        Assert.assertEquals("1|slot-5|channel-key", str(out[4]));
        Assert.assertArrayEquals(FORCE_UNLOCK_2KEYS_LITERAL.getBytes(StandardCharsets.UTF_8), out[1]);
    }

    @Test
    public void evalsha_matchedButUnchanged_staysEvalsha() {
        //全 keep-original 规则命中且零改动 → 保持 EVALSHA 转发（省一次脚本重发，不改 sha1 语义）
        LuaRule keepRule = rule("keep-all",
                matchCallSequence("publish"),
                op("KEYS[1]", LuaRuleAction.KEEP_ORIGINAL),
                op("ARGV[1]", LuaRuleAction.KEEP_ORIGINAL));
        ScriptShaRegistry registry = new ScriptShaRegistry(64);
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(new LuaRuleRepository(List.of(keepRule))), registry);
        String script = "redis.call('publish', KEYS[1], ARGV[1])";
        registry.record(script.getBytes(StandardCharsets.UTF_8));
        String sha = ScriptShaRegistry.sha1Hex(script.getBytes(StandardCharsets.UTF_8));
        byte[][] original = new byte[][]{
                "EVALSHA".getBytes(StandardCharsets.UTF_8), sha.getBytes(StandardCharsets.UTF_8),
                "1".getBytes(StandardCharsets.UTF_8), "chan".getBytes(StandardCharsets.UTF_8),
                "v".getBytes(StandardCharsets.UTF_8)};
        Command command = new Command(original);
        Assert.assertNull(gate.intercept(channel(1L, "slot-5"), command));
        Assert.assertSame("零改动必须保持原命令对象原样（EVALSHA 不换名）", original, command.getObjects());
        Assert.assertEquals("EVALSHA", str(command.getObjects()[0]));
    }

    @Test
    public void evalRo_andEvalshaRo_sameGatePath() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reject = gate.intercept(channel(1L, "slot-5"), cmd("EVAL_RO", "return redis.call('get', KEYS[1])", "1", "k"));
        Assert.assertNotNull("EVAL_RO 同样默认拒绝", reject);
        Assert.assertEquals("ERR lua script is not registered", reject.getError());

        ScriptShaRegistry registry = new ScriptShaRegistry(64);
        LuaScriptGate gate2 = new LuaScriptGate(new RuleMatcher(presetRules()), registry);
        String script = UNLOCK_INNER_2KEYS_LITERAL;
        registry.record(script.getBytes(StandardCharsets.UTF_8));
        String sha = ScriptShaRegistry.sha1Hex(script.getBytes(StandardCharsets.UTF_8));
        Command evalshaRo = cmd("EVALSHA_RO", sha, "2", "lock", "chan", "p1", "p2", "p3");
        Assert.assertNull(gate2.intercept(channel(1L, "slot-5"), evalshaRo));
        Assert.assertEquals("EVALSHA_RO 改写后换名 EVAL_RO", "EVAL_RO", str(evalshaRo.getObjects()[0]));
        Assert.assertEquals("1|slot-5|chan", str(evalshaRo.getObjects()[4]));
    }

    @Test
    public void missingIdentity_failClosed() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        //无 bid
        ErrorReply r1 = gate.intercept(channel(null, "slot-1"), cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "k1", "k2", "a1"));
        Assert.assertNotNull("无身份必须拒绝（fail-closed）", r1);
        //无 bgroup
        ErrorReply r2 = gate.intercept(channel(1L, null), cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "k1", "k2", "a1"));
        Assert.assertNotNull("身份不完整必须拒绝", r2);
        //bgroup 空串
        ErrorReply r3 = gate.intercept(channel(1L, ""), cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "k1", "k2", "a1"));
        Assert.assertNotNull(r3);
        Assert.assertEquals("统一保守错误串", "ERR lua script is not registered", r1.getError());
    }

    @Test
    public void malformedEvalArgs_argNumWrong() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply r1 = gate.intercept(channel(1L, "slot-1"), cmd("EVAL", "return 1"));
        Assert.assertNotNull("EVAL 少参数必须报参数错", r1);
        //错误串与 Redis 同款（命令名小写，strRaw 形态）
        Assert.assertEquals("ERR wrong number of arguments for 'eval' command", r1.getError());

        ErrorReply r2 = gate.intercept(channel(1L, "slot-1"), cmd("EVAL", "return 1", "2", "k1"));
        Assert.assertNotNull("numkeys 大于实际 key 数必须报错", r2);
    }

    @Test
    public void garbageNumkeys_failClosed() {
        //numkeys 槽位不是数字（如负数/乱码）时参数定位不成立，必须 fail-closed 拒绝——
        //绝不允许按错位下标改写参数（负数 numkeys 会让 ARGV 定位指向 numkeys 槽位本身）
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "-1", "k1", "k2", "a1"));
        Assert.assertNotNull("负数 numkeys 必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());

        ErrorReply reply2 = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "abc", "k1", "k2", "a1"));
        Assert.assertNotNull("非数字 numkeys 必须拒绝", reply2);
        Assert.assertEquals("ERR lua script is not registered", reply2.getError());
    }

    @Test
    public void numkeysIntWraparound_failClosed() {
        //reviewer Minor 1：numkeys=2^32+1 若先收窄 int 再比较会回绕成 1 绕过范围检查——
        //必须在 long 域完成比较；本用例的脚本本身能命中预置规则，拒绝必须发生在改写层
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "4294967297", "k1", "k2", "a1"));
        Assert.assertNotNull("回绕 numkeys 必须拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());

        ErrorReply reply2 = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "4294967298", "k1", "k2", "a1"));
        Assert.assertNotNull(reply2);
        Assert.assertEquals("ERR lua script is not registered", reply2.getError());
    }

    @Test
    public void canonicalIae_failClosedAtGate() {
        //reviewer Minor 2：匹配环节抛 IllegalArgumentException（tree-sitter 判合法但规范化扫描器
        //判未终结字符串的分歧脚本——经 7 组候选实测无法从公开输入构造，见报告 Fix round 1 节）
        //时，门禁必须转保守拒绝，绝不让异常穿透成连接错误。此处用 stand-in 匹配器模拟分歧抛出，
        //钉住门禁防线的 fail-closed 行为（match 内部还有同款收口，见 RuleMatcher.match）。
        RuleMatcher diverged = new RuleMatcher(presetRules()) {
            @Override
            public LuaRule match(String script) {
                throw new IllegalArgumentException("unterminated lua string at 12");
            }
        };
        LuaScriptGate gate = new LuaScriptGate(diverged, new ScriptShaRegistry(64));
        ErrorReply reply = gate.intercept(channel(1L, "slot-1"),
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "k1", "k2", "a1"));
        Assert.assertNotNull("IAE 分歧必须转保守拒绝", reply);
        Assert.assertEquals("ERR lua script is not registered", reply.getError());
    }

    @Test
    public void concurrentMatch_deterministicResults() throws Exception {
        //parser-per-parse 形态的并发确定性钉住：多线程同时 match/intercept，结果必须与单线程一致
        //（tree-sitter 的 language 对象并发只读共享；TSParser 每次新建）
        final RuleMatcher matcher = new RuleMatcher(presetRules());
        final LuaScriptGate gate = new LuaScriptGate(matcher, new ScriptShaRegistry(64));
        final String matchedScript = FORCE_UNLOCK_2KEYS_LITERAL;
        final String unmatchedScript = "return redis.call('get', KEYS[1])";
        final List<Throwable> errors = new ArrayList<>();
        Thread[] threads = new Thread[4];
        for (int t = 0; t < threads.length; t++) {
            threads[t] = new Thread(() -> {
                try {
                    for (int i = 0; i < 50; i++) {
                        LuaRule hit = matcher.match(matchedScript);
                        Assert.assertNotNull("并发下命中规则不许丢失", hit);
                        Assert.assertEquals("redisson-force-unlock-2keys-literal-publish", hit.getId());
                        Assert.assertNull("并发下未匹配脚本不许误命中（false-OK 是安全洞）", matcher.match(unmatchedScript));
                        ErrorReply reject = gate.intercept(channel(1L, "slot-1"), cmd("EVAL", unmatchedScript, "1", "k"));
                        Assert.assertNotNull(reject);
                        ErrorReply pass = gate.intercept(channel(1L, "slot-1"), cmd("EVAL", matchedScript, "2", "k1", "k2", "a1"));
                        Assert.assertNull(pass);
                    }
                } catch (Throwable e) {
                    synchronized (errors) {
                        errors.add(e);
                    }
                }
            }, "lua-engine-concurrent-" + t);
            threads[t].start();
        }
        for (Thread thread : threads) {
            thread.join(30000);
        }
        Assert.assertTrue("并发线程内断言失败: " + errors, errors.isEmpty());
    }

    @Test
    public void scriptSubcommands_otherThanLoad_passThrough() {
        LuaScriptGate gate = new LuaScriptGate(new RuleMatcher(presetRules()), new ScriptShaRegistry(64));
        Assert.assertNull("SCRIPT EXISTS 放行", gate.intercept(channel(1L, "slot-1"), cmd("SCRIPT", "EXISTS", "abc")));
        Assert.assertNull("小写 load 同样记录并放行", gate.intercept(channel(1L, "slot-1"), cmd("script", "load", FORCE_UNLOCK_2KEYS_LITERAL)));
    }

    @Test
    public void shaRegistry_capacityCapped() {
        ScriptShaRegistry registry = new ScriptShaRegistry(4);
        for (int i = 0; i < 10; i++) {
            registry.record(("script-" + i).getBytes(StandardCharsets.UTF_8));
        }
        Assert.assertEquals("超过容量后不再记录新条目（防滥用）", 4, registry.size());
        Assert.assertNotNull("容量内条目仍可查", registry.get(ScriptShaRegistry.sha1Hex("script-0".getBytes(StandardCharsets.UTF_8))));
        Assert.assertNull("溢出条目不记录", registry.get(ScriptShaRegistry.sha1Hex("script-9".getBytes(StandardCharsets.UTF_8))));
    }

    @Test
    public void gateSingleton_loadsPresetRules() {
        LuaScriptGate gate = LuaScriptGate.getInstance();
        Assert.assertSame("单例", gate, LuaScriptGate.getInstance());
    }

    // ==================================================================================
    // grammar .so 启动期加载（终审 Important-6）：平台不符/资源缺失 fail-fast
    // ==================================================================================

    @Test
    public void grammarLoad_platformMismatch_failFastWithPlatformGuidance() {
        //注入非 linux-x86_64 平台形态：ISE 消息必须带平台指引（补产物流程），不许静默降级。
        //真平台验证：linux/amd64 由本套件全量（每次 gate 构造/parse）覆盖；arm64 无环境——留档建议见终审报告
        try {
            LuaSyntaxParser.loadLanguageFor("SunOS", "sparc", "luascript/native/linux-x86_64/libtree-sitter-lua-wx.so");
            Assert.fail("平台不符必须抛 ISE 拒启动");
        } catch (IllegalStateException e) {
            Assert.assertTrue("错误信息含当前平台事实: " + e.getMessage(),
                    e.getMessage().contains("os=sunos") && e.getMessage().contains("arch=sparc"));
            Assert.assertTrue("错误信息含 linux-x86_64 产物指引", e.getMessage().contains("linux-x86_64"));
            Assert.assertTrue("错误信息含补产物流程指引", e.getMessage().contains("lua-grammar/README.md"));
        }
    }

    @Test
    public void grammarLoad_missingResource_failFast() {
        //注入缺失资源名（平台合法）：ISE 指明缺失的资源，fail-fast 不降级
        try {
            LuaSyntaxParser.loadLanguageFor("linux", "amd64", "luascript/native/linux-x86_64/not-exist.so");
            Assert.fail("资源缺失必须抛 ISE 拒启动");
        } catch (IllegalStateException e) {
            Assert.assertTrue("错误信息指明缺失资源: " + e.getMessage(),
                    e.getMessage().contains("luascript/native/linux-x86_64/not-exist.so"));
        }
    }

    @Test
    public void grammarEnsureLoaded_currentPlatformLoadsOnce() {
        //本机（linux/amd64）ensureLoaded 幂等可用——gate 构造的启动期触发路径在真平台成立
        LuaSyntaxParser.ensureLoaded();
        LuaSyntaxParser.ensureLoaded();
    }

    // ==================================================================================
    // 测试辅助：规则 match 段构造
    // ==================================================================================

    // ==================================================================================
    // 形态收窄（spec §6.3「ns 不用规则引擎」）：门禁不适用时 EVAL/SCRIPT 整体透传
    // ==================================================================================

    @Test
    public void gateNotApplicable_evalPassesThroughEvenUnmatched() {
        //三参构造 seam：gateApplicable=false（ns 全量改写 converter 形态的生产投影）
        LuaScriptGate gate = new LuaScriptGate(matcherOf(presetRules()), new ScriptShaRegistry(64), () -> false);

        //未注册脚本 + 垃圾 numkeys 都直接放行（return null = 转发，参数数组逐字节不动）
        Command eval = cmd("EVAL", "return redis.call('KEYS', '*')", "0");
        Assert.assertNull("门禁不适用时未注册 EVAL 必须透传", gate.intercept(channel(1L, "slot-9"), eval));
        Assert.assertEquals("参数数组逐字节不动", "return redis.call('KEYS', '*')",
                new String(eval.getObjects()[1], StandardCharsets.UTF_8));

        //SCRIPT 也不登记（登记只服务于门禁自己的 EVALSHA 查回）
        Assert.assertNull(gate.intercept(channel(1L, "slot-9"),
                cmd("SCRIPT", "LOAD", "return redis.call('get', KEYS[1])")));
    }

    private static LuaRuleMatch matchExact(String canonical) {
        return new LuaRuleMatch(LuaRuleMatch.TYPE_EXACT, canonical, null, null);
    }

    private static LuaRuleMatch matchCallSequence(String... calls) {
        return new LuaRuleMatch(LuaRuleMatch.TYPE_CALL_SEQUENCE, null, Arrays.asList(calls), null);
    }

    private static LuaRuleMatch matchConstrained(List<String> calls, List<LuaRuleMatch.Binding> bindings) {
        return new LuaRuleMatch(LuaRuleMatch.TYPE_CONSTRAINED, null, calls, bindings);
    }

    private static LuaRuleMatch.Binding binding(String var, String from) {
        return new LuaRuleMatch.Binding(var, from);
    }

    private static RuleMatcher matcherOf(LuaRuleRepository repository) {
        return new RuleMatcher(repository);
    }
}
