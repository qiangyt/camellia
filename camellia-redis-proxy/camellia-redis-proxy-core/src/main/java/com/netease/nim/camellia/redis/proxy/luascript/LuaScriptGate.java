package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.plugin.converter.ChannelOnlyKeyConverter;
import com.netease.nim.camellia.redis.proxy.reply.ErrorReply;
import com.netease.nim.camellia.redis.proxy.util.BeanInitUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.function.BooleanSupplier;

/**
 * Lua 脚本门禁——EVAL/EVALSHA/EVAL_RO/EVALSHA_RO 四入口的唯一通行路径（spec 定案 49：
 * EVAL/EVALSHA 不再透传；controller 裁定 2：四入口同一路径，SCRIPT LOAD/EXISTS 放行）。
 *
 * <p><b>适用形态 = channel-only converter（pinned）</b>（spec §6.3「ns 不用规则引擎」）：门禁是
 * channel-only converter 的脚本 channel 防线——channel-only 不改写 key，脚本内 channel 引用
 * 无法经 converter 加前缀，只能靠规则引擎改写显式参数；ns 形态（{@code converter.key.className}
 * = DefaultMultiTenantNamespaceKeyConverter 等 key/channel 全量改写 converter）的脚本显式 KEYS
 * 已被 converter 改写进本 slot 前缀域，其余面（他人 value/channel）由后端 ACL 挡（诚实边界，
 * spec §8.2）——该形态下 EVAL 系整体透传，门禁不适用。形态判定读 {@code converter.key.className}
 * （与 ConverterProxyPlugin.init 同键同源），每次 intercept 实时读（ProxyDynamicConf 带缓存，
 * 零额外开销；不做一次性快照，测试可换 conf 驱动两形态）。
 *
 * <p>行为（全部保守语义，未匹配/不合法/身份缺失一律拒绝；门禁适用时）：
 * <ul>
 *   <li>EVAL / EVAL_RO：脚本原文 → {@link RuleMatcher} 三档匹配 → 未命中拒绝；命中则按规则
 *       operations 改写实参数组后放行（有实际改动才换数组，零改动保持原命令）；</li>
 *   <li>EVALSHA / EVALSHA_RO：sha1 → {@link ScriptShaRegistry} 查回原文 → 同上。查不到 sha1
 *       拒绝（保守拒，语义与未注册一致，客户端 SCRIPT LOAD 重来即可——Redisson 遇 NOSCRIPT
 *       自动重载）；命中且改写后换名 EVAL/EVAL_RO 转发（后端缓存的是原文的 sha1，改写版没有
 *       sha1 可用），零改动保持 EVALSHA 转发；</li>
 *   <li>SCRIPT LOAD：放行透传，同时记录 sha1 → 原文；SCRIPT 其他子命令（EXISTS 等）纯放行。</li>
 * </ul>
 *
 * <p>连接身份（bid/bgroup，0.3 的模型：bid=1、bgroup=slotId）是改写前缀的来源；身份缺失/
 * 不完整时 fail-closed 拒绝脚本。所有拒绝对外统一 {@link #REJECT_ERROR}（不区分未注册/身份
 * 缺失等细节，避免给探测方报出内部状态；细节进日志）。
 *
 * <p>线程安全：无共享可变状态（matcher/repository 只读，registry 并发安全），可多连接并发调用。
 * 单例 {@link #getInstance()} 在 CommandsRouter 类加载时初始化——规则 digest 冲突等问题
 * fail-fast 在代理启动期暴露。
 */
public final class LuaScriptGate {

    private static final Logger logger = LoggerFactory.getLogger(LuaScriptGate.class);

    /** 统一保守拒绝错误串（含未注册脚本、EVALSHA 查无此 sha、身份缺失、规则拒绝等全部拒绝场景） */
    public static final String REJECT_ERROR = "ERR lua script is not registered";

    /** 单例的 sha 登记容量（controller 裁定 1：防滥用的容量上限） */
    static final int DEFAULT_SHA_CAPACITY = 1024;

    private static class Holder {
        private static final LuaScriptGate INSTANCE = new LuaScriptGate(
                new RuleMatcher(LuaRuleRepository.loadFromClasspath()), new ScriptShaRegistry(DEFAULT_SHA_CAPACITY),
                LuaScriptGate::channelOnlyConverterForm);
    }

    private final RuleMatcher matcher;
    private final ScriptShaRegistry registry;
    private final BooleanSupplier gateApplicable;

    /** UT 构造：门禁恒适用（直连单测不配 conf，测的是门禁本体行为）。 */
    public LuaScriptGate(RuleMatcher matcher, ScriptShaRegistry registry) {
        this(matcher, registry, () -> true);
    }

    /**
     * 生产构造（UT seam）：{@code gateApplicable} 决定门禁对本代理形态是否适用——生产单例绑
     * {@link #channelOnlyConverterForm()}（channel-only converter 形态才门禁）；不适用时
     * intercept 直接放行（EVAL 系透传，不做匹配/改写/sha 登记）。
     */
    LuaScriptGate(RuleMatcher matcher, ScriptShaRegistry registry, BooleanSupplier gateApplicable) {
        if (matcher == null || registry == null || gateApplicable == null) {
            throw new IllegalArgumentException("matcher/registry/gateApplicable must not be null");
        }
        this.matcher = matcher;
        this.registry = registry;
        this.gateApplicable = gateApplicable;
        //启动期显式加载 tree-sitter grammar（终审 Important-6）：平台不符/缺 .so 在 gate 构造时
        //fail-fast 拒启动，不等首个 EVAL 才暴露。生产单例在 CommandsRouter 类加载时初始化——
        //等价于代理启动期；幂等（类初始化只发生一次）
        LuaSyntaxParser.ensureLoaded();
    }

    /**
     * 门禁适用判定（生产形态）：{@code converter.key.className} 解析出的 KeyConverter 是
     * channel-only（或其子类）→ 适用；未配置/其他 converter（ns 全量改写等）→ 不适用（透传）。
     * 解析失败（类名非法）按适用处理——保守（该类名本会在 ConverterProxyPlugin.init 同键解析
     * 时让启动失败，走到这里只可能是异常路径，宁可多拦不放过）。
     */
    static boolean channelOnlyConverterForm() {
        String className = BeanInitUtils.getClassName("converter.key", null);
        if (className == null) {
            return false;
        }
        try {
            return ChannelOnlyKeyConverter.class.isAssignableFrom(BeanInitUtils.parseClass(className));
        } catch (RuntimeException e) {
            logger.warn("[lua-script] converter.key.className unparseable, gate stays on (conservative): {}", className);
            return true;
        }
    }

    public static LuaScriptGate getInstance() {
        return Holder.INSTANCE;
    }

    /**
     * 门禁入口（CommandsRouter 对 EVAL 系与 SCRIPT 命令调用）。
     *
     * @return null = 放行（命中且改写时已原地 updateObjects 回填命令）；非 null = 拒绝回复
     */
    public ErrorReply intercept(ChannelInfo channelInfo, Command command) {
        if (!gateApplicable.getAsBoolean()) {
            //非 channel-only 形态（ns 全量改写 converter / 未配 converter）：门禁不适用，EVAL 系
            //与 SCRIPT 整体透传（spec §6.3「ns 不用规则引擎」——脚本显式 KEYS 由 converter 改写，
            //其余面由后端 ACL 挡，诚实边界 spec §8.2）；不登记 sha（登记只服务于本门禁的 EVALSHA 查回）
            return null;
        }
        RedisCommand redisCommand = command.getRedisCommand();
        if (redisCommand == RedisCommand.SCRIPT) {
            return interceptScript(command);
        }
        byte[][] objects = command.getObjects();
        if (objects.length < 3) {
            return ErrorReply.argNumWrong(redisCommand);
        }
        byte[] prefix = ScriptRewriter.slotPrefix(channelInfo.getBid(), channelInfo.getBgroup());
        if (prefix == null) {
            return reject(channelInfo, redisCommand, "connection identity missing (bid/bgroup)");
        }
        boolean readOnly = redisCommand == RedisCommand.EVAL_RO || redisCommand == RedisCommand.EVALSHA_RO;
        byte[] script;
        if (redisCommand == RedisCommand.EVAL || redisCommand == RedisCommand.EVAL_RO) {
            script = objects[1];
        } else {
            //EVALSHA/EVALSHA_RO：sha1 查回原文（查不到 = 未注册/重启丢表，保守拒绝）
            script = registry.get(new String(objects[1], StandardCharsets.UTF_8));
            if (script == null) {
                return reject(channelInfo, redisCommand, "sha not registered");
            }
        }
        LuaRule rule;
        try {
            rule = matcher.match(new String(script, StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            //防线（match 内部已收口 canonical IAE，此处兜住其余IllegalArgumentException 形态的
            //解析分歧）：统一转保守拒绝，绝不让异常穿透出去把「脚本拒绝」变成「连接错误」
            return reject(channelInfo, redisCommand, "matcher rejected: " + e.getMessage());
        }
        if (rule == null) {
            return reject(channelInfo, redisCommand, "no rule matched (digest + dynamic tiers)");
        }
        byte[][] rewritten;
        try {
            rewritten = ScriptRewriter.rewrite(objects, rule, prefix);
        } catch (LuaScriptRejectException e) {
            return reject(channelInfo, redisCommand, "rewrite rejected: " + e.getMessage());
        }
        if (rewritten != null) {
            if (redisCommand == RedisCommand.EVALSHA || redisCommand == RedisCommand.EVALSHA_RO) {
                //改写版脚本后端没存过 sha1，必须以 EVAL 原文转发：0 号位换命令名，1 号位（原 sha1）
                //回填脚本原文
                rewritten[0] = (readOnly ? "EVAL_RO" : "EVAL").getBytes(StandardCharsets.UTF_8);
                rewritten[1] = script;
            }
            command.updateObjects(rewritten);
        }
        return null;
    }

    //SCRIPT 子命令：LOAD 放行 + 记录 sha1（key 算法与 Redis 一致）；其余子命令纯放行
    private ErrorReply interceptScript(Command command) {
        byte[][] objects = command.getObjects();
        if (objects.length >= 3 && equalsIgnoreCase(objects[1], "load")) {
            registry.record(objects[2]);
        }
        return null;
    }

    private static boolean equalsIgnoreCase(byte[] bytes, String expect) {
        return bytes != null && new String(bytes, StandardCharsets.UTF_8).equalsIgnoreCase(expect);
    }

    //统一拒绝出口：对外只回保守错误串，细节进 ERROR 日志（含脚本 digest 便于定位，不落脚本原文）
    private ErrorReply reject(ChannelInfo channelInfo, RedisCommand redisCommand, String reason) {
        logger.error("[lua-script] reject, command = {}, bid = {}, bgroup = {}, reason = {}",
                redisCommand, channelInfo.getBid(), channelInfo.getBgroup(), reason);
        return new ErrorReply(REJECT_ERROR);
    }
}
