package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.reply.ErrorReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Lua 脚本门禁——EVAL/EVALSHA/EVAL_RO/EVALSHA_RO 四入口的唯一通行路径（spec 定案 49：
 * EVAL/EVALSHA 不再透传；controller 裁定 2：四入口同一路径，SCRIPT LOAD/EXISTS 放行）。
 *
 * <p>行为（全部保守语义，未匹配/不合法/身份缺失一律拒绝）：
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
                new RuleMatcher(LuaRuleRepository.loadFromClasspath()), new ScriptShaRegistry(DEFAULT_SHA_CAPACITY));
    }

    private final RuleMatcher matcher;
    private final ScriptShaRegistry registry;

    public LuaScriptGate(RuleMatcher matcher, ScriptShaRegistry registry) {
        if (matcher == null || registry == null) {
            throw new IllegalArgumentException("matcher/registry must not be null");
        }
        this.matcher = matcher;
        this.registry = registry;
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
