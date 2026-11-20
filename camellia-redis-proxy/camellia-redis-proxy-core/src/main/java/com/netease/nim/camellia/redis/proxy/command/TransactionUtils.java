package com.netease.nim.camellia.redis.proxy.command;

import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.enums.RedisKeyword;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.netty.TransactionRecordEntry;
import com.netease.nim.camellia.redis.proxy.reply.MultiBulkReply;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.reply.StatusReply;
import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;

import java.util.List;

/**
 * 事务回包处理工具（fork 补丁，plan Task 0.4 Step 5，spec 定案 28/31）。
 *
 * <p>职责链（在 {@code CommandTask.replyCompleted} 的插件处理之前调用）：
 * <ul>
 *   <li>QUEUED 回复 → 把命令深拷贝进 {@link ChannelInfo} 的事务记录（必须在回复侧插件把
 *       原命令参数反向剥回逻辑值之前拷走，见 TransactionRecordEntry 的 javadoc）。
 *       不以 isInTransaction 标志为门——pipeline 场景下客户端把 EXEC 一起发出时，
 *       上游 client 在发送 EXEC 时就已翻转事务标志，后到的 QUEUED 回复仍要记录；</li>
 *   <li>MULTI 回复 OK → 清空记录（新事务干净起点）；嵌套 MULTI 回 ErrorReply 不清——
 *       事务仍在进行，已记录的命令不能丢（终审 Important-4）；</li>
 *   <li>DISCARD 回复 → 清空记录（事务放弃，spec 定案 31「DISCARD 清理」）；</li>
 *   <li>EXEC 回复 → 按事务记录重整回复数组：真实命令条目的回复项逐项交给注册的转换器做
 *       响应侧转换（keyConverter 的 reverseConvert 剥前缀等，含 XREAD/XREADGROUP 响应剥
 *       stream 名），虚拟占位（如事务内 SELECT）在对应位置合成 +OK；处理完清空记录。
 *       EXEC 回包是错误（EXECABORT 等）时跳过重整、只清记录。</li>
 * </ul>
 *
 * <p>配对纪律（spec 定案 31「重放不重复加前缀」的另一半）：每个回复项只与一个真实命令条目
 * 配对、转换一次；真实条目数与上游回复项数必须相等，不等则<b>原样返回不重整</b>并打错误日志
 * （fail-loud，不伪造配对——错位补齐会把 A 命令的回复配给 B 命令的转换，静默错配比缺回复更坏）。
 *
 * <p>逐项转换器用静态注册而非参数传递，是因为调用点在 command 包的核心回复链路，
 * 而转换器实体（Converters）在 plugin/converter 包、只在装了 converterPlugin 时才存在——
 * 与 0.4c 经 {@code PubSubUtils.checkKeyConverter} 参数传递的订阅回推钩子是同一纪律的两种形态：
 * 那里的调用点本来就在 converter 插件内，可直接传参；这里的调用点在核心链路，插件不装
 * 也必须保住虚拟占位合成（基础设施语义），所以核心只认接口、插件启动时注册实现。
 */
public class TransactionUtils {

    /**
     * EXEC 回包逐项转换器：对某个真实命令条目的回复项做响应侧转换
     * （实现方：ConverterProxyPlugin，转手给 Converters.convertReply——
     * 该方法对 ErrorReply/null 自带跳过语义）。实现抛出的异常在这里被捕获记日志、
     * 不外溢——单项转换失败不阻断整包回复写回。
     */
    public interface ReplyItemTransformer {
        void transform(Command recordedCommand, Reply itemReply);
    }

    private static volatile ReplyItemTransformer transformer;

    /**
     * 注册逐项转换器（ConverterProxyPlugin.init 时调用；传 null 清除——测试隔离用）。
     */
    public static void registerReplyItemTransformer(ReplyItemTransformer itemTransformer) {
        transformer = itemTransformer;
    }

    /**
     * 命令回复完成时的统一入口。返回值（可能与入参同实例，也可能因虚拟占位重整出新实例）
     * 作为后续插件链与写回客户端的回复。
     */
    public static Reply onCommandReply(Command command, Reply reply) {
        if (command == null || reply == null) {
            return reply;
        }
        ChannelInfo channelInfo = command.getChannelInfo();
        if (channelInfo == null) {
            return reply;
        }
        //QUEUED：上游已把命令排进事务——深拷贝记录（此刻参数还是发送形态/物理值）
        if (reply instanceof StatusReply
                && RedisKeyword.QUEUED.name().equals(((StatusReply) reply).getStatus())) {
            channelInfo.recordTransactionCommand(command);
            return reply;
        }
        RedisCommand redisCommand = command.getRedisCommand();
        if (redisCommand == RedisCommand.MULTI) {
            //只有 MULTI 真正成功开始新事务（回复 +OK）才清空记录拿干净起点；嵌套 MULTI 回
            // ErrorReply（Redis 报 MULTI calls can not be nested）——事务仍在进行，已记录的
            // QUEUED 命令一条都不能丢（终审 Important-4：清了会导致 EXEC 配对失真、逐项转换错位）
            if (reply instanceof StatusReply && RedisKeyword.OK.name().equals(((StatusReply) reply).getStatus())) {
                channelInfo.clearTransactionRecord();
            }
            return reply;
        }
        if (redisCommand == RedisCommand.DISCARD) {
            channelInfo.clearTransactionRecord();
            return reply;
        }
        if (redisCommand == RedisCommand.EXEC) {
            Reply reshaped = reshapeExecReply(channelInfo, reply);
            channelInfo.clearTransactionRecord();
            return reshaped;
        }
        return reply;
    }

    /**
     * 按事务记录重整 EXEC 回复数组：虚拟占位原位合成 +OK，真实条目的回复项逐项转换。
     * 无记录（UNWATCH 后 EXEC 报错等场景 DISCARD 语义已清）/无虚拟占位（回复天然 1:1）/
     * 计数不匹配（fail-loud）/非数组回复（EXECABORT 等）时原样返回。
     */
    private static Reply reshapeExecReply(ChannelInfo channelInfo, Reply reply) {
        if (!(reply instanceof MultiBulkReply)) {
            return reply;
        }
        Reply[] upstreamReplies = ((MultiBulkReply) reply).getReplies();
        if (upstreamReplies == null) {
            return reply;
        }
        List<TransactionRecordEntry> entries = channelInfo.getTransactionRecordSnapshot();
        if (entries.isEmpty()) {
            return reply;
        }
        int virtualCount = 0;
        int realCount = 0;
        for (TransactionRecordEntry entry : entries) {
            if (entry.isVirtual()) {
                virtualCount++;
            } else {
                realCount++;
            }
        }
        if (upstreamReplies.length != realCount) {
            //配对失真：不伪造、不错位，原样返回让客户端直接看到上游回复数异常
            ErrorLogCollector.collect(TransactionUtils.class,
                    "exec reply count mismatch, upstream replies = " + upstreamReplies.length
                            + ", recorded real commands = " + realCount
                            + ", virtual entries = " + virtualCount
                            + ", consid = " + channelInfo.getConsid());
            return reply;
        }
        if (virtualCount == 0) {
            //无虚拟占位：顺序天然 1:1，只做逐项响应侧转换（原回复数组原位变换，与上游
            //KEYS/SCAN 剥前缀的原位风格一致）
            for (int i = 0; i < entries.size(); i++) {
                transformItem(entries.get(i), upstreamReplies[i]);
            }
            return reply;
        }
        //有虚拟占位：重建数组，虚拟位合成 OK，真实位按序取上游回复项
        Reply[] reshaped = new Reply[entries.size()];
        int upstreamIndex = 0;
        for (int i = 0; i < entries.size(); i++) {
            TransactionRecordEntry entry = entries.get(i);
            if (entry.isVirtual()) {
                reshaped[i] = StatusReply.OK;
            } else {
                Reply item = upstreamReplies[upstreamIndex++];
                transformItem(entry, item);
                reshaped[i] = item;
            }
        }
        return new MultiBulkReply(reshaped);
    }

    private static void transformItem(TransactionRecordEntry entry, Reply itemReply) {
        if (entry.isVirtual() || itemReply == null) {
            return;
        }
        ReplyItemTransformer itemTransformer = transformer;
        if (itemTransformer == null) {
            return;
        }
        try {
            itemTransformer.transform(entry.getCommand(), itemReply);
        } catch (Exception e) {
            //单项转换失败不阻断整包回复（回复写回路径上，异常外溢会丢整包）；
            //记错误日志留痕，该项保持上游原样
            ErrorLogCollector.collect(TransactionUtils.class,
                    "exec reply item transform error, command = " + entry.getCommand().getName(), e);
        }
    }
}
