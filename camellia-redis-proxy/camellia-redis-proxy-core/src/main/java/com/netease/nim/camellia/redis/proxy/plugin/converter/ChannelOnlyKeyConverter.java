package com.netease.nim.camellia.redis.proxy.plugin.converter;

import com.netease.nim.camellia.redis.proxy.command.CommandContext;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.luascript.ScriptRewriter;

import java.util.EnumSet;
import java.util.Set;

/**
 * channel-only KeyConverter——只改写 channel，key 一律不动（plan Task 0.4 Step 4；
 * spec 定案 26：Redisson 解锁被 pinned channel ACL 拒（实测），proxy-a 改用自有 converter，
 * 客户端侧 channelPrefix=null 由本类承担 channel 改写）。
 *
 * <p>行为：
 * <ul>
 *   <li><b>channel 族双向改写</b>：SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE/SSUBSCRIBE/
 *       SUNSUBSCRIBE/PUBLISH/SPUBLISH 八个命令，请求侧（客户端→后端）给 channel 加
 *       {@code 1|<slotId>|} 前缀，响应/回推侧（后端→客户端）剥掉<b>自己身份</b>的前缀。前缀格式
 *       与身份判定复用 {@link ScriptRewriter#slotPrefix}（0.4b Lua 规则引擎同源——同一连接的
 *       key 前缀与 channel 前缀必须逐字节一致，才能被后端 ACL 的同一 pattern 放行
 *       （key pattern 记法 {@code ~1|<slotId>|*}、channel 记法 {@code &1|<slotId>|*}），格式只此一份、不在这里另写）；</li>
 *   <li><b>族外命令逐字节不变</b>：GET/SET 等其余命令两方向都原样返回<b>原数组实例</b>
 *       （不复制不重构），key 路由、 hashtag、值语义零影响；</li>
 *   <li><b>EVAL/EVALSHA 不碰</b>（spec 定案 49）：converter 无法识别 EVAL 的 KEYS[2] 是
 *       channel，EVAL 系由 0.4b Lua 规则引擎单独处理，本类对 EVAL 系返回原实例；</li>
 *   <li><b>PUBSUB 管理查询不处理</b>（spec 定案 48）：CHANNELS/NUMSUB/SHARDCHANNELS 等
 *       已整体禁用，不在族清单里就是原样透传，由后端 ACL 的 {@code -pubsub} 拒绝；</li>
 *   <li><b>无身份/身份不完整原样透传</b>（spec §6.3 认可形态）：bid 空/非正或 bgroup 空时不
 *       加前缀也不剥前缀、不主动拒绝——无前缀 channel 会被后端 ACL（{@code &1|<slotId>|*} 且
 *       无前缀不匹配）fail-closed 自然拒绝。</li>
 * </ul>
 *
 * <p>加前缀不查重：客户端发来的 channel 若已带前缀（如自己拼出 {@code 1|<slotId>|x}），照常再加一层
 * （{@code 1|<slotId>|1|<slotId>|x}），不做「已带前缀就去重」的特殊处理——与上游多租户 converter
 * 同形态，无越权面：后端 ACL channel 模式 {@code &1|<slotId>|*} 只放行以本 slot 前缀开头的频道，
 * 本连接发出的频道名全部以自己的前缀开头，拼不出也订不到别的 slot 的频道（kailash 侧
 * AclRuleComposer 类注释的 channel pattern 语义段是同款说明）。
 *
 * <p>剥前缀语义：只剥与当前连接身份逐字节一致的前缀（别的 slot 的前缀、无前缀、恰好等于前缀的
 * 空名一律原样返回原实例）——与 0.4b ScriptRewriter.stripPrefix 同款纪律。
 *
 * <p>装配（Phase 1 kailash-camellia 安全插件 / Phase 3 e2e 栈配置消费，本类不含配置改动）：
 * 上游机制是插件链——{@code proxy.plugin.list} 配置里启用内建插件别名 {@code converterPlugin}
 * （{@link com.netease.nim.camellia.redis.proxy.plugin.ProxyPluginEnums} 里的
 * ConverterProxyPlugin），再用配置键 {@code converter.key.className}（或
 * {@code converter.key.class.name}）指向本类全限定名，ConverterProxyPlugin 启动时实例化为
 * KeyConverter；请求侧经 Converters.convertRequest 挂钩、回复/回推侧经 Converters.convertReply
 * 与 PubSubUtils.checkKeyConverter（订阅推送事件无 Command 实体的回推路径）挂钩。上游多租户
 * converter 的 {@code bid.bgroup.key.converter.disable} 配置键本类不读——spec §6.3 明令该键
 * 在 proxy-a 配置中禁止出现，converter 侧根本没有 disable 通道。
 *
 * <p>线程安全：无共享可变状态，可多连接并发调用。
 */
public class ChannelOnlyKeyConverter implements KeyConverter {

    /**
     * channel 族命令清单（spec §6.3：普通 PUBLISH/SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE 双向改写；
     * UNSUBSCRIBE/PUNSUBSCRIBE/SUNSUBSCRIBE 是订阅退出的对称方向，必须同样改写否则退订不到
     * 已加前缀的订阅）。PUBSUB/EVAL 系刻意不在清单里（定案 48/49）。
     */
    private static final Set<RedisCommand> CHANNEL_FAMILY = EnumSet.of(
            RedisCommand.SUBSCRIBE, RedisCommand.PSUBSCRIBE,
            RedisCommand.UNSUBSCRIBE, RedisCommand.PUNSUBSCRIBE,
            RedisCommand.SSUBSCRIBE, RedisCommand.SUNSUBSCRIBE,
            RedisCommand.PUBLISH, RedisCommand.SPUBLISH);

    @Override
    public byte[] convert(CommandContext commandContext, RedisCommand redisCommand, byte[] originalKey) {
        if (!CHANNEL_FAMILY.contains(redisCommand)) {
            //族外命令（含 GET 等普通 key 命令、EVAL 系、PUBSUB 查询）：原实例返回，逐字节不变
            return originalKey;
        }
        byte[] prefix = ScriptRewriter.slotPrefix(commandContext.getBid(), commandContext.getBgroup());
        if (prefix == null) {
            //无身份/身份不完整：原样透传（后端 ACL 对无前缀 channel fail-closed 自然拒绝）
            return originalKey;
        }
        byte[] converted = new byte[prefix.length + originalKey.length];
        System.arraycopy(prefix, 0, converted, 0, prefix.length);
        System.arraycopy(originalKey, 0, converted, prefix.length, originalKey.length);
        return converted;
    }

    @Override
    public byte[] reverseConvert(CommandContext commandContext, RedisCommand redisCommand, byte[] convertedKey) {
        if (!CHANNEL_FAMILY.contains(redisCommand)) {
            return convertedKey;
        }
        byte[] prefix = ScriptRewriter.slotPrefix(commandContext.getBid(), commandContext.getBgroup());
        if (prefix == null) {
            return convertedKey;
        }
        //只剥自己身份的前缀（字节序精确比较）；长度必须严格大于前缀（剥完不为空名），
        //其余（别的 slot 前缀/无前缀/恰好等于前缀）一律原实例返回——0.4b stripPrefix 同款语义
        if (convertedKey.length > prefix.length) {
            boolean matches = true;
            for (int i = 0; i < prefix.length; i++) {
                if (convertedKey[i] != prefix[i]) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                byte[] original = new byte[convertedKey.length - prefix.length];
                System.arraycopy(convertedKey, prefix.length, original, 0, original.length);
                return original;
            }
        }
        return convertedKey;
    }
}
