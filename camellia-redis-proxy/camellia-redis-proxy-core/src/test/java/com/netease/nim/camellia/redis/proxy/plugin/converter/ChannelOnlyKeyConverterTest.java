package com.netease.nim.camellia.redis.proxy.plugin.converter;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.command.CommandContext;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.reply.BulkReply;
import com.netease.nim.camellia.redis.proxy.reply.IntegerReply;
import com.netease.nim.camellia.redis.proxy.reply.MultiBulkReply;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.upstream.utils.PubSubUtils;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * ChannelOnlyKeyConverter 全场景测试（plan Task 0.4 Step 4，spec 定案 26/48/49 与 §6.3）。
 *
 * <p>覆盖：channel 族（SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE/SSUBSCRIBE/SUNSUBSCRIBE/
 * PUBLISH/SPUBLISH）请求侧加 {@code 1|<slotId>|} 前缀、响应/回推侧剥自己前缀（含经上游真实钩子
 * {@link PubSubUtils#checkKeyConverter} 的 message/smessage/pmessage/退订确认回推原位剥前缀）；
 * 族外命令 GET 逐字节不变（assertSame 纪律：不复制不换数组实例）；无身份/身份不完整原样透传
 * （spec §6.3：后端 ACL 对无前缀 channel fail-closed 自然拒绝）；跨 slot 前缀不剥（0.4b
 * stripPrefix 同款语义）；EVAL 系不碰（定案 49：converter 不识别 EVAL 内 KEYS[2] 是 channel）；
 * PUBSUB 管理查询原样透传（定案 48：后端 {@code -pubsub} 承担拒绝）；经上游 {@link Converters}
 * 框架挂载点的请求/回复双向行为（PUBLISH 前缀往返、GET 全程同实例）。
 *
 * <p>全部纯 JVM 单测，不需要 Redis。
 */
public class ChannelOnlyKeyConverterTest {

    private final ChannelOnlyKeyConverter converter = new ChannelOnlyKeyConverter();

    // ==================================================================================
    // fixture
    // ==================================================================================

    private static CommandContext ctx(Long bid, String bgroup) {
        return new CommandContext(bid, bgroup, null);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String str(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    private static Command cmd(String... args) {
        byte[][] objects = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            objects[i] = bytes(args[i]);
        }
        return new Command(objects);
    }

    private static ChannelInfo channelInfo(Long bid, String bgroup) {
        ChannelInfo channelInfo = new ChannelInfo();
        channelInfo.setBid(bid);
        channelInfo.setBgroup(bgroup);
        return channelInfo;
    }

    // 只挂 keyConverter 的 Converters（其余 value converter 全 null，贴近 proxy-a 装配形态）
    private static Converters converters(KeyConverter keyConverter) {
        ConverterConfig config = new ConverterConfig();
        config.setKeyConverter(keyConverter);
        return new Converters(config);
    }

    // ==================================================================================
    // channel 族请求侧：加前缀 1|<slotId>|
    // ==================================================================================

    @Test
    public void publish_addsSlotPrefix() {
        byte[] channel = bytes("redisson_lock_channel");
        byte[] converted = converter.convert(ctx(1L, "slot-a"), RedisCommand.PUBLISH, channel);
        Assert.assertEquals("1|slot-a|redisson_lock_channel", str(converted));
    }

    @Test
    public void subscribeFamily_addsSlotPrefix_onEveryChannel() {
        //SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE：全部 channel 参数逐个加前缀
        //（框架 Converters.keyConvert 对这四类从下标 1 起逐参数调 convert）
        for (RedisCommand command : new RedisCommand[]{
                RedisCommand.SUBSCRIBE, RedisCommand.PSUBSCRIBE,
                RedisCommand.UNSUBSCRIBE, RedisCommand.PUNSUBSCRIBE}) {
            byte[] c1 = bytes("chan.one");
            byte[] c2 = bytes("Lock-*");
            Assert.assertEquals(command + " 第一个 channel 加前缀", "1|slot-a|chan.one",
                    str(converter.convert(ctx(1L, "slot-a"), command, c1)));
            Assert.assertEquals(command + " 第二个 channel/pattern 加前缀", "1|slot-a|Lock-*",
                    str(converter.convert(ctx(1L, "slot-a"), command, c2)));
        }
    }

    @Test
    public void shardedFamily_addsSlotPrefix() {
        //SSUBSCRIBE/SUNSUBSCRIBE/SPUBLISH：sharded 族同款双向前缀（spec §6.3 列入 channel 族）
        byte[] channel = bytes("shard-chan");
        Assert.assertEquals("1|slot-a|shard-chan",
                str(converter.convert(ctx(1L, "slot-a"), RedisCommand.SSUBSCRIBE, channel)));
        Assert.assertEquals("1|slot-a|shard-chan",
                str(converter.convert(ctx(1L, "slot-a"), RedisCommand.SUNSUBSCRIBE, channel)));
        Assert.assertEquals("1|slot-a|shard-chan",
                str(converter.convert(ctx(1L, "slot-a"), RedisCommand.SPUBLISH, channel)));
    }

    // ==================================================================================
    // 响应/回推侧：剥自己的前缀
    // ==================================================================================

    @Test
    public void reverseConvert_stripsOwnPrefix() {
        Assert.assertEquals("chan.one",
                str(converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.SUBSCRIBE, bytes("1|slot-a|chan.one"))));
        Assert.assertEquals("shard-chan",
                str(converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.SPUBLISH, bytes("1|slot-a|shard-chan"))));
    }

    @Test
    public void messagePushBack_stripsPrefix_viaUpstreamHook() {
        //后端向订阅者 push 的 message 事件没有 Command 实体，走 ConverterProxyPlugin →
        //PubSubUtils.checkKeyConverter → reverseConvert（controller 裁定 3 复用的上游机制）。
        //事件形态 [message, channel, body]：channel 原位剥前缀，body 不动。
        ChannelOnlyKeyConverter c = converter;
        CommandContext ctx = ctx(1L, "slot-a");

        MultiBulkReply message = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("message")), new BulkReply(bytes("1|slot-a|chan.one")), new BulkReply(bytes("hello"))});
        PubSubUtils.checkKeyConverter(RedisCommand.SUBSCRIBE, ctx, c, message);
        Assert.assertEquals("message 事件的 channel 剥前缀", "chan.one",
                str(((BulkReply) message.getReplies()[1]).getRaw()));
        Assert.assertEquals("message 事件的 body 不动", "hello",
                str(((BulkReply) message.getReplies()[2]).getRaw()));

        //退订确认 [unsubscribe, channel, count]：同钩子剥前缀
        MultiBulkReply unsubscribe = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("unsubscribe")), new BulkReply(bytes("1|slot-a|chan.one")), new IntegerReply(0L)});
        PubSubUtils.checkKeyConverter(RedisCommand.UNSUBSCRIBE, ctx, c, unsubscribe);
        Assert.assertEquals("退订确认的 channel 剥前缀", "chan.one",
                str(((BulkReply) unsubscribe.getReplies()[1]).getRaw()));

        //smessage（sharded push-back，挂在 SSUBSCRIBE 连接上）
        MultiBulkReply smessage = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("smessage")), new BulkReply(bytes("1|slot-a|shard-chan")), new BulkReply(bytes("payload"))});
        PubSubUtils.checkKeyConverter(RedisCommand.SSUBSCRIBE, ctx, c, smessage);
        Assert.assertEquals("smessage 事件的 channel 剥前缀", "shard-chan",
                str(((BulkReply) smessage.getReplies()[1]).getRaw()));
    }

    @Test
    public void pmessagePushBack_stripsPrefixOnPatternAndChannel() {
        //pmessage 事件形态 [pmessage, pattern, channel, body]：pattern（PSUBSCRIBE 时加的前缀）
        //与 channel（PUBLISH 时加的前缀）都要剥
        MultiBulkReply pmessage = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("pmessage")),
                new BulkReply(bytes("1|slot-a|Lock-*")),
                new BulkReply(bytes("1|slot-a|chan.one")),
                new BulkReply(bytes("hello"))});
        PubSubUtils.checkKeyConverter(RedisCommand.PSUBSCRIBE, ctx(1L, "slot-a"), converter, pmessage);
        Assert.assertEquals("pmessage 的 pattern 剥前缀", "Lock-*",
                str(((BulkReply) pmessage.getReplies()[1]).getRaw()));
        Assert.assertEquals("pmessage 的 channel 剥前缀", "chan.one",
                str(((BulkReply) pmessage.getReplies()[2]).getRaw()));
    }

    @Test
    public void pushBack_crossSlotPrefix_notStripped() {
        //本连接（slot-a）只剥自己的前缀；别的 slot（slot-b）前缀的 channel 原样保留（0.4b stripPrefix 同款语义）
        byte[] raw = bytes("1|slot-b|chan.one");
        byte[] out = converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.SUBSCRIBE, raw);
        Assert.assertSame("跨 slot 前缀必须原数组原样返回", raw, out);
        Assert.assertEquals("1|slot-b|chan.one", str(out));

        //无前缀 channel（理论上不该出现，防御性原样保留）
        byte[] bare = bytes("chan.one");
        Assert.assertSame("无前缀 channel 原数组返回", bare,
                converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.SUBSCRIBE, bare));
    }

    @Test
    public void pushBack_channelExactlyPrefix_notStripped() {
        //channel 恰好等于前缀（剥完会是空 channel 名）不剥——长度必须严格大于前缀
        byte[] raw = bytes("1|slot-a|");
        Assert.assertSame("恰好等于前缀的原数组返回", raw,
                converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.SUBSCRIBE, raw));
    }

    // ==================================================================================
    // 族外命令：逐字节不变（assertSame 纪律：不复制、不换实例）
    // ==================================================================================

    @Test
    public void getKey_byteForByteUnchanged() {
        byte[] key = bytes("mykey");
        Assert.assertSame("GET 的 key 请求侧必须原实例返回", key,
                converter.convert(ctx(1L, "slot-a"), RedisCommand.GET, key));
        Assert.assertSame("GET 的 key 回复侧必须原实例返回", key,
                converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.GET, key));
        Assert.assertArrayEquals(bytes("mykey"), key);
    }

    @Test
    public void nonChannelCommand_originalInstanceReturned() {
        //族外代表性命令：SET（STRING）、HGET（HASH）、ZADD（ZSET）、KEYS/SCAN（无 key 型特殊命令）
        byte[] value = bytes("anything");
        for (RedisCommand command : new RedisCommand[]{
                RedisCommand.SET, RedisCommand.HGET, RedisCommand.ZADD, RedisCommand.KEYS, RedisCommand.SCAN}) {
            Assert.assertSame(command + " 族外命令请求侧原实例返回", value,
                    converter.convert(ctx(1L, "slot-a"), command, value));
            Assert.assertSame(command + " 族外命令回复侧原实例返回", value,
                    converter.reverseConvert(ctx(1L, "slot-a"), command, value));
        }
    }

    @Test
    public void evalFamily_untouched() {
        //定案 49：converter 不识别 EVAL 中 KEYS[2] 是 channel，pinned key 完全不改写；
        //EVAL/EVALSHA 走 0.4b 规则引擎，converter 两方向都不碰
        byte[] key = bytes("1|slot-a|mylock");
        for (RedisCommand command : new RedisCommand[]{
                RedisCommand.EVAL, RedisCommand.EVALSHA, RedisCommand.EVAL_RO, RedisCommand.EVALSHA_RO}) {
            Assert.assertSame(command + " 请求侧原实例返回", key,
                    converter.convert(ctx(1L, "slot-a"), command, key));
            Assert.assertSame(command + " 回复侧原实例返回", key,
                    converter.reverseConvert(ctx(1L, "slot-a"), command, key));
        }
    }

    @Test
    public void pubsubAdminQueries_passthrough() {
        //定案 48：PUBSUB 管理查询完全禁用，不在族清单里就是原样透传（后端 -pubsub 拒）
        byte[] channel = bytes("chan.one");
        Assert.assertSame("PUBSUB CHANNELS/NUMSUB 参数原实例返回", channel,
                converter.convert(ctx(1L, "slot-a"), RedisCommand.PUBSUB, channel));
        Assert.assertSame(channel,
                converter.reverseConvert(ctx(1L, "slot-a"), RedisCommand.PUBSUB, channel));
    }

    // ==================================================================================
    // 无身份/身份不完整：原样透传（spec §6.3：后端 ACL fail-closed 自然拒绝，代理不主动拒）
    // ==================================================================================

    @Test
    public void incompleteIdentity_passthrough() {
        byte[] channel = bytes("chan.one");
        byte[] prefixed = bytes("1|slot-a|chan.one");
        Long[] bids = new Long[]{null, 0L, -1L};
        String[] bgroups = new String[]{null, ""};
        for (Long bid : bids) {
            for (String bgroup : bgroups) {
                String caseDesc = "bid=" + bid + ", bgroup=" + bgroup;
                Assert.assertSame(caseDesc + " 请求侧原样透传", channel,
                        converter.convert(ctx(bid, bgroup), RedisCommand.PUBLISH, channel));
                Assert.assertSame(caseDesc + " 回复侧原样透传", prefixed,
                        converter.reverseConvert(ctx(bid, bgroup), RedisCommand.SUBSCRIBE, prefixed));
            }
        }
    }

    // ==================================================================================
    // 上游框架挂载点：Converters.convertRequest/convertReply 双向行为
    // ==================================================================================

    @Test
    public void framework_convertRequestAndReply_publishChannelRoundTrip() {
        Command command = cmd("PUBLISH", "chan.one", "msg");
        command.setChannelInfo(channelInfo(1L, "slot-a"));
        Converters converters = converters(converter);
        byte[] originalChannel = command.getObjects()[1];

        converters.convertRequest(command);
        Assert.assertEquals("请求侧 channel 加前缀", "1|slot-a|chan.one", str(command.getObjects()[1]));
        Assert.assertNotSame("请求侧换新数组", originalChannel, command.getObjects()[1]);

        //PUBLISH 的回复是 receiver 数（IntegerReply）；回复路径会把命令参数反向剥回原名
        converters.convertReply(command, new IntegerReply(0L));
        Assert.assertEquals("回复侧 channel 剥回原名", "chan.one", str(command.getObjects()[1]));
    }

    @Test
    public void framework_getKeyUntouchedThroughRequestAndReply() {
        byte[] originalKey = bytes("mykey");
        byte[] valueBytes = bytes("the-value");
        Command command = new Command(new byte[][]{bytes("GET"), originalKey});
        command.setChannelInfo(channelInfo(1L, "slot-a"));
        Converters converters = converters(converter);

        converters.convertRequest(command);
        Assert.assertSame("GET 请求侧 key 同实例", originalKey, command.getObjects()[1]);

        BulkReply valueReply = new BulkReply(valueBytes);
        converters.convertReply(command, valueReply);
        Assert.assertSame("GET 回复侧 key 同实例", originalKey, command.getObjects()[1]);
        Assert.assertSame("GET 的 value 回复不经 converter（原实例）", valueBytes, valueReply.getRaw());
    }

    @Test
    public void framework_subscribeMultiChannels_allPrefixedInPlace() {
        Command command = cmd("SUBSCRIBE", "chan.one", "chan.two");
        command.setChannelInfo(channelInfo(1L, "slot-a"));
        Converters converters = converters(converter);
        converters.convertRequest(command);
        Assert.assertEquals("1|slot-a|chan.one", str(command.getObjects()[1]));
        Assert.assertEquals("1|slot-a|chan.two", str(command.getObjects()[2]));
    }
}
