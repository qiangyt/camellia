package com.netease.nim.camellia.redis.proxy.command;

import com.netease.nim.camellia.redis.proxy.conf.ServerConf;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.netty.ChannelType;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPlugin;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPluginResponse;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyReply;
import com.netease.nim.camellia.redis.proxy.plugin.converter.ConverterConfig;
import com.netease.nim.camellia.redis.proxy.plugin.converter.Converters;
import com.netease.nim.camellia.redis.proxy.plugin.converter.KeyConverter;
import com.netease.nim.camellia.redis.proxy.reply.BulkReply;
import com.netease.nim.camellia.redis.proxy.reply.ErrorReply;
import com.netease.nim.camellia.redis.proxy.reply.MultiBulkReply;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.reply.StatusReply;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

/**
 * EXEC 全量事务元数据测试（plan Task 0.4 Step 5，spec 定案 28/31 与 §11）。
 *
 * <p>走<b>真实回复链路</b>（{@link CommandTask#replyCompleted} → {@link TransactionUtils} →
 * {@link ChannelInfo} 事务记录 → 注册的逐项转换器 → {@link Converters}），只有回复插件壳
 * {@link StubReplyPlugin} 是 ConverterProxyPlugin 的等价替身（同样在 executeReply 里调
 * Converters.convertReply）。converter 用固定 {@code p1|} 前缀的 ns 形态测试替身
 * （spec 定案 31 的消费形态就是 ns 全量 converter；channel-only 形态下 EXEC 逐项转换天然
 * 无操作，边界由 SortGeoRewriteTest 钉）。
 *
 * <p>覆盖：MULTI→GET/SET/KEYS/SCAN/SORT/XREADGROUP→EXEC 的回复顺序与逻辑 key 断言（深拷贝
 * 隔离、回复项逐项剥前缀、value 原样保序）；虚拟占位（事务内 SELECT）EXEC 原位合成 OK；
 * DISCARD 清理；子命令 ErrorReply/null 保序；EXEC 错误回包/回复计数不匹配的清理与 fail-loud；
 * pipeline 场景（QUEUED 回复晚于事务标志翻转仍记录）；非事务路径 XREADGROUP 响应剥 stream 名。
 *
 * <p>全部纯 JVM 单测，不需要 Redis。
 */
public class ExecTransformTest {

    private static Field queueFactoryField;
    private static Object previousQueueFactory;

    @BeforeClass
    public static void initFixture() throws Exception {
        //CommandTaskQueue 构造时读 ServerConf.getQueueFactory()——与 CommandsRouterTest 同款反射装配
        queueFactoryField = ServerConf.class.getDeclaredField("queueFactory");
        queueFactoryField.setAccessible(true);
        previousQueueFactory = queueFactoryField.get(null);
        queueFactoryField.set(null, new DefaultQueueFactory());
        //ConverterProxyPlugin.init 在生产装配里注册 EXEC 逐项转换器——测试里直接注册等价实现
        TransactionUtils.registerReplyItemTransformer(
                (recordedCommand, itemReply) -> converters().convertReply(recordedCommand, itemReply));
    }

    @AfterClass
    public static void restoreFixture() throws Exception {
        TransactionUtils.registerReplyItemTransformer(null);
        queueFactoryField.set(null, previousQueueFactory);
    }

    // ==================================================================================
    // fixture
    // ==================================================================================

    /** ns 形态测试替身：所有命令的 key 一律加 {@code p1|} 前缀 / 剥 {@code p1|} 前缀。 */
    private static class PrefixKeyConverter implements KeyConverter {
        private static final byte[] PREFIX = "p1|".getBytes(StandardCharsets.UTF_8);

        @Override
        public byte[] convert(CommandContext commandContext, RedisCommand redisCommand, byte[] originalKey) {
            byte[] converted = new byte[PREFIX.length + originalKey.length];
            System.arraycopy(PREFIX, 0, converted, 0, PREFIX.length);
            System.arraycopy(originalKey, 0, converted, PREFIX.length, originalKey.length);
            return converted;
        }

        @Override
        public byte[] reverseConvert(CommandContext commandContext, RedisCommand redisCommand, byte[] convertedKey) {
            if (convertedKey.length <= PREFIX.length) {
                return convertedKey;
            }
            for (int i = 0; i < PREFIX.length; i++) {
                if (convertedKey[i] != PREFIX[i]) {
                    return convertedKey;
                }
            }
            byte[] original = new byte[convertedKey.length - PREFIX.length];
            System.arraycopy(convertedKey, PREFIX.length, original, 0, original.length);
            return original;
        }
    }

    /** ConverterProxyPlugin 的等价回复壳：把回复交给 Converters.convertReply。 */
    private static class StubReplyPlugin implements ProxyPlugin {
        @Override
        public ProxyPluginResponse executeReply(ProxyReply reply) {
            if (reply.isFromPlugin()) {
                return ProxyPluginResponse.SUCCESS;
            }
            Command command = reply.getCommand();
            if (command != null) {
                converters().convertReply(command, reply.getReply());
            }
            return ProxyPluginResponse.SUCCESS;
        }
    }

    private static Converters converters() {
        ConverterConfig config = new ConverterConfig();
        config.setKeyConverter(new PrefixKeyConverter());
        return new Converters(config);
    }

    private static final List<ProxyPlugin> PLUGINS = Collections.singletonList(new StubReplyPlugin());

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

    private static ChannelInfo channelInfo() {
        //无参 ChannelInfo 的 commandTaskQueue 是 null，走 init(ctx, type) 才有任务队列
        //（netty 4.2 的 EmbeddedChannel 用自定义 handler 的 context 拿 ChannelHandlerContext，
        //与 EvalGateRouteTest 同款）
        ChannelInboundHandlerAdapter handler = new ChannelInboundHandlerAdapter();
        EmbeddedChannel embedded = new EmbeddedChannel(handler);
        ChannelHandlerContext ctx = embedded.pipeline().context(handler);
        ChannelInfo channelInfo = ChannelInfo.init(ctx, ChannelType.tcp);
        channelInfo.setBid(1L);
        channelInfo.setBgroup("slot-a");
        return channelInfo;
    }

    /** 模拟上游回 QUEUED：走真实 CommandTask.replyCompleted（记录发生在插件处理之前）。 */
    private static void queued(Command command) {
        CommandTask task = new CommandTask(command.getChannelInfo().getCommandTaskQueue(), command, PLUGINS);
        task.replyCompleted(new StatusReply("QUEUED"), false);
    }

    /** 模拟上游回 EXEC 的回复数组：走真实 replyCompleted，返回客户端最终看到的回复。 */
    private static Reply exec(ChannelInfo channelInfo, MultiBulkReply execReply) {
        Command execCommand = cmd("EXEC");
        execCommand.setChannelInfo(channelInfo);
        CommandTask task = new CommandTask(channelInfo.getCommandTaskQueue(), execCommand, PLUGINS);
        task.replyCompleted(execReply, false);
        return task.getReply();
    }

    private static void multi(ChannelInfo channelInfo) {
        Command multiCommand = cmd("MULTI");
        multiCommand.setChannelInfo(channelInfo);
        CommandTask task = new CommandTask(channelInfo.getCommandTaskQueue(), multiCommand, PLUGINS);
        task.replyCompleted(StatusReply.OK, false);
    }

    private static void discard(ChannelInfo channelInfo) {
        Command discardCommand = cmd("DISCARD");
        discardCommand.setChannelInfo(channelInfo);
        CommandTask task = new CommandTask(channelInfo.getCommandTaskQueue(), discardCommand, PLUGINS);
        task.replyCompleted(StatusReply.OK, false);
    }

    private static Command converted(ChannelInfo channelInfo, String... args) {
        //模拟命令经请求侧插件的物理形态：request 侧真实转换后挂上 channelInfo
        Command command = cmd(args);
        command.setChannelInfo(channelInfo);
        converters().convertRequest(command);
        return command;
    }

    // ==================================================================================
    // 核心场景：MULTI→GET/SET/KEYS/SCAN/SORT/XREADGROUP→EXEC 响应顺序与逻辑 key
    // ==================================================================================

    @Test
    public void exec_repliesInOrderWithLogicalKeys() {
        ChannelInfo channelInfo = channelInfo();
        multi(channelInfo);

        Command get = converted(channelInfo, "GET", "logical:foo");
        Command set = converted(channelInfo, "SET", "logical:bar", "v");
        Command keys = converted(channelInfo, "KEYS", "logical:*");
        Command scan = converted(channelInfo, "SCAN", "0", "MATCH", "logical:*");
        Command sort = converted(channelInfo, "SORT", "logical:list", "ALPHA");
        Command xreadGroup = converted(channelInfo, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "logical:s1", ">");

        queued(get);
        queued(set);
        queued(keys);
        queued(scan);
        queued(sort);
        queued(xreadGroup);

        Assert.assertEquals(6, channelInfo.getTransactionRecordSize());
        //深拷贝隔离：GET 的原始命令参数已被回复链路反向剥回逻辑值，记录里必须还是发送形态（物理值）
        Assert.assertEquals("logical:foo", str(get.getObjects()[1]));
        Assert.assertEquals("p1|logical:foo", str(channelInfo.getTransactionRecordSnapshot().get(0).getCommand().getObjects()[1]));

        BulkReply getValue = new BulkReply(bytes("value-foo"));
        MultiBulkReply keysReply = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("p1|k1")), new BulkReply(bytes("p1|k2"))});
        MultiBulkReply scanReply = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("17")),
                new MultiBulkReply(new Reply[]{new BulkReply(bytes("p1|k1"))})});
        MultiBulkReply sortReply = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("a")), new BulkReply(bytes("b"))});
        MultiBulkReply entryReply = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("1-1")), new BulkReply(bytes("field-v"))});
        //XREAD/XREADGROUP 回复形态：外层数组每个元素是一个 stream 的二元组 [streamName, entries]
        MultiBulkReply streamReply = new MultiBulkReply(new Reply[]{new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("p1|logical:s1")), entryReply})});
        Reply[] items = new Reply[]{
                getValue,          //GET：value 不经 key 转换
                StatusReply.OK,    //SET
                keysReply,         //KEYS：剥前缀
                scanReply,         //SCAN：游标不动、key 剥前缀
                sortReply,         //SORT：成员是 value，不动
                streamReply,       //XREADGROUP：剥 stream 名
        };
        Reply clientReply = exec(channelInfo, new MultiBulkReply(items));

        Assert.assertTrue(clientReply instanceof MultiBulkReply);
        //回复数 = 命令数，顺序与客户端命令序一致
        Reply[] replies = ((MultiBulkReply) clientReply).getReplies();
        Assert.assertEquals(6, replies.length);

        Assert.assertSame(getValue, replies[0]);
        Assert.assertEquals("value-foo", str(((BulkReply) replies[0]).getRaw()));

        Assert.assertSame(StatusReply.OK, replies[1]);

        Reply[] keyReplies = ((MultiBulkReply) replies[2]).getReplies();
        Assert.assertEquals("k1", str(((BulkReply) keyReplies[0]).getRaw()));
        Assert.assertEquals("k2", str(((BulkReply) keyReplies[1]).getRaw()));

        Reply[] scanReplies = ((MultiBulkReply) replies[3]).getReplies();
        Assert.assertEquals("17", str(((BulkReply) scanReplies[0]).getRaw()));
        Reply[] scanKeys = ((MultiBulkReply) scanReplies[1]).getReplies();
        Assert.assertEquals("k1", str(((BulkReply) scanKeys[0]).getRaw()));

        Reply[] sortReplies = ((MultiBulkReply) replies[4]).getReplies();
        Assert.assertEquals("a", str(((BulkReply) sortReplies[0]).getRaw()));
        Assert.assertEquals("b", str(((BulkReply) sortReplies[1]).getRaw()));

        Reply[] streamReplies = ((MultiBulkReply) replies[5]).getReplies();
        Reply[] streamPair = ((MultiBulkReply) streamReplies[0]).getReplies();
        Assert.assertEquals("logical:s1", str(((BulkReply) streamPair[0]).getRaw()));
        Reply[] entries = ((MultiBulkReply) streamPair[1]).getReplies();
        Assert.assertEquals("1-1", str(((BulkReply) entries[0]).getRaw()));
        Assert.assertEquals("field-v", str(((BulkReply) entries[1]).getRaw()));

        //EXEC 处理完清空记录
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());

        //原始命令参数回复侧剥回逻辑值（round-trip）
        Assert.assertEquals("logical:foo", str(get.getObjects()[1]));
        Assert.assertEquals("logical:bar", str(set.getObjects()[1]));
        Assert.assertEquals("logical:*", str(keys.getObjects()[1]));
        Assert.assertEquals("logical:*", str(scan.getObjects()[3]));
        Assert.assertEquals("logical:list", str(sort.getObjects()[1]));
        Assert.assertEquals("logical:s1", str(xreadGroup.getObjects()[5]));
    }

    // ==================================================================================
    // 虚拟占位（事务内 SELECT）：EXEC 对应位置合成 OK（spec 定案 28 基础设施）
    // ==================================================================================

    @Test
    public void exec_virtualEntrySynthesizesOkInPlace() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        Command set = converted(channelInfo, "SET", "logical:bar", "v");

        queued(get);
        //虚拟占位：本地拦截命令（典型：事务内 SELECT）没发上游——占一个回复位
        channelInfo.recordVirtualTransactionCommand();
        queued(set);

        Assert.assertEquals(3, channelInfo.getTransactionRecordSize());
        Assert.assertTrue(channelInfo.getTransactionRecordSnapshot().get(1).isVirtual());
        Assert.assertFalse(channelInfo.getTransactionRecordSnapshot().get(0).isVirtual());

        BulkReply getValue = new BulkReply(bytes("value-foo"));
        //上游只回 2 个（GET/SET），客户端发了 3 条——中间补 +OK
        Reply clientReply = exec(channelInfo, new MultiBulkReply(new Reply[]{getValue, StatusReply.OK}));

        Reply[] replies = ((MultiBulkReply) clientReply).getReplies();
        Assert.assertEquals(3, replies.length);
        Assert.assertSame(getValue, replies[0]);
        Assert.assertTrue(replies[1] instanceof StatusReply);
        Assert.assertEquals("OK", ((StatusReply) replies[1]).getStatus());
        Assert.assertTrue(replies[2] instanceof StatusReply);
        Assert.assertEquals("OK", ((StatusReply) replies[2]).getStatus());
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // DISCARD 清理
    // ==================================================================================

    @Test
    public void discard_clearsRecordAndLaterExecUntouched() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        Command keys = converted(channelInfo, "KEYS", "logical:*");
        queued(get);
        queued(keys);
        Assert.assertEquals(2, channelInfo.getTransactionRecordSize());

        discard(channelInfo);
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());

        //DISCARD 后的 EXEC：无记录即无配对，回复原样（key 不剥前缀）且不重建数组
        BulkReply rawItem = new BulkReply(bytes("p1|k1"));
        MultiBulkReply execReply = new MultiBulkReply(new Reply[]{rawItem});
        Reply clientReply = exec(channelInfo, execReply);
        Assert.assertSame(execReply, clientReply);
        Assert.assertEquals("p1|k1", str(((BulkReply) ((MultiBulkReply) clientReply).getReplies()[0]).getRaw()));
    }

    // ==================================================================================
    // 子命令错误 / null 保序
    // ==================================================================================

    @Test
    public void exec_errorAndNullItemsKeepOrder() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        Command keys = converted(channelInfo, "KEYS", "logical:*");
        queued(get);
        queued(keys);

        ErrorReply errorItem = new ErrorReply("ERR unknown subcommand or wrong arity");
        Reply[] items = new Reply[]{errorItem, null};
        MultiBulkReply execReply = new MultiBulkReply(items);
        Reply clientReply = exec(channelInfo, execReply);

        //无虚拟占位：原回复对象原样返回，ErrorReply 与 null 都保序原位，不抛不换
        Assert.assertSame(execReply, clientReply);
        Assert.assertSame(items, ((MultiBulkReply) clientReply).getReplies());
        Assert.assertSame(errorItem, ((MultiBulkReply) clientReply).getReplies()[0]);
        Assert.assertNull(((MultiBulkReply) clientReply).getReplies()[1]);
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // pipeline 场景：QUEUED 回复晚于事务标志翻转（EXEC 已发出）仍记录
    // ==================================================================================

    @Test
    public void queuedRecordedEvenAfterTransactionFlagCleared() {
        ChannelInfo channelInfo = channelInfo();
        channelInfo.setInTransaction(true);
        Command keys1 = converted(channelInfo, "KEYS", "a:*");
        Command keys2 = converted(channelInfo, "KEYS", "b:*");

        queued(keys1);
        //pipeline：客户端把 EXEC 一起发出（上游 client 发送时已翻转事务标志），
        //第二条 QUEUED 回复才到——记录不能依赖 isInTransaction 标志
        channelInfo.setInTransaction(false);
        queued(keys2);

        Assert.assertEquals(2, channelInfo.getTransactionRecordSize());

        Reply[] items = new Reply[]{
                new MultiBulkReply(new Reply[]{new BulkReply(bytes("p1|x"))}),
                new MultiBulkReply(new Reply[]{new BulkReply(bytes("p1|y"))}),
        };
        Reply clientReply = exec(channelInfo, new MultiBulkReply(items));
        Reply[] replies = ((MultiBulkReply) clientReply).getReplies();
        Assert.assertEquals("x", str(((BulkReply) ((MultiBulkReply) replies[0]).getReplies()[0]).getRaw()));
        Assert.assertEquals("y", str(((BulkReply) ((MultiBulkReply) replies[1]).getReplies()[0]).getRaw()));
    }

    // ==================================================================================
    // EXEC 错误回包：记录清理 + 回复原样
    // ==================================================================================

    @Test
    public void exec_errorReplyClearsRecord() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        queued(get);
        Assert.assertEquals(1, channelInfo.getTransactionRecordSize());

        Command execCommand = cmd("EXEC");
        execCommand.setChannelInfo(channelInfo);
        ErrorReply abort = new ErrorReply("EXECABORT Transaction discarded because of: bad command");
        CommandTask task = new CommandTask(channelInfo.getCommandTaskQueue(), execCommand, PLUGINS);
        task.replyCompleted(abort, false);
        Assert.assertSame(abort, task.getReply());
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // EXEC 回复计数不匹配：fail-loud 原样返回（不伪造配对）
    // ==================================================================================

    @Test
    public void exec_replyCountMismatch_returnsOriginalReply() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        Command set = converted(channelInfo, "SET", "logical:bar", "v");
        queued(get);
        queued(set);

        MultiBulkReply execReply = new MultiBulkReply(new Reply[]{StatusReply.OK});
        Reply clientReply = exec(channelInfo, execReply);
        //记录 2 条真实命令但上游只回 1 项——配对失真，原样返回不重整
        Assert.assertSame(execReply, clientReply);
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // MULTI 回复重置记录（新事务干净起点）
    // ==================================================================================

    @Test
    public void multi_replyResetsRecord() {
        ChannelInfo channelInfo = channelInfo();
        Command get = converted(channelInfo, "GET", "logical:foo");
        queued(get);
        Assert.assertEquals(1, channelInfo.getTransactionRecordSize());

        multi(channelInfo);
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // 嵌套 MULTI（终审 Important-4）：ErrorReply 不清记录，EXEC 配对/逐项转换不受影响
    // ==================================================================================

    @Test
    public void nestedMultiError_keepsRecord_execRepliesStillCorrect() {
        ChannelInfo channelInfo = channelInfo();
        multi(channelInfo);

        //MULTI → KEYS → 嵌套 MULTI(错) → GET → EXEC：真实回复链路（replyCompleted）
        Command keys = converted(channelInfo, "KEYS", "logical:*");
        Command get = converted(channelInfo, "GET", "logical:foo");
        queued(keys);
        //嵌套 MULTI：上游回 ErrorReply（Redis 报 MULTI calls can not be nested）
        Command nestedMulti = cmd("MULTI");
        nestedMulti.setChannelInfo(channelInfo);
        CommandTask nestedTask = new CommandTask(channelInfo.getCommandTaskQueue(), nestedMulti, PLUGINS);
        ErrorReply nestedError = new ErrorReply("ERR MULTI calls can not be nested");
        nestedTask.replyCompleted(nestedError, false);
        Assert.assertSame("嵌套 MULTI 的错误回复原样透传", nestedError, nestedTask.getReply());
        //记录未被清：仍是 1 条（KEYS），后续 QUEUED 继续追加
        Assert.assertEquals("嵌套 MULTI 不得清空事务记录", 1, channelInfo.getTransactionRecordSize());
        queued(get);
        Assert.assertEquals(2, channelInfo.getTransactionRecordSize());

        //EXEC：回复数 = 2（KEYS/GET），KEYS 项剥前缀、GET 项 value 原样——配对与逐项转换都正确
        MultiBulkReply keysReply = new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("p1|k1")), new BulkReply(bytes("p1|k2"))});
        BulkReply getValue = new BulkReply(bytes("value-foo"));
        Reply clientReply = exec(channelInfo, new MultiBulkReply(new Reply[]{keysReply, getValue}));

        Reply[] replies = ((MultiBulkReply) clientReply).getReplies();
        Assert.assertEquals("EXEC 回复数必须等于事务内命令数（嵌套 MULTI 不占位）", 2, replies.length);
        Reply[] keyReplies = ((MultiBulkReply) replies[0]).getReplies();
        Assert.assertEquals("k1", str(((BulkReply) keyReplies[0]).getRaw()));
        Assert.assertEquals("k2", str(((BulkReply) keyReplies[1]).getRaw()));
        Assert.assertEquals("value-foo", str(((BulkReply) replies[1]).getRaw()));
        Assert.assertEquals(0, channelInfo.getTransactionRecordSize());
    }

    // ==================================================================================
    // 非事务路径：XREAD/XREADGROUP 响应剥 stream 名（含 NIL 回复不炸）
    // ==================================================================================

    @Test
    public void xreadgroup_replyStripsStreamNameStandalone() {
        ChannelInfo channelInfo = channelInfo();
        Command xreadGroup = converted(channelInfo, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "logical:s1", ">");
        Reply[] items = new Reply[]{new MultiBulkReply(new Reply[]{
                new BulkReply(bytes("p1|logical:s1")),
                new MultiBulkReply(new Reply[]{new BulkReply(bytes("1-1"))})})};
        converters().convertReply(xreadGroup, new MultiBulkReply(items));
        Reply[] replies = ((MultiBulkReply) items[0]).getReplies();
        Assert.assertEquals("logical:s1", str(((BulkReply) replies[0]).getRaw()));
    }

    @Test
    public void xread_replyNilMultiBulk_noNpe() {
        ChannelInfo channelInfo = channelInfo();
        Command xread = converted(channelInfo, "XREAD", "STREAMS", "logical:s1", "$");
        converters().convertReply(xread, MultiBulkReply.NIL_REPLY);
        //NIL（replies=null）不抛异常即可
    }
}
