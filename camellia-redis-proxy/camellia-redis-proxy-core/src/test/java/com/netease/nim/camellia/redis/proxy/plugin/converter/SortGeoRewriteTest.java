package com.netease.nim.camellia.redis.proxy.plugin.converter;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.command.CommandContext;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.reply.MultiBulkReply;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * SORT/GEO 参数改写测试（plan Task 0.4 Step 5，spec §11 ns 列与定案 26/49 边界）。
 *
 * <p>覆盖：SORT/SORT_RO 的 {@code BY nosort} 与 {@code GET #} 原样（assertSame 纪律，
 * 0.4c 同款——不改写就不换数组实例）；{@code pattern->field} 只改 {@code ->} 前 key pattern 段、
 * field 段逐字节不动；普通 pattern 整体转换；STORE 目标 key 转换（写判定自终审 Important-5 起
 * 内建于 {@link Command#isWriteCommand()} 的参数级解析——不再由 converter 置标记，与改写是否
 * 发生解耦）；不带 STORE 的 SORT 保持只读；SORT_RO 不处理 STORE（spec §11「_RO 无 STORE」）；
 * GEORADIUS/GEORADIUSBYMEMBER 的 STORE/STOREDIST 同款；GEO _RO 无 STORE；回复侧 round-trip
 * 还原逻辑参数；channel-only converter 形态下全部参数逐字节不变（定案 26 边界：改写逻辑走
 * converter 接口，channel-only 对 key 返回原值、天然无操作——但 STORE 写判定不再依赖改写发生，
 * 见 {@link com.netease.nim.camellia.redis.proxy.plugin.StoreWritePluginOrderTest}）；无 keyConverter
 * 时零改动（写判定同样内建生效）。
 *
 * <p>全部纯 JVM 单测，不需要 Redis。
 */
public class SortGeoRewriteTest {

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

    /** 用外部持有的参数数组构建命令——assertSame 需要「改写前原实例」的引用。 */
    private static Command cmdRef(byte[][] objects) {
        return new Command(objects);
    }

    private static ChannelInfo channelInfo() {
        ChannelInfo channelInfo = new ChannelInfo();
        channelInfo.setBid(1L);
        channelInfo.setBgroup("slot-a");
        return channelInfo;
    }

    /** 只挂 keyConverter 的 Converters（ns 形态，其余 value converter 全 null）。 */
    private static Converters nsConverters() {
        ConverterConfig config = new ConverterConfig();
        config.setKeyConverter(new PrefixKeyConverter());
        return new Converters(config);
    }

    /** 请求侧真实转换：与生产链路（ConverterProxyPlugin.executeRequest）一致。 */
    private static Command convertRequest(Converters converters, Command command) {
        command.setChannelInfo(channelInfo());
        converters.convertRequest(command);
        return command;
    }

    private static Command convertRequest(Converters converters, String... args) {
        return convertRequest(converters, cmd(args));
    }

    private static String arg(Command command, int i) {
        return str(command.getObjects()[i]);
    }

    // ==================================================================================
    // SORT 特殊参数：BY nosort / GET # 原样
    // ==================================================================================

    @Test
    public void sort_byNosort_keptAsIs() {
        Converters converters = nsConverters();
        byte[] nosort = bytes("nosort");
        Command command = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("logical:list"), bytes("BY"), nosort, bytes("ASC")}));

        Assert.assertEquals("p1|logical:list", arg(command, 1));
        //BY nosort 原样：同一实例、逐字节不变
        Assert.assertSame(nosort, command.getObjects()[3]);
        Assert.assertEquals("ASC", arg(command, 4));
        Assert.assertFalse(command.isWriteCommand());
    }

    @Test
    public void sort_byNosortUppercase_keptAsIs() {
        Converters converters = nsConverters();
        byte[] nosort = bytes("NOSORT");
        Command command = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("BY"), nosort}));
        Assert.assertSame(nosort, command.getObjects()[3]);
    }

    // ==================================================================================
    // 特殊值上下文（终审 Important-7）：BY 只跳 nosort、GET 只跳 #
    // ==================================================================================

    @Test
    public void sort_getNosort_treatedAsPattern() {
        //GET nosort：nosort 只在 BY 上下文是特殊值，GET 位置它是普通 pattern——当 pattern 改写
        Converters converters = nsConverters();
        byte[] nosort = bytes("nosort");
        Command command = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("GET"), nosort}));
        Assert.assertEquals("GET nosort 按普通 pattern 转换", "p1|nosort", arg(command, 3));
    }

    @Test
    public void sort_byHash_treatedAsPattern() {
        //BY #：# 只在 GET 上下文是特殊值，BY 位置它是普通 pattern（合法语法）——当 pattern 改写
        Converters converters = nsConverters();
        byte[] hash = bytes("#");
        Command command = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("BY"), hash}));
        Assert.assertEquals("BY # 按普通 pattern 转换", "p1|#", arg(command, 3));
        //对照：GET # 仍原样（上下文内特殊值）
        byte[] getHash = bytes("#");
        Command control = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("GET"), getHash}));
        Assert.assertSame("GET # 仍原实例返回", getHash, control.getObjects()[3]);
        //对照：BY nosort 仍原样
        byte[] byNosort = bytes("nosort");
        Command control2 = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("BY"), byNosort}));
        Assert.assertSame("BY nosort 仍原实例返回", byNosort, control2.getObjects()[3]);
    }

    @Test
    public void sort_getHash_keptAsIs() {
        Converters converters = nsConverters();
        byte[] hash = bytes("#");
        byte[] limit = bytes("LIMIT");
        byte[] offset = bytes("0");
        byte[] count = bytes("5");
        byte[] asc = bytes("ASC");
        byte[] alpha = bytes("ALPHA");
        Command command = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("logical:list"), bytes("BY"), bytes("weight_*"),
                bytes("GET"), hash, limit, offset, count, asc, alpha}));

        Assert.assertEquals("p1|logical:list", arg(command, 1));
        Assert.assertEquals("p1|weight_*", arg(command, 3));
        //GET # 原样：同一实例
        Assert.assertSame(hash, command.getObjects()[5]);
        Assert.assertSame(limit, command.getObjects()[6]);
        Assert.assertSame(offset, command.getObjects()[7]);
        Assert.assertSame(count, command.getObjects()[8]);
        Assert.assertSame(asc, command.getObjects()[9]);
        Assert.assertSame(alpha, command.getObjects()[10]);
        Assert.assertFalse(command.isWriteCommand());
    }

    // ==================================================================================
    // pattern->field：只改 -> 前 key pattern 段
    // ==================================================================================

    @Test
    public void sort_patternToField_rewritesPatternSegmentOnly() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "SORT", "k",
                "BY", "h_*->fullname", "GET", "o_*->name");

        //BY：前缀只加在 -> 前 key pattern 段，field 段逐字节不动
        Assert.assertEquals("p1|h_*->fullname", arg(command, 3));
        Assert.assertEquals("p1|h_*->", arg(command, 3).substring(0, 8));
        Assert.assertTrue(arg(command, 3).endsWith("->fullname"));
        //GET：同款
        Assert.assertEquals("p1|o_*->name", arg(command, 5));
        Assert.assertTrue(arg(command, 5).endsWith("->name"));
        Assert.assertFalse(command.isWriteCommand());
    }

    @Test
    public void sort_plainPattern_convertedWholly() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "SORT", "k", "BY", "w_*", "GET", "o_*");
        Assert.assertEquals("p1|w_*", arg(command, 3));
        Assert.assertEquals("p1|o_*", arg(command, 5));
    }

    // ==================================================================================
    // STORE 目标改写 + 读写标记修正
    // ==================================================================================

    @Test
    public void sort_store_rewritesTargetAndMarksWrite() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "SORT", "logical:list", "BY", "nosort", "STORE", "logical:dst");

        Assert.assertEquals("p1|logical:dst", arg(command, 5));
        //STORE 使命令从读变读写（spec §11；终审 Important-5 起写判定内建于 isWriteCommand 参数级解析）
        Assert.assertTrue(command.isWriteCommand());
    }

    @Test
    public void sort_withoutStore_staysRead() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "SORT", "k", "BY", "w_*");
        Assert.assertFalse(command.isWriteCommand());
    }

    @Test
    public void sort_ro_byGetRewritten_storeUntouched() {
        Converters converters = nsConverters();
        //SORT_RO 语法上无 STORE（spec §11「_RO 无 STORE」）；客户端误带 STORE 时目标不改写、
        //不置写标记，由上游按语法错误拒绝
        Command command = convertRequest(converters, "SORT_RO", "k", "BY", "w_*", "STORE", "dst");
        Assert.assertEquals("p1|k", arg(command, 1));
        Assert.assertEquals("p1|w_*", arg(command, 3));
        Assert.assertEquals("dst", arg(command, 5));
        Assert.assertFalse(command.isWriteCommand());
    }

    // ==================================================================================
    // GEORADIUS / GEORADIUSBYMEMBER：STORE/STOREDIST 同款
    // ==================================================================================

    @Test
    public void georadius_storeAndStoreDist_rewrittenAndMarked() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "GEORADIUS", "logical:key",
                "1", "1", "10", "m", "WITHDIST", "STORE", "logical:d1", "STOREDIST", "logical:d2");

        Assert.assertEquals("p1|logical:key", arg(command, 1));
        Assert.assertEquals("WITHDIST", arg(command, 6));
        Assert.assertEquals("p1|logical:d1", arg(command, 8));
        Assert.assertEquals("p1|logical:d2", arg(command, 10));
        Assert.assertTrue(command.isWriteCommand());
    }

    @Test
    public void georadius_byMember_storeDist_rewrittenAndMarked() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "GEORADIUSBYMEMBER", "logical:key",
                "member", "10", "km", "STOREDIST", "logical:d");
        Assert.assertEquals("p1|logical:key", arg(command, 1));
        Assert.assertEquals("p1|logical:d", arg(command, 6));
        Assert.assertTrue(command.isWriteCommand());
    }

    @Test
    public void georadius_withoutStore_staysRead() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "GEORADIUS", "k", "1", "1", "10", "m", "WITHCOORD");
        Assert.assertEquals("p1|k", arg(command, 1));
        Assert.assertFalse(command.isWriteCommand());
    }

    @Test
    public void georadius_ro_noStoreHandling() {
        Converters converters = nsConverters();
        Command command = convertRequest(converters, "GEORADIUS_RO", "k", "1", "1", "10", "m", "WITHDIST");
        Assert.assertEquals("p1|k", arg(command, 1));
        Assert.assertEquals("WITHDIST", arg(command, 6));
        Assert.assertFalse(command.isWriteCommand());
    }

    // ==================================================================================
    // 回复侧 round-trip：参数还原逻辑值
    // ==================================================================================

    @Test
    public void sortAndGeo_replySide_restoresLogicalArgs() {
        Converters converters = nsConverters();
        Command sort = convertRequest(converters, "SORT", "k", "BY", "h_*->f", "GET", "o_*->n", "STORE", "dst");
        Command geo = convertRequest(converters, "GEORADIUS", "k", "1", "1", "10", "m", "STORE", "d");

        //模拟回复：SORT/GEORADIUS 成员是 value，key 转换不碰成员内容
        converters.convertReply(sort, new MultiBulkReply(new Reply[0]));
        converters.convertReply(geo, new MultiBulkReply(new Reply[0]));

        Assert.assertEquals("k", arg(sort, 1));
        Assert.assertEquals("h_*->f", arg(sort, 3));
        Assert.assertEquals("o_*->n", arg(sort, 5));
        Assert.assertEquals("dst", arg(sort, 7));
        Assert.assertEquals("k", arg(geo, 1));
        Assert.assertEquals("d", arg(geo, 7));
    }

    // ==================================================================================
    // 边界：channel-only converter 形态（定案 26/49）——全部参数逐字节不变；
    // STORE 写判定自终审 Important-5 起内建于 isWriteCommand（与改写是否发生解耦，
    // STORE 变体真实写后端，按写路由/门禁更正确），真实插件顺序行为见 StoreWritePluginOrderTest
    // ==================================================================================

    @Test
    public void channelOnlyConverter_sortAndGeo_argsUntouched() {
        ConverterConfig config = new ConverterConfig();
        config.setKeyConverter(new ChannelOnlyKeyConverter());
        Converters converters = new Converters(config);

        byte[] key = bytes("k");
        byte[] byPattern = bytes("w_*");
        byte[] getPattern = bytes("o_*->n");
        byte[] dst = bytes("d");
        Command sort = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), key, bytes("BY"), byPattern, bytes("GET"), getPattern, bytes("STORE"), dst}));
        Assert.assertSame(key, sort.getObjects()[1]);
        Assert.assertSame(byPattern, sort.getObjects()[3]);
        Assert.assertSame(getPattern, sort.getObjects()[5]);
        Assert.assertSame(dst, sort.getObjects()[7]);
        //写判定不再依赖 converter 改写发生：STORE 变体恒判写（channel-only 形态同样按写路由）
        Assert.assertTrue(sort.isWriteCommand());

        byte[] geoKey = bytes("k");
        byte[] geoDst = bytes("d");
        Command geo = convertRequest(converters, cmdRef(new byte[][]{
                bytes("GEORADIUS"), geoKey, bytes("1"), bytes("1"), bytes("10"), bytes("m"), bytes("STORE"), geoDst}));
        Assert.assertSame(geoKey, geo.getObjects()[1]);
        Assert.assertSame(geoDst, geo.getObjects()[7]);
        Assert.assertTrue(geo.isWriteCommand());

        //不带 STORE 的对照：channel-only 下仍是读
        Command sortPlain = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), bytes("k"), bytes("ALPHA")}));
        Assert.assertFalse(sortPlain.isWriteCommand());
    }

    // ==================================================================================
    // 边界：无 keyConverter——零改动
    // ==================================================================================

    @Test
    public void noKeyConverter_argsUntouched() {
        Converters converters = new Converters(new ConverterConfig());
        byte[] key = bytes("k");
        byte[] pattern = bytes("w_*");
        byte[] dst = bytes("d");
        Command sort = convertRequest(converters, cmdRef(new byte[][]{
                bytes("SORT"), key, bytes("BY"), pattern, bytes("STORE"), dst}));
        Assert.assertSame(key, sort.getObjects()[1]);
        Assert.assertSame(pattern, sort.getObjects()[3]);
        Assert.assertSame(dst, sort.getObjects()[5]);
        //无 keyConverter 零改写，但 STORE 写判定内建于 isWriteCommand、与 converter 无关
        Assert.assertTrue(sort.isWriteCommand());
    }
}
