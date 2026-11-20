package com.netease.nim.camellia.redis.proxy.plugin;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.command.TransactionUtils;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.plugin.converter.DefaultMultiTenantNamespaceKeyConverter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * STORE 写变体在<b>真实插件顺序</b>下的可见性测试（终审 Important-5 方案 A）：
 * DefaultProxyPluginFactory 按 {@code proxy.plugin.list = readOnlyPlugin,converterPlugin} 装配——
 * readOnly 的 request order（Integer.MAX_VALUE - 15000）在 converter（Integer.MIN_VALUE）之前。
 *
 * <p>修复前：SORT 带 STORE 的写判定由 ns converter 改写 STORE 目标时置标记，converter 在链尾
 * 跑——readOnly 在链头只看枚举（SORT 是 READ）直接放过，STORE 写穿透只读门禁。修复后：写判定
 * 内建在 {@link Command#isWriteCommand()}（参数级解析，全链路可见），readOnly 在链头就能拒。
 *
 * <p>链执行复刻 CommandsRouter.route 的责任链形态（按 requestPlugins 顺序执行，首个不通过即断）。
 */
public class StoreWritePluginOrderTest {

    private Map<String, String> previousConf;

    @After
    public void restoreConf() throws Exception {
        //恢复 ProxyDynamicConf.conf 与 TransactionUtils 的全局注册，不污染同 JVM 其他测试
        setConf(previousConf);
        TransactionUtils.registerReplyItemTransformer(null);
    }

    @Test
    public void sortWithStore_rejectedByReadOnlyBeforeConverterRuns() throws Exception {
        previousConf = seedPluginListConf();
        List<ProxyPlugin> requestPlugins = buildRequestPlugins();

        //SORT 带 STORE：readOnly（链头）必须拒——错误串与 ReadOnlyProxyPlugin.FORBIDDEN 一致
        Command sortStore = command("SORT", "logical:list", "STORE", "logical:dst");
        ChainResult result = runRequestChain(requestPlugins, sortStore);
        Assert.assertFalse("SORT STORE 必须被 readOnly 拒", result.passed);
        Assert.assertEquals("ERR write command forbidden", result.blockingReply);

        //converter 没跑到：STORE 目标 key 保持逻辑值（未被 ns converter 加前缀）
        Assert.assertEquals("readOnly 拒在 converter 之前，目标 key 不得被改写",
                "logical:dst", str(sortStore.getObjects()[3]));
    }

    @Test
    public void sortWithoutStore_passesReadOnly_reachesConverter() throws Exception {
        previousConf = seedPluginListConf();
        List<ProxyPlugin> requestPlugins = buildRequestPlugins();

        //对照：不带 STORE 的 SORT 通过 readOnly，converter 正常改写源 key（证明链顺序与 converter 接线无损）
        Command sortPlain = command("SORT", "logical:list", "ALPHA");
        ChainResult result = runRequestChain(requestPlugins, sortPlain);
        Assert.assertTrue("不带 STORE 的 SORT 是读命令，必须放行", result.passed);
        Assert.assertEquals("converter 链尾照常改写源 key",
                "1|slot-a|logical:list", str(sortPlain.getObjects()[1]));
    }

    @Test
    public void geoRadiusStoreDist_rejectedByReadOnly() throws Exception {
        previousConf = seedPluginListConf();
        List<ProxyPlugin> requestPlugins = buildRequestPlugins();

        Command geoStoreDist = command("GEORADIUSBYMEMBER", "logical:key", "member", "10", "km", "STOREDIST", "logical:d");
        ChainResult result = runRequestChain(requestPlugins, geoStoreDist);
        Assert.assertFalse("GEORADIUSBYMEMBER STOREDIST 变体必须被 readOnly 拒", result.passed);
        Assert.assertEquals("ERR write command forbidden", result.blockingReply);
    }

    // ==================================================================================
    // 测试辅助
    // ==================================================================================

    //装配 readOnlyPlugin + converterPlugin（converter.key 用 ns 形态——改写可见）
    private static Map<String, String> seedPluginListConf() throws Exception {
        Map<String, String> original = ProxyDynamicConf.getAll();
        Map<String, String> conf = new HashMap<>(original);
        conf.put("proxy.plugin.list", "readOnlyPlugin,converterPlugin");
        conf.put("converter.key.className", DefaultMultiTenantNamespaceKeyConverter.class.getName());
        setConf(conf);
        return original;
    }

    private static List<ProxyPlugin> buildRequestPlugins() {
        DefaultProxyPluginFactory factory = new DefaultProxyPluginFactory();
        ProxyPluginInitResp resp = factory.initPlugins();
        List<ProxyPlugin> plugins = resp.getRequestPlugins();
        Assert.assertEquals("装配两个插件", 2, plugins.size());
        //真实顺序断言：readOnly 的 request order 必须在 converter 之前（链头先执行）
        int readOnlyOrder = plugins.get(0).order().request();
        int converterOrder = plugins.get(1).order().request();
        Assert.assertTrue("readOnly 必须排在 converter 之前（request order 更大者先执行）",
                readOnlyOrder > converterOrder);
        return plugins;
    }

    //复刻 CommandsRouter.route 的责任链：按序执行，首个不通过即断
    private static ChainResult runRequestChain(List<ProxyPlugin> plugins, Command command) {
        ChannelInfo channelInfo = new ChannelInfo();
        channelInfo.setBid(1L);
        channelInfo.setBgroup("slot-a");
        command.setChannelInfo(channelInfo);
        ProxyRequest request = new ProxyRequest(0, command, null);
        for (ProxyPlugin plugin : plugins) {
            ProxyPluginResponse response = plugin.executeRequest(request);
            if (!response.isPass()) {
                return new ChainResult(false, response.getReply() == null ? null : response.getReply().toString());
            }
        }
        return new ChainResult(true, null);
    }

    private static void setConf(Map<String, String> conf) throws Exception {
        Field field = ProxyDynamicConf.class.getDeclaredField("conf");
        field.setAccessible(true);
        field.set(null, conf);
    }

    private static Command command(String... args) {
        byte[][] objects = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            objects[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return new Command(objects);
    }

    private static String str(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static final class ChainResult {
        final boolean passed;
        final String blockingReply;

        ChainResult(boolean passed, String blockingReply) {
            this.passed = passed;
            this.blockingReply = blockingReply;
        }
    }
}
