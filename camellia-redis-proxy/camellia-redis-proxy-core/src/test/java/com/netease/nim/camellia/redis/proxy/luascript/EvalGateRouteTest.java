package com.netease.nim.camellia.redis.proxy.luascript;

import com.netease.nim.camellia.redis.proxy.auth.AuthCommandProcessor;
import com.netease.nim.camellia.redis.proxy.auth.ClientIdentity;
import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.command.CommandInvokeConfig;
import com.netease.nim.camellia.redis.proxy.command.CommandsRouter;
import com.netease.nim.camellia.redis.proxy.command.DefaultQueueFactory;
import com.netease.nim.camellia.redis.proxy.conf.CamelliaServerProperties;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConfLoader;
import com.netease.nim.camellia.redis.proxy.conf.ServerConf;
import com.netease.nim.camellia.redis.proxy.plugin.converter.ChannelOnlyKeyConverter;
import com.netease.nim.camellia.redis.proxy.plugin.converter.DefaultMultiTenantNamespaceKeyConverter;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.netty.ChannelType;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPlugin;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPluginFactory;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPluginInitResp;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.reply.StatusReply;
import com.netease.nim.camellia.redis.proxy.route.RouteConfProvider;
import com.netease.nim.camellia.redis.proxy.upstream.IUpstreamClientTemplate;
import com.netease.nim.camellia.redis.proxy.upstream.IUpstreamClientTemplateFactory;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionHub;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Lua 门禁在 CommandsRouter 的真实接线测试（plan Task 0.4 Step 3「EVAL 四入口接线」的证据层）：
 * 走真实 CommandsRouter.route() 全流程（不含网络），上游用进程内记录模板承接，
 * 断言转发到后端的命令就是改写后的命令；拒绝路径不往后端发任何命令。
 */
public class EvalGateRouteTest {

    private static final String FORCE_UNLOCK_2KEYS_LITERAL = "if (redis.call('del', KEYS[1]) == 1) then redis.call('publish', KEYS[2], ARGV[1]); return 1 else return 0 end";

    private static Field queueFactoryField;
    private static Object previousQueueFactory;

    @BeforeClass
    public static void init() throws Exception {
        //ServerConf/QueueFactory 最小初始化（CommandsRouter 与 ChannelInfo 的依赖，同 TwoPhaseAuthTest/CommandsRouterTest 形态）。
        //converter.key.className 播 channel-only 形态——门禁按 converter 形态自判适用（spec §6.3：
        //门禁是 channel-only/pinned 形态的脚本 channel 防线），本类默认测的就是该形态；ns 形态
        //透传见 evalNsFormConverter_unregisteredScript_passesThrough。
        CamelliaServerProperties properties = new CamelliaServerProperties();
        properties.getConfig().put("converter.key.className", ChannelOnlyKeyConverter.class.getName());
        ServerConf.init(properties, -1, "eval-gate-route-test", null);
        queueFactoryField = ServerConf.class.getDeclaredField("queueFactory");
        queueFactoryField.setAccessible(true);
        previousQueueFactory = queueFactoryField.get(null);
        queueFactoryField.set(null, new DefaultQueueFactory());
        //route() 里首次会向 RedisConnectionHub 注册 eventLoop（hub 单例在测试 JVM 初始化一次即可）
        RedisConnectionHub.getInstance().init();
    }

    @AfterClass
    public static void restore() throws Exception {
        queueFactoryField.set(null, previousQueueFactory);
    }

    // ==================================================================================
    // 测试替身：记录型上游模板 + 空插件工厂 + 无密码 provider
    // ==================================================================================

    static final class RecordingTemplate implements IUpstreamClientTemplate {
        final List<byte[][]> received = new CopyOnWriteArrayList<>();

        @Override
        public List<CompletableFuture<Reply>> sendCommand(int db, List<Command> commands) {
            List<CompletableFuture<Reply>> futures = new ArrayList<>(commands.size());
            for (Command command : commands) {
                received.add(command.getObjects());
                futures.add(CompletableFuture.completedFuture(new StatusReply("PONG")));
            }
            return futures;
        }

        @Override
        public boolean isMultiDBSupport() {
            return true;
        }

        @Override
        public void shutdown() {
        }

        byte[][] awaitOne(long timeoutMillis) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeoutMillis;
            while (System.currentTimeMillis() < deadline) {
                if (!received.isEmpty()) {
                    return received.get(0);
                }
                Thread.sleep(5);
            }
            return received.isEmpty() ? null : received.get(0);
        }
    }

    static final class StubFactory implements IUpstreamClientTemplateFactory {
        final RecordingTemplate template;

        StubFactory(RecordingTemplate template) {
            this.template = template;
        }

        @Override
        public IUpstreamClientTemplate getOrInitialize(Long bid, String bgroup) {
            return template;
        }

        @Override
        public CompletableFuture<IUpstreamClientTemplate> getOrInitializeAsync(Long bid, String bgroup) {
            return CompletableFuture.completedFuture(template);
        }

        @Override
        public IUpstreamClientTemplate tryGet(Long bid, String bgroup) {
            return template;
        }

        @Override
        public boolean isMultiTenantsSupport() {
            return true;
        }

        @Override
        public int shutdown() {
            return 0;
        }
    }

    static final class NoPasswordProvider extends RouteConfProvider {
        @Override
        public ClientIdentity auth(String userName, String password) {
            return new ClientIdentity(1L, "slot-1", true);
        }

        @Override
        public boolean isPasswordRequired() {
            return false;
        }

        @Override
        public String getRouteConfig() {
            return null;
        }

        @Override
        public String getRouteConfig(long bid, String bgroup) {
            return null;
        }

        @Override
        public boolean isMultiTenantsSupport() {
            return true;
        }
    }

    static final class NoPluginFactory implements ProxyPluginFactory {
        @Override
        public ProxyPluginInitResp initPlugins() {
            return new ProxyPluginInitResp(Collections.emptyList(), Collections.emptyList());
        }

        @Override
        public ProxyPlugin initProxyPlugin(String className) {
            return null;
        }

        @Override
        public void registerPluginUpdate(Runnable callback) {
        }
    }

    private static CommandsRouter router(RecordingTemplate template) {
        return new CommandsRouter(new StubFactory(template), new CommandInvokeConfig(
                new AuthCommandProcessor(new NoPasswordProvider()), null, null, new NoPluginFactory(), null));
    }

    private static ChannelInfo channelInfo(Long bid, String bgroup) {
        //netty 4.2 的 firstContext()/lastContext() 对 EmbeddedChannel 返回 null（pipeline 语义变化），
        //用自定义 handler 的 context 拿 ChannelHandlerContext（context(handler) 恒可用）
        ChannelInboundHandlerAdapter handler = new ChannelInboundHandlerAdapter();
        EmbeddedChannel embedded = new EmbeddedChannel(handler);
        ChannelHandlerContext ctx = embedded.pipeline().context(handler);
        ChannelInfo channelInfo = ChannelInfo.init(ctx, ChannelType.tcp);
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
    // 接线证据：EVAL 命中规则 → 后端收到的是改写后的命令
    // ==================================================================================

    @Test
    public void evalMatchedRule_backendReceivesRewrittenCommand() throws Exception {
        RecordingTemplate template = new RecordingTemplate();
        CommandsRouter router = router(template);
        ChannelInfo channelInfo = channelInfo(1L, "slot-5");

        router.route(channelInfo, Collections.singletonList(
                cmd("EVAL", FORCE_UNLOCK_2KEYS_LITERAL, "2", "lock-key", "channel-key", "payload")));

        byte[][] sent = template.awaitOne(2000);
        Assert.assertNotNull("命中规则的 EVAL 必须转发到后端", sent);
        Assert.assertEquals("EVAL", str(sent[0]));
        Assert.assertEquals("2", str(sent[2]));
        Assert.assertEquals("KEYS[1] 原样", "lock-key", str(sent[3]));
        Assert.assertEquals("KEYS[2] 已加 slot 前缀", "1|slot-5|channel-key", str(sent[4]));
        Assert.assertEquals("ARGV 原样", "payload", str(sent[5]));
    }

    @Test
    public void evalUnmatched_noBackendForward_rejected() throws Exception {
        RecordingTemplate template = new RecordingTemplate();
        CommandsRouter router = router(template);
        ChannelInfo channelInfo = channelInfo(1L, "slot-5");

        router.route(channelInfo, Collections.singletonList(
                cmd("EVAL", "return redis.call('get', KEYS[1])", "1", "k")));

        //拒绝路径：什么都不发往后端，错误回复写到客户端 channel
        Assert.assertNull("未注册脚本绝不转发", template.awaitOne(300));
        Object outbound = readOutbound(channelInfo);
        Assert.assertNotNull("客户端必须收到拒绝错误", outbound);
    }

    @Test
    public void scriptLoadThenEvalsha_backendReceivesEvalWithRewrittenKeys() throws Exception {
        RecordingTemplate template = new RecordingTemplate();
        CommandsRouter router = router(template);
        ChannelInfo channelInfo = channelInfo(1L, "slot-5");

        //1) SCRIPT LOAD 透传（后端也收到原命令）
        router.route(channelInfo, Collections.singletonList(cmd("SCRIPT", "LOAD", FORCE_UNLOCK_2KEYS_LITERAL)));
        byte[][] loadSent = template.awaitOne(2000);
        Assert.assertNotNull("SCRIPT LOAD 透传到后端", loadSent);
        Assert.assertEquals("SCRIPT", str(loadSent[0]));

        //2) EVALSHA：命中记录的 sha1 → 改写 → 换名 EVAL 转发
        String sha = ScriptShaRegistry.sha1Hex(FORCE_UNLOCK_2KEYS_LITERAL.getBytes(StandardCharsets.UTF_8));
        router.route(channelInfo, Collections.singletonList(
                cmd("EVALSHA", sha, "2", "lock-key", "channel-key", "payload")));
        byte[][] evalSent = null;
        long deadline = System.currentTimeMillis() + 2000;
        while (System.currentTimeMillis() < deadline && template.received.size() < 2) {
            Thread.sleep(5);
        }
        Assert.assertTrue("第二条命令必须已转发", template.received.size() >= 2);
        evalSent = template.received.get(1);
        Assert.assertEquals("改写转发必须用 EVAL 本名", "EVAL", str(evalSent[0]));
        Assert.assertEquals("1|slot-5|channel-key", str(evalSent[4]));
    }

    // ==================================================================================
    // 形态收窄证据：ns converter（key/channel 全量改写）形态下 EVAL 系透传，门禁不适用（spec §6.3）
    // ==================================================================================

    @Test
    public void evalNsFormConverter_unregisteredScript_passesThrough() throws Exception {
        //切 ns converter 形态（门禁每次 intercept 实时读 converter.key.className，无快照缓存）
        seedConverterForm(DefaultMultiTenantNamespaceKeyConverter.class.getName());
        try {
            RecordingTemplate template = new RecordingTemplate();
            CommandsRouter router = router(template);
            ChannelInfo channelInfo = channelInfo(1L, "slot-5");

            //未注册脚本在 ns 形态必须透传到后端（由 converter 改写显式 KEYS，其余面后端 ACL 挡）
            router.route(channelInfo, Collections.singletonList(
                    cmd("EVAL", "return redis.call('KEYS', '*')", "0")));
            byte[][] sent = template.awaitOne(2000);
            Assert.assertNotNull("ns 形态未注册脚本必须转发到后端（门禁不适用）", sent);
            Assert.assertEquals("EVAL", str(sent[0]));
            Assert.assertEquals("脚本原文逐字节不动", "return redis.call('KEYS', '*')", str(sent[1]));

            //「已转发到后端」即与拒绝路径的分水岭（拒绝 = 零转发 + 客户端收错误）；客户端侧收到的是
            //上游模板应答（ReplyPack 包 PONG）——透传的正常回复流，不做 null 断言（那是断错了语义）。
        } finally {
            //还原 channel-only 形态（本类其余用例依赖）
            seedConverterForm(ChannelOnlyKeyConverter.class.getName());
        }
    }

    /** 换 converter 形态：经直返 loader 重灌 ProxyDynamicConf（load() 恒返回所灌 map，无文件参与）。 */
    private static void seedConverterForm(String converterClassName) {
        Map<String, String> conf = new HashMap<>();
        conf.put("converter.key.className", converterClassName);
        ProxyDynamicConf.init(conf, new ProxyDynamicConfLoader() {
            private Map<String, String> seeded;

            @Override
            public void init(Map<String, String> initConf) {
                this.seeded = initConf;
            }

            @Override
            public Map<String, String> load() {
                return new HashMap<>(seeded);
            }
        });
    }

    private static Object readOutbound(ChannelInfo channelInfo) {
        EmbeddedChannel embedded = (EmbeddedChannel) channelInfo.getCtx().channel();
        return embedded.readOutbound();
    }
}
