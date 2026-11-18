package com.netease.nim.camellia.redis.proxy.upstream.connection;

import com.netease.nim.camellia.core.model.Resource;
import com.netease.nim.camellia.redis.proxy.conf.CamelliaServerProperties;
import com.netease.nim.camellia.redis.proxy.conf.ServerConf;
import com.netease.nim.camellia.redis.proxy.upstream.standalone.AbstractSimpleRedisClient;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 两阶段认证测试（kailash 固定 db 场景的 fork 补丁行为，定案 3/27/35、附录 A-1）。
 *
 * <p>背景：kailash 的 pinned 模式给每个 slot 一个业务用户（ACL 禁 select）和一个辅助用户
 * （kailash-db-mover，ACL 只有 +ping +select）。上游连接固定落在路由 db，SELECT 只能由
 * 辅助用户执行。所以建连顺序必须是：AUTH(helper) -&gt; PING -&gt; SELECT(路由固定 db) -&gt; AUTH(slot 用户)。
 *
 * <p>测试方式：本模块既有测试基建是纯 JVM 单测（无 testcontainers/embedded-redis），
 * 这里沿用该形态，用一个进程内的假 Redis 服务器（FakeAclRedisServer）按真实 Redis 的
 * ACL 语义模型化 AUTH/PING/SELECT 行为，并把每条收到的命令（含执行时的登录用户、当前 db）
 * 记下来供断言。真实 Redis 的 ACL 规则字符串（reset on &gt;密码 ...）验证归 Task 0.4，在 kailash 仓 IT 里做。
 *
 * <p>红线（最高优先）：两阶段认证的 SELECT db 绝不取客户端当前 db——只取路由固定值。
 */
public class TwoPhaseAuthTest {

    private static final String HELPER_USER = "kailash-db-mover";
    private static final String HELPER_PASS = "helper-pass";
    private static final String SLOT_USER = "slot-u1";
    private static final String SLOT_PASS = "slot-pass";

    private static EventLoopGroup eventLoopGroup;

    @BeforeClass
    public static void beforeClass() {
        //RedisConnection 的字段初始化依赖 ServerConf 里的 QueueFactory，测试 JVM 里做一次最小初始化
        ServerConf.init(new CamelliaServerProperties(), -1, "two-phase-auth-test", null);
        eventLoopGroup = new NioEventLoopGroup(1);
    }

    @AfterClass
    public static void afterClass() {
        if (eventLoopGroup != null) {
            eventLoopGroup.shutdownGracefully();
        }
    }

    // ==================================================================================
    // 两阶段认证主路径
    // ==================================================================================

    @Test
    public void twoPhaseAuth_helperAuthPingSelectDb_thenSlotAuth() throws Exception {
        //定案 3/27/35：helper 用户只有 +ping +select；slot 用户（pinned ACL 增量）显式 -select
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser(HELPER_USER, HELPER_PASS, set("ping", "select"), set());
            server.addUser(SLOT_USER, SLOT_PASS, set("ping", "get", "set", "select"), set("select"));

            RedisConnection connection = newConnection(server, 3, SLOT_USER, SLOT_PASS, HELPER_USER, HELPER_PASS);
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.VALID, 10000,
                        "连接应完成两阶段认证初始化", server);

                //建连命令序列必须严格是：AUTH(helper) -> PING -> SELECT(路由固定 db) -> AUTH(slot)
                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("第一步必须先 AUTH helper 用户", "AUTH", c1.getName());
                Assert.assertEquals(Arrays.asList(HELPER_USER, HELPER_PASS), c1.getArgs());
                Assert.assertEquals("AUTH helper 密码必须正确", true, c1.isAuthSuccess());
                Assert.assertEquals("第一步 AUTH 必须发生在匿名态（尚未登录任何用户）", null, c1.getUser());

                FakeAclRedisServer.RecordedCommand c2 = server.awaitCommand(1000);
                Assert.assertEquals("第二步必须 PING（定案 27：helper 必须有 +ping）", "PING", c2.getName());
                Assert.assertEquals("PING 必须在 helper 身份下执行", HELPER_USER, c2.getUser());

                FakeAclRedisServer.RecordedCommand c3 = server.awaitCommand(1000);
                Assert.assertEquals("第三步必须 SELECT", "SELECT", c3.getName());
                Assert.assertEquals("SELECT 的 db 必须是路由固定 db=3（红线：绝不取客户端 db）", "3", c3.getArgs().get(0));
                Assert.assertEquals("SELECT 必须在 helper 身份下执行（slot 用户被 -select 禁掉，发不出去）", HELPER_USER, c3.getUser());

                FakeAclRedisServer.RecordedCommand c4 = server.awaitCommand(1000);
                Assert.assertEquals("第四步必须 AUTH slot 用户", "AUTH", c4.getName());
                Assert.assertEquals(Arrays.asList(SLOT_USER, SLOT_PASS), c4.getArgs());
                Assert.assertEquals("AUTH slot 必须成功", true, c4.isAuthSuccess());

                //初始化序列之外不允许再多发任何命令（cachedCommands 为空）
                Assert.assertNull("初始化不应发出序列之外的额外命令", server.awaitCommand(300));
                //连接最终应停在路由固定 db=3
                Assert.assertEquals("上游连接应停在路由固定 db", 3, server.getCurrentDbOfLastConnection());
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    @Test
    public void twoPhaseAuth_rotatedHelperPassword_newPasswordWorks() throws Exception {
        //配合 Task 0.4 的 reset 语义：helper 密码被轮换后，拿新密码的连接应正常完成两阶段认证
        //（验证连接层对 helper 凭证即取即用，不缓存旧密码）
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser(HELPER_USER, "new-pass", set("ping", "select"), set());
            server.addUser(SLOT_USER, SLOT_PASS, set("ping", "get", "set"), set("select"));

            RedisConnection connection = newConnection(server, 2, SLOT_USER, SLOT_PASS, HELPER_USER, "new-pass");
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.VALID, 10000,
                        "用轮换后的新 helper 密码应初始化成功", server);

                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("AUTH", c1.getName());
                Assert.assertEquals(Arrays.asList(HELPER_USER, "new-pass"), c1.getArgs());
                Assert.assertEquals(true, c1.isAuthSuccess());

                server.awaitCommand(1000);//PING
                FakeAclRedisServer.RecordedCommand c3 = server.awaitCommand(1000);
                Assert.assertEquals("SELECT", c3.getName());
                Assert.assertEquals("路由固定 db=2", "2", c3.getArgs().get(0));

                FakeAclRedisServer.RecordedCommand c4 = server.awaitCommand(1000);
                Assert.assertEquals("AUTH", c4.getName());
                Assert.assertEquals(Arrays.asList(SLOT_USER, SLOT_PASS), c4.getArgs());
                Assert.assertNull("初始化不应发出序列之外的额外命令", server.awaitCommand(300));
                Assert.assertEquals(2, server.getCurrentDbOfLastConnection());
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    // ==================================================================================
    // 红线：SELECT db 绝不取客户端当前 db
    // ==================================================================================

    @Test
    public void redLine_helperAddrIgnoresClientSelectedDb() {
        //红线：客户端 channelInfo 里 db=5（比如客户端执行过 SELECT 5）但路由 db=3 时，
        //两阶段认证场景下 getAddr(5) 必须恒返回路由固定 addr（db=3），绝不按客户端 db 换 addr
        RedisConnectionAddr base = new RedisConnectionAddr("127.0.0.1", 6379,
                SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, HELPER_PASS);
        AbstractSimpleRedisClient client = stubClient(base);
        Assert.assertSame("客户端没执行过 select（db=-1）：返回路由 addr", base, client.getAddr(-1));
        RedisConnectionAddr swapped = client.getAddr(5);
        Assert.assertSame("客户端 select 了 db=5 也不许换 addr：两阶段连接固定落路由 db", base, swapped);
        Assert.assertEquals("db 仍是路由固定值 3，而不是客户端的 5", 3, swapped.getDb());
    }

    @Test
    public void redLine_noHelper_clientDbSwapBehaviorUnchanged() {
        //对照：无 helper 凭证（原路径）时，客户端 select 过 db 仍然换 addr（上游既有行为不回归）
        RedisConnectionAddr base = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true);
        AbstractSimpleRedisClient client = stubClient(base);
        RedisConnectionAddr swapped = client.getAddr(5);
        Assert.assertNotSame("无 helper 时客户端 select db 应照旧换 addr", base, swapped);
        Assert.assertEquals(5, swapped.getDb());
    }

    @Test
    public void redLine_hubDriven_wireSelectsRouteDb_notClientDb() throws Exception {
        //红线贯穿测试（拼上"addr 不换 addr"与"wire SELECT 3"两段之间的缝）：
        //客户端 channelInfo db=5、路由 db=3 的完整链路 =
        //  getAddr(5) 恒返回路由 addr（db=3，前一段已有单测）
        //  → RedisConnectionHub 建连时把 addr.getDb() 拷进 RedisConnectionConfig.db（config.db==3，与客户端 db=5 无关）
        //  → 建连初始化在 wire 上执行 SELECT 3（本用例断言）。
        //走真实 RedisConnectionHub 驱动建连，确保中间的 addr→config 拷贝缝真实发生而非模拟。
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser(HELPER_USER, HELPER_PASS, set("ping", "select"), set());
            server.addUser(SLOT_USER, SLOT_PASS, set("ping", "get", "set", "select"), set("select"));

            //路由 addr：helper 凭证 + 路由固定 db=3
            RedisConnectionAddr base = new RedisConnectionAddr("127.0.0.1", server.getPort(),
                    SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, HELPER_PASS);
            AbstractSimpleRedisClient client = stubClient(base);
            //客户端执行过 SELECT 5（channelInfo db=5），拿到的必须是路由 addr
            RedisConnectionAddr routed = client.getAddr(5);
            Assert.assertSame("客户端 db=5 不许换 addr（红线前半段）", base, routed);

            //hub 是模块内单例，测试 JVM 里初始化一次（依赖 ProxyDynamicConf，已在 beforeClass 里就绪）
            RedisConnectionHub.getInstance().init();
            RedisConnection connection = RedisConnectionHub.getInstance().get(null, null, routed);
            Assert.assertNotNull("hub 应能用路由 addr 建连", connection);
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.VALID, 10000,
                        "hub 驱动建连应完成两阶段认证初始化", server);

                //wire 上必须 SELECT 3（路由固定 db），绝不 SELECT 5（客户端 db）——红线后半段
                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("第一步 AUTH helper", "AUTH", c1.getName());
                Assert.assertEquals(Arrays.asList(HELPER_USER, HELPER_PASS), c1.getArgs());

                server.awaitCommand(1000);//PING

                FakeAclRedisServer.RecordedCommand c3 = server.awaitCommand(1000);
                Assert.assertEquals("SELECT", c3.getName());
                Assert.assertEquals("wire 上的 SELECT 必须是路由固定 db=3，绝不是客户端 db=5（红线后半段）", "3", c3.getArgs().get(0));
                Assert.assertEquals("SELECT 必须由 helper 身份执行", HELPER_USER, c3.getUser());

                FakeAclRedisServer.RecordedCommand c4 = server.awaitCommand(1000);
                Assert.assertEquals("最后一步 AUTH slot 用户", "AUTH", c4.getName());
                Assert.assertEquals(Arrays.asList(SLOT_USER, SLOT_PASS), c4.getArgs());

                Assert.assertNull("初始化不应发出序列之外的额外命令", server.awaitCommand(300));
                Assert.assertEquals("上游最终停在路由固定 db=3", 3, server.getCurrentDbOfLastConnection());
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    // ==================================================================================
    // helper 密码错误：初始化必须失败，且绝不悄悄降级成单阶段
    // ==================================================================================

    @Test
    public void twoPhaseAuth_wrongHelperPassword_initFails_noSilentFallback() throws Exception {
        //模拟 helper 密码已被轮换（reset 后旧密码失效）而连接侧还拿着旧密码：
        //AUTH(helper) 必须失败、初始化必须失败，且之后绝不允许再发 PING/SELECT/AUTH(slot)——
        //即不允许悄悄退回"只用 slot 用户认证"的降级路径（那条路 SELECT 会被 slot 用户 ACL 拒掉）
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser(HELPER_USER, "new-pass", set("ping", "select"), set());
            server.addUser(SLOT_USER, SLOT_PASS, set("ping", "get", "set"), set("select"));

            RedisConnection connection = newConnection(server, 3, SLOT_USER, SLOT_PASS, HELPER_USER, "old-pass");
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.INVALID, 10000,
                        "helper 密码错误时连接必须变 INVALID", server);

                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("AUTH", c1.getName());
                Assert.assertEquals(Arrays.asList(HELPER_USER, "old-pass"), c1.getArgs());
                Assert.assertEquals("旧 helper 密码必须被服务端拒绝", false, c1.isAuthSuccess());

                //失败之后不许再发任何命令（不发 PING、不发 SELECT、不重试 AUTH slot）
                Assert.assertNull("AUTH helper 失败后不应再发任何命令（禁止静默降级）", server.awaitCommand(500));
                Assert.assertEquals("不应发生任何 SELECT", 0, server.getCurrentDbOfLastConnection());
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    // ==================================================================================
    // 向后兼容：无 helper 凭证走原路径
    // ==================================================================================

    @Test
    public void noHelperCredentials_db0_originalPathNoSelect() throws Exception {
        //ns 场景：无 helper 凭证、db=0，原路径 = AUTH -> PING，不发 SELECT
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser("default", "pass", set("ping", "select", "get", "set"), set());

            RedisConnection connection = newConnection(server, 0, null, "pass", null, null);
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.VALID, 10000,
                        "无 helper 凭证应按原路径初始化成功", server);

                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("AUTH", c1.getName());
                Assert.assertEquals(Collections.singletonList("pass"), c1.getArgs());

                FakeAclRedisServer.RecordedCommand c2 = server.awaitCommand(1000);
                Assert.assertEquals("PING", c2.getName());

                Assert.assertNull("db=0 不应发 SELECT", server.awaitCommand(300));
                Assert.assertEquals("应停在默认 db 0", 0, server.getCurrentDbOfLastConnection());
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    @Test
    public void noHelperCredentials_dbN_originalPathSelectN() throws Exception {
        //原路径：无 helper 凭证、路由 db=2，仍是单阶段 AUTH -> PING -> SELECT 2（上游既有行为不回归）
        FakeAclRedisServer server = new FakeAclRedisServer();
        try {
            server.addUser("default", "pass", set("ping", "select", "get", "set"), set());

            RedisConnection connection = newConnection(server, 2, null, "pass", null, null);
            try {
                awaitStatusAssert(connection, RedisConnectionStatus.VALID, 10000,
                        "无 helper 凭证应按原路径初始化成功", server);

                FakeAclRedisServer.RecordedCommand c1 = server.awaitCommand(1000);
                Assert.assertEquals("AUTH", c1.getName());
                Assert.assertEquals(Collections.singletonList("pass"), c1.getArgs());

                server.awaitCommand(1000);//PING
                FakeAclRedisServer.RecordedCommand c3 = server.awaitCommand(1000);
                Assert.assertEquals("SELECT", c3.getName());
                Assert.assertEquals("2", c3.getArgs().get(0));

                Assert.assertNull("初始化不应发出序列之外的额外命令", server.awaitCommand(300));
            } finally {
                connection.stop();
            }
        } finally {
            server.stop();
        }
    }

    // ==================================================================================
    // addr 层：helper 凭证的身份语义
    // ==================================================================================

    @Test
    public void addrHelperCredentials_equalityAndValidation() {
        //helper 凭证不进 url（url 会进日志，带密码会泄漏），但参与 equals/hashCode
        RedisConnectionAddr a = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, "p1");
        RedisConnectionAddr sameAsA = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, "p1");
        RedisConnectionAddr otherHelperPass = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, "p2");
        RedisConnectionAddr plain = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true);

        Assert.assertTrue(a.hasHelperCredentials());
        Assert.assertFalse(plain.hasHelperCredentials());

        Assert.assertEquals(a, sameAsA);
        Assert.assertEquals(a.hashCode(), sameAsA.hashCode());
        Assert.assertNotEquals(a, otherHelperPass);
        Assert.assertNotEquals(a, plain);
        //三者 url 相同（helper 凭证刻意不进 url）
        Assert.assertEquals(a.getUrl(), otherHelperPass.getUrl());
        Assert.assertEquals(a.getUrl(), plain.getUrl());

        //uds 形态同样支持 helper 凭证
        RedisConnectionAddr uds = new RedisConnectionAddr("/tmp/redis.sock", SLOT_USER, SLOT_PASS, false, 1, false, HELPER_USER, HELPER_PASS);
        Assert.assertTrue(uds.hasHelperCredentials());
        Assert.assertEquals(HELPER_USER, uds.getHelperUserName());
    }

    @Test
    public void addrHelperCredentials_mustBeBothSetOrBothAbsent() {
        //只配一个 helper 字段属于配置错误，构造时必须直接报错（fail-fast），不允许静默降级成单阶段
        try {
            new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true, HELPER_USER, null);
            Assert.fail("只配 helperUserName 不配 helperPassword 必须抛 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            //expected
        }
        try {
            new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, SLOT_PASS, false, 3, true, null, HELPER_PASS);
            Assert.fail("只配 helperPassword 不配 helperUserName 必须抛 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            //expected
        }
    }

    @Test
    public void addrHelperCredentials_slotPasswordRequired() {
        //helper 模式下业务用户密码为空时，建连最后的 AUTH(slot) 会因无密码静默跳过，
        //连接保持 helper 身份进入服务（禁止的静默降级），构造时必须直接报错
        try {
            new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, null, false, 3, true, HELPER_USER, HELPER_PASS);
            Assert.fail("helper 模式 + 业务用户密码为空必须抛 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            //expected
        }
        try {
            new RedisConnectionAddr("/tmp/redis.sock", SLOT_USER, null, false, 3, true, HELPER_USER, HELPER_PASS);
            Assert.fail("uds 形态下 helper 模式 + 业务用户密码为空同样必须抛 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            //expected
        }
        //对照：无 helper 模式时业务用户密码为空仍是合法形态（等价匿名，走原路径不发 AUTH）
        RedisConnectionAddr noHelperNoPassword = new RedisConnectionAddr("127.0.0.1", 6379, SLOT_USER, null, false, 3, true);
        Assert.assertFalse(noHelperNoPassword.hasHelperCredentials());
    }

    // ==================================================================================
    // 测试辅助
    // ==================================================================================

    //构造最小连接配置并启动（不经过 RedisConnectionHub，直接驱动 RedisConnection 的真实建连路径）
    private RedisConnection newConnection(FakeAclRedisServer server, int db,
                                          String slotUser, String slotPass,
                                          String helperUser, String helperPass) {
        RedisConnectionConfig config = new RedisConnectionConfig();
        config.setHost("127.0.0.1");
        config.setPort(server.getPort());
        config.setUserName(slotUser);
        config.setPassword(slotPass);
        config.setDb(db);
        if (helperUser != null) {
            config.setHelperUserName(helperUser);
            config.setHelperPassword(helperPass);
        }
        config.setEventLoop(eventLoopGroup.next());
        //测试不发心跳、不做空闲回收，避免干扰命令序列断言
        config.setHeartbeatIntervalSeconds(-1);
        config.setHeartbeatTimeoutMillis(-1L);
        config.setConnectTimeoutMillis(5000);
        config.setCloseIdleConnection(false);
        //socket 参数必须设正值：生产路径由 RedisConnectionHub 从 NettyConf 取默认值，
        //测试直接构造 config 不经 hub，留 0 会被 netty 拒绝（SO_SNDBUF=0 抛 IllegalArgumentException），连接建立不起来
        config.setTcpNoDelay(true);
        config.setSoKeepalive(true);
        config.setSoSndbuf(64 * 1024);
        config.setSoRcvbuf(64 * 1024);
        config.setWriteBufferWaterMarkLow(32 * 1024);
        config.setWriteBufferWaterMarkHigh(64 * 1024);
        config.setFastFailStats(new FastFailStats(100, 60000L));
        RedisConnection connection = new RedisConnection(config);
        connection.start();
        return connection;
    }

    //轮询等待连接进入期望状态
    private boolean awaitStatus(RedisConnection connection, RedisConnectionStatus expected, long timeoutMillis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            if (connection.getStatus() == expected) {
                return true;
            }
            Thread.sleep(10);
        }
        return connection.getStatus() == expected;
    }

    //等待并断言（注意：不能把状态/快照拼进 assertTrue 的消息参数里——Java 会先求值消息字符串，
    //拿到的是等待开始前的现场，而不是等待结束后的真实状态）
    private void awaitStatusAssert(RedisConnection connection, RedisConnectionStatus expected, long timeoutMillis,
                                   String message, FakeAclRedisServer server) throws InterruptedException {
        if (!awaitStatus(connection, expected, timeoutMillis)) {
            String detail = message
                    + "（实际 status = " + connection.getStatus()
                    + "，服务端已录命令 = " + server.snapshotCommands() + "）";
            Assert.fail(detail);
        }
    }

    private AbstractSimpleRedisClient stubClient(final RedisConnectionAddr addr) {
        return new AbstractSimpleRedisClient() {
            @Override
            public RedisConnectionAddr getAddr() {
                return addr;
            }

            @Override
            public Resource getResource() {
                return new Resource("redis://route");
            }

            @Override
            public void start() {
            }

            @Override
            public boolean isValid() {
                return true;
            }
        };
    }

    private static Set<String> set(String... items) {
        return new HashSet<>(Arrays.asList(items));
    }

    // ==================================================================================
    // 进程内假 Redis 服务器
    // ==================================================================================

    /**
     * 进程内的假 Redis 服务器：只实现本测试需要的命令语义（AUTH/PING/SELECT），
     * 按真实 Redis 的 ACL 语义建模：每个用户有密码与允许/拒绝的命令集合（+cmd/-cmd）。
     * 每条收到的命令（含执行时的登录用户、当前 db、AUTH 是否成功）都会记进队列，供测试断言建连命令序列。
     */
    private static final class FakeAclRedisServer {

        //单个 ACL 用户：密码 + 允许的命令（+cmd）+ 拒绝的命令（-cmd）
        static final class User {
            final Set<String> allowed = new HashSet<>();
            final Set<String> denied = new HashSet<>();
            volatile String password;

            boolean can(String cmd) {
                return allowed.contains(cmd) && !denied.contains(cmd);
            }
        }

        //一条被记录的命令
        static final class RecordedCommand {
            final String name;
            final List<String> args;
            final String user;//执行该命令时连接上已登录的用户（未登录为 null）
            final boolean authSuccess;//仅 AUTH 命令有意义：密码是否校验通过

            RecordedCommand(String name, List<String> args, String user, boolean authSuccess) {
                this.name = name;
                this.args = args;
                this.user = user;
                this.authSuccess = authSuccess;
            }

            String getName() {
                return name;
            }

            List<String> getArgs() {
                return args;
            }

            String getUser() {
                return user;
            }

            boolean isAuthSuccess() {
                return authSuccess;
            }
        }

        private final int port;
        private final Map<String, User> users = new HashMap<>();
        private final LinkedBlockingQueue<RecordedCommand> commands = new LinkedBlockingQueue<>();
        private volatile ServerSocket serverSocket;
        private volatile boolean running = true;
        private volatile int currentDbOfLastConnection = 0;

        FakeAclRedisServer() throws IOException {
            //绑定 127.0.0.1 随机端口（不用已弃用的三参 ServerSocket 构造，改用 bind 形态）
            ServerSocket socket = new ServerSocket();
            socket.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 64);
            this.serverSocket = socket;
            this.port = socket.getLocalPort();
            Thread acceptThread = new Thread(this::acceptLoop, "fake-redis-accept-" + port);
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        int getPort() {
            return port;
        }

        User addUser(String name, String password, Set<String> allowed, Set<String> denied) {
            User user = new User();
            user.password = password;
            user.allowed.addAll(allowed);
            user.denied.addAll(denied);
            users.put(name, user);
            return user;
        }

        //取走一条被记录的命令（带超时），供测试逐条断言建连序列
        RecordedCommand awaitCommand(long timeoutMillis) throws InterruptedException {
            return commands.poll(timeoutMillis, TimeUnit.MILLISECONDS);
        }

        //非阻塞快照：诊断失败现场用（看服务端实际收到了哪些命令）
        List<String> snapshotCommands() {
            List<String> lines = new ArrayList<>();
            for (RecordedCommand c : commands) {
                lines.add(c.name + " " + c.args + " (user=" + c.user + ", authSuccess=" + c.authSuccess + ")");
            }
            return lines;
        }

        int getCurrentDbOfLastConnection() {
            return currentDbOfLastConnection;
        }

        void stop() {
            running = false;
            try {
                if (serverSocket != null) {
                    serverSocket.close();
                }
            } catch (IOException e) {
                //关闭失败不影响测试结论，忽略
            }
        }

        private void acceptLoop() {
            while (running) {
                try {
                    Socket socket = serverSocket.accept();
                    Thread handler = new Thread(() -> handleConnection(socket), "fake-redis-conn-" + port);
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException e) {
                    if (running) {
                        //accept 异常但没停服：记一条日志便于排查，不吞栈
                        System.err.println("[fake-redis] accept error, port = " + port + ", " + e);
                    }
                    return;
                }
            }
        }

        //处理一条连接：连接态（当前登录用户/当前 db）与真实 redis 一致，是连接私有的
        private void handleConnection(Socket socket) {
            String currentUser = null;
            int currentDb = 0;
            try (Socket s = socket) {
                InputStream in = new BufferedInputStream(s.getInputStream());
                OutputStream out = s.getOutputStream();
                while (running) {
                    List<String> args = readCommand(in);
                    if (args == null) {
                        return;
                    }
                    String name = args.get(0).toLowerCase(Locale.ROOT);
                    List<String> cmdArgs = args.subList(1, args.size());
                    //记录用大写命令名（redis 命令名大小写不敏感，归一化方便断言）
                    String recordName = args.get(0).toUpperCase(Locale.ROOT);
                    //记录执行前的登录态：AUTH 本身会改变登录态，"以谁的身份到达"必须看执行前的值
                    String userBefore = currentUser;
                    String reply;
                    boolean authSuccess = true;
                    switch (name) {
                        case "auth":
                            if (cmdArgs.size() == 2) {
                                //AUTH user pass
                                User user = users.get(cmdArgs.get(0));
                                if (user != null && user.password.equals(cmdArgs.get(1))) {
                                    currentUser = cmdArgs.get(0);
                                    reply = "+OK";
                                } else {
                                    authSuccess = false;
                                    reply = "-WRONGPASS invalid username-password pair or user is disabled.";
                                }
                            } else if (cmdArgs.size() == 1) {
                                //AUTH pass（单参形式只作用于 default 用户，与真实 redis 一致）
                                User user = users.get("default");
                                if (user != null && user.password.equals(cmdArgs.get(0))) {
                                    currentUser = "default";
                                    reply = "+OK";
                                } else {
                                    authSuccess = false;
                                    reply = "-WRONGPASS invalid username-password pair or user is disabled.";
                                }
                            } else {
                                authSuccess = false;
                                reply = "-ERR wrong number of arguments for 'auth' command";
                            }
                            break;
                        case "ping":
                            if (currentUser == null) {
                                reply = "-NOAUTH Authentication required.";
                            } else if (!users.get(currentUser).can("ping")) {
                                reply = "-NOPERM this user has no permissions to run the 'ping' command";
                            } else {
                                reply = "+PONG";
                            }
                            break;
                        case "select":
                            if (currentUser == null) {
                                reply = "-NOAUTH Authentication required.";
                            } else if (!users.get(currentUser).can("select")) {
                                reply = "-NOPERM this user has no permissions to run the 'select' command";
                            } else {
                                currentDb = Integer.parseInt(cmdArgs.get(0));
                                currentDbOfLastConnection = currentDb;
                                reply = "+OK";
                            }
                            break;
                        default:
                            if (currentUser == null) {
                                reply = "-NOAUTH Authentication required.";
                            } else if (!users.get(currentUser).can(name)) {
                                reply = "-NOPERM this user has no permissions to run the '" + name + "' command";
                            } else {
                                reply = "+OK";
                            }
                            break;
                    }
                    commands.add(new RecordedCommand(recordName, new ArrayList<>(cmdArgs), userBefore, authSuccess));
                    out.write((reply + "\r\n").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                }
            } catch (Exception e) {
                if (running) {
                    //连接处理异常：记日志不吞栈，便于排查测试自身的问题
                    System.err.println("[fake-redis] connection error, port = " + port + ", " + e);
                }
            }
        }

        //读一条 RESP 数组命令（camellia 上游只发数组形态），流结束返回 null
        private List<String> readCommand(InputStream in) throws IOException {
            int flag = in.read();
            if (flag < 0) {
                return null;
            }
            if (flag != '*') {
                throw new IOException("expect '*', got " + (char) flag);
            }
            int count = readIntLine(in);
            List<String> args = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int dollar = in.read();
                if (dollar != '$') {
                    throw new IOException("expect '$', got " + (char) dollar);
                }
                int len = readIntLine(in);
                byte[] buf = new byte[len];
                int read = 0;
                while (read < len) {
                    int n = in.read(buf, read, len - read);
                    if (n < 0) {
                        throw new IOException("stream ended in bulk string");
                    }
                    read += n;
                }
                int cr = in.read();
                int lf = in.read();
                if (cr != '\r' || lf != '\n') {
                    throw new IOException("bulk string not terminated by CRLF");
                }
                args.add(new String(buf, StandardCharsets.UTF_8));
            }
            return args;
        }

        //读一行数字（以 CRLF 结尾）
        private int readIntLine(InputStream in) throws IOException {
            StringBuilder sb = new StringBuilder();
            while (true) {
                int c = in.read();
                if (c < 0) {
                    throw new IOException("stream ended in number line");
                }
                if (c == '\n') {
                    break;
                }
                if (c != '\r') {
                    sb.append((char) c);
                }
            }
            return Integer.parseInt(sb.toString().trim());
        }
    }
}
