package com.netease.nim.camellia.redis.proxy.admin;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.netease.nim.camellia.core.model.Resource;
import com.netease.nim.camellia.redis.base.resource.RedissResource;
import com.netease.nim.camellia.redis.proxy.auth.ClientIdentity;
import com.netease.nim.camellia.redis.proxy.conf.CamelliaServerProperties;
import com.netease.nim.camellia.redis.proxy.conf.ServerConf;
import com.netease.nim.camellia.redis.proxy.upstream.connection.FakeAclRedisServer;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionAddr;
import com.netease.nim.camellia.redis.proxy.util.SocketUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 管理 API 全场景测试（定案 50：路由所有权整体移交 Camellia；附录 A-3）。
 *
 * <p>覆盖：API key 认证（无 key/错 key 401 报文逐字节相同、时序安全比较）、
 * PUT-&gt;GET 回读 loaded=true、重复 PUT、PUT 后端不可达 502 且路由不落地、
 * PUT 格式非法 409、DELETE 幂等、validate 探针、
 * RouteStore 读 IOException 后 GET 返回旧配置且日志 ERROR（不 500 不清空）、
 * 启动无可读配置拒启动。
 *
 * <p>测试方式：起真实的 AdminApiServer（独立 Netty HTTP 端口）+ 进程内 FakeAclRedisServer，
 * PUT 的建连验证与 validate 探针打 FakeAclRedisServer（真实两阶段认证链路），不需要真 Redis。
 * 401 逐字节对比用裸 socket 抓完整响应字节（HttpClient 拿不到原始报文）。
 */
public class RouteAdminApiTest {

    private static final String API_KEY = "test-admin-api-key-0123456789abcdef";
    private static final String HELPER_USER = "kailash-db-mover";
    private static final String HELPER_PASS = "helper-pass";

    private static FakeAclRedisServer fakeRedis;
    private static Path storeDir;
    private static FaultInjectableRouteStore store;
    private static AdminRouteConfProvider provider;
    private static AdminApiServer server;
    private static int adminPort;
    private static HttpClient httpClient;

    //读失败注入的 RouteStore 子类：getAll() 的磁盘读路径抛 IOException，
    //验证「读失败 = 报错并保留上一份有效配置，绝不解释为路由删除」
    static class FaultInjectableRouteStore extends RouteStore {
        volatile boolean readFailure = false;

        FaultInjectableRouteStore(Path dir) {
            super(dir);
        }

        @Override
        protected java.util.Map<String, StoredRoute> readAllFromDisk() throws IOException {
            if (readFailure) {
                throw new IOException("injected read failure for test");
            }
            return super.readAllFromDisk();
        }
    }

    @BeforeClass
    public static void beforeClass() throws Exception {
        //AdminApiServer 的建连验证走 RedisConnectionHub，其依赖 ServerConf/QueueFactory，测试 JVM 里做一次最小初始化
        ServerConf.init(new CamelliaServerProperties(), -1, "route-admin-api-test", null);

        fakeRedis = new FakeAclRedisServer();
        //helper 用户全测试共用（各 PUT 都带 helper 凭证做两阶段认证；JUnit 方法顺序不定，统一在这里注册）
        fakeRedis.addUser(HELPER_USER, HELPER_PASS, set("ping", "select"), set());
        storeDir = Files.createTempDirectory("route-admin-api-test-store");
        store = new FaultInjectableRouteStore(storeDir);
        provider = new AdminRouteConfProvider(store);
        adminPort = SocketUtils.findRandomAvailablePort();
        server = new AdminApiServer(adminPort, API_KEY, store, provider);
        server.start();
        httpClient = HttpClient.newBuilder().build();
    }

    @AfterClass
    public static void afterClass() {
        if (server != null) {
            server.stop();
        }
        if (fakeRedis != null) {
            fakeRedis.stop();
        }
    }

    // ==================================================================================
    // 认证：401 无差异报文 + 时序安全比较
    // ==================================================================================

    @Test
    public void auth_missingKey_401_byteIdenticalToWrongKey() throws Exception {
        //定案 §5.1：401 不区分缺 key/错 key，报文逐字节相同——用裸 socket 抓完整响应字节对比
        byte[] noKey = rawHttp("GET /admin/routes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        byte[] wrongKey = rawHttp("GET /admin/routes HTTP/1.1\r\nHost: localhost\r\nX-Admin-API-Key: totally-wrong-key\r\nConnection: close\r\n\r\n");
        Assert.assertTrue("缺 key 必须 401", startsWithStatus(noKey, "401"));
        Assert.assertTrue("错 key 必须 401", startsWithStatus(wrongKey, "401"));
        Assert.assertArrayEquals("缺 key 与错 key 的 401 报文必须逐字节相同（不区分二者）", noKey, wrongKey);
    }

    @Test
    public void auth_correctKey_passes() throws Exception {
        HttpResponse<String> resp = http("GET", "/admin/routes", null, API_KEY);
        Assert.assertEquals(200, resp.statusCode());
    }

    @Test
    public void auth_constantTimeCompare_viaMessageDigestIsEqual() throws Exception {
        //定案 §5.1：key 比较必须用 MessageDigest.isEqual（常数时间）——
        //①类文件字节里必须引用 java/security/MessageDigest 与 isEqual 方法（防退化成 equals/==）
        byte[] classBytes = readClassBytes(AdminApiKeyAuthHandler.class);
        String text = new String(classBytes, StandardCharsets.ISO_8859_1);
        Assert.assertTrue("AdminApiKeyAuthHandler 必须引用 java/security/MessageDigest（常数时间比较）",
                text.contains("java/security/MessageDigest"));
        Assert.assertTrue("AdminApiKeyAuthHandler 必须调用 isEqual 方法", text.contains("isEqual"));

        //②反射调用 verifyKey 验证行为语义：对/错/缺三态
        AdminApiKeyAuthHandler handler = new AdminApiKeyAuthHandler(API_KEY);
        java.lang.reflect.Method verifyKey = AdminApiKeyAuthHandler.class.getDeclaredMethod("verifyKey", String.class);
        verifyKey.setAccessible(true);
        Assert.assertEquals(Boolean.TRUE, verifyKey.invoke(handler, API_KEY));
        Assert.assertEquals(Boolean.FALSE, verifyKey.invoke(handler, "wrong-key"));
        Assert.assertEquals(Boolean.FALSE, verifyKey.invoke(handler, new Object[]{null}));
    }

    @Test
    public void auth_auditLog_recordsIpAndPath_neverKey() throws Exception {
        //定案 §5.1：审计日志记来源 IP/路径、不记 key——抓 handler 的 INFO 日志断言
        Logger logger = (Logger) org.slf4j.LoggerFactory.getLogger(AdminApiKeyAuthHandler.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.setLevel(Level.INFO);
        logger.addAppender(appender);
        try {
            http("GET", "/admin/routes", null, "another-wrong-key");
            http("GET", "/admin/routes", null, API_KEY);
            List<ILoggingEvent> events = appender.list;
            Assert.assertFalse("审计日志必须有记录", events.isEmpty());
            boolean sawReject = false;
            boolean sawAccept = false;
            for (ILoggingEvent event : events) {
                String msg = event.getFormattedMessage();
                Assert.assertFalse("任何日志都不得出现 API key 内容：" + msg, msg.contains(API_KEY));
                if (msg.contains("auth = fail")) {
                    sawReject = true;
                    Assert.assertTrue("拒绝审计必须记来源 IP：" + msg, msg.contains("127.0.0.1"));
                    Assert.assertTrue("拒绝审计必须记路径：" + msg, msg.contains("/admin/routes"));
                }
                if (msg.contains("auth = ok")) {
                    sawAccept = true;
                }
            }
            Assert.assertTrue("错 key 请求应有拒绝审计", sawReject);
            Assert.assertTrue("正确 key 请求应有通过审计", sawAccept);
        } finally {
            logger.detachAppender(appender);
        }
    }

    // ==================================================================================
    // PUT → GET：路由落地 + loaded=true + 密码零输出 + 两阶段认证真实跑通
    // ==================================================================================

    @Test
    public void putThenGet_loadedTrue_passwordNeverInOutput() throws Exception {
        fakeRedis.addUser("slot-a", "slot-pass-a", set("ping", "get"), set("select"));
        //清掉前序测试探针连接的残留记录，本用例的序列断言只看自己这次 PUT 的建连验证
        drainRecordedCommands();

        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":3,"
                + "\"slotUser\":\"slot-a\",\"slotPassword\":\"slot-pass-a\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        HttpResponse<String> put = http("PUT", "/admin/routes/slot-a", body, API_KEY);
        Assert.assertEquals("合法路由 PUT 必须 200（持久化+加载+建连验证全过）", 200, put.statusCode());

        //PUT 的建连验证必须真实跑两阶段认证：AUTH(helper) -> PING -> SELECT(路由 db) -> AUTH(slot)
        FakeAclRedisServer.RecordedCommand c1 = fakeRedis.awaitCommand(3000);
        Assert.assertEquals("AUTH", c1.getName());
        Assert.assertEquals(Arrays.asList(HELPER_USER, HELPER_PASS), c1.getArgs());
        Assert.assertEquals(true, c1.isAuthSuccess());
        FakeAclRedisServer.RecordedCommand c2 = fakeRedis.awaitCommand(1000);
        Assert.assertEquals("PING", c2.getName());
        Assert.assertEquals(HELPER_USER, c2.getUser());
        FakeAclRedisServer.RecordedCommand c3 = fakeRedis.awaitCommand(1000);
        Assert.assertEquals("SELECT", c3.getName());
        Assert.assertEquals("SELECT 的 db 必须是路由固定 db=3", "3", c3.getArgs().get(0));
        Assert.assertEquals(HELPER_USER, c3.getUser());
        FakeAclRedisServer.RecordedCommand c4 = fakeRedis.awaitCommand(1000);
        Assert.assertEquals("AUTH", c4.getName());
        Assert.assertEquals(Arrays.asList("slot-a", "slot-pass-a"), c4.getArgs());
        Assert.assertEquals(true, c4.isAuthSuccess());

        HttpResponse<String> get = http("GET", "/admin/routes", null, API_KEY);
        Assert.assertEquals(200, get.statusCode());
        Assert.assertTrue("GET 必须列出该路由 slotId", get.body().contains("\"slotId\":\"slot-a\""));
        Assert.assertTrue("GET 必须回显 db", get.body().contains("\"db\":3"));
        Assert.assertTrue("PUT 成功后 loaded 必须为 true", get.body().contains("\"loaded\":true"));
        //密码零输出：GET 报文里不得出现任何密码字段值
        Assert.assertFalse("GET 输出不得包含 slot 密码", get.body().contains("slot-pass-a"));
        Assert.assertFalse("GET 输出不得包含 helper 密码", get.body().contains(HELPER_PASS));
        Assert.assertFalse("GET 输出不得有密码键", get.body().contains("slotPassword"));
    }

    @Test
    public void duplicatePut_sameBody_200() throws Exception {
        fakeRedis.addUser("slot-dup", "slot-pass-dup", set("ping", "get"), set("select"));
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":2,"
                + "\"slotUser\":\"slot-dup\",\"slotPassword\":\"slot-pass-dup\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-dup", body, API_KEY).statusCode());
        Assert.assertEquals("重复 PUT 同 body 必须 200", 200,
                http("PUT", "/admin/routes/slot-dup", body, API_KEY).statusCode());
    }

    // ==================================================================================
    // PUT 失败路径：后端不可达 502（路由不落地）、格式非法 409、slot 密码错误 502
    // ==================================================================================

    @Test
    public void putBackendUnreachable_502_routeNotPersisted() throws Exception {
        //找一个必然没有监听的端口：起一个 ServerSocket 占住再关掉，端口大概率仍空闲
        int deadPort;
        try (java.net.ServerSocket sock = new java.net.ServerSocket()) {
            sock.bind(new java.net.InetSocketAddress("127.0.0.1", 0));
            deadPort = sock.getLocalPort();
        }
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + deadPort + "\",\"db\":3,"
                + "\"slotUser\":\"slot-502\",\"slotPassword\":\"slot-pass-502\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        HttpResponse<String> put = http("PUT", "/admin/routes/slot-502", body, API_KEY);
        Assert.assertEquals("后端建连失败必须 502", 502, put.statusCode());

        //路由不落地：GET 不出现，store 目录也没有持久化文件
        HttpResponse<String> get = http("GET", "/admin/routes", null, API_KEY);
        Assert.assertFalse("502 后路由不得出现在 GET 输出", get.body().contains("slot-502"));
        Assert.assertFalse("502 后 store 不得留下持久化文件",
                Files.exists(storeDir.resolve("route-slot-502.properties")));
    }

    @Test
    public void putInvalidFormat_409() throws Exception {
        //helperUser 配了 helperPassword 没配 = 配置错误
        String halfHelper = "{\"backendUrl\":\"redis://127.0.0.1:6379\",\"db\":3,"
                + "\"slotUser\":\"slot-409\",\"slotPassword\":\"x\","
                + "\"helperUser\":\"" + HELPER_USER + "\"}";
        Assert.assertEquals("helper 凭证只配一边必须 409", 409,
                http("PUT", "/admin/routes/slot-409", halfHelper, API_KEY).statusCode());
        Assert.assertFalse(Files.exists(storeDir.resolve("route-slot-409.properties")));

        //backendUrl 不是合法的 standalone redis 地址
        String badUrl = "{\"backendUrl\":\"not-a-redis-url\",\"db\":3,"
                + "\"slotUser\":\"u\",\"slotPassword\":\"p\"}";
        HttpResponse<String> badUrlResp = http("PUT", "/admin/routes/slot-409b", badUrl, API_KEY);
        Assert.assertEquals("backendUrl 非法必须 409", 409, badUrlResp.statusCode());
        Assert.assertFalse("409 报文不得回显 backendUrl 原文（可能内嵌凭证）",
                badUrlResp.body().contains("not-a-redis-url"));

        //缺 slotPassword
        String noPass = "{\"backendUrl\":\"redis://127.0.0.1:6379\",\"db\":3,\"slotUser\":\"u\"}";
        Assert.assertEquals("缺 slotPassword 必须 409", 409,
                http("PUT", "/admin/routes/slot-409c", noPass, API_KEY).statusCode());

        //非法 slotId（会被拿去做文件名，必须限定字符集）——单段但含非法字符
        Assert.assertEquals("非法 slotId 必须 409", 409,
                http("PUT", "/admin/routes/slot.x", noPass, API_KEY).statusCode());
        //多段路径不匹配任何路由形态，404（不会写到任何文件）
        Assert.assertEquals("多段路径 404", 404,
                http("PUT", "/admin/routes/../escape", noPass, API_KEY).statusCode());
    }

    @Test
    public void putWrongSlotPassword_502_validationRunsRealAuth() throws Exception {
        fakeRedis.addUser("slot-bad", "real-pass", set("ping", "get"), set("select"));
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":3,"
                + "\"slotUser\":\"slot-bad\",\"slotPassword\":\"wrong-pass\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        HttpResponse<String> put = http("PUT", "/admin/routes/slot-bad", body, API_KEY);
        Assert.assertEquals("slot 密码错误 = 建连验证失败 = 502", 502, put.statusCode());
        Assert.assertFalse("验证失败的路由不得落地",
                http("GET", "/admin/routes", null, API_KEY).body().contains("slot-bad"));
    }

    // ==================================================================================
    // DELETE：幂等
    // ==================================================================================

    @Test
    public void deleteIdempotent() throws Exception {
        fakeRedis.addUser("slot-del", "slot-pass-del", set("ping", "get"), set("select"));
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":1,"
                + "\"slotUser\":\"slot-del\",\"slotPassword\":\"slot-pass-del\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-del", body, API_KEY).statusCode());

        Assert.assertEquals("删除存在的路由必须 200", 200,
                http("DELETE", "/admin/routes/slot-del", null, API_KEY).statusCode());
        Assert.assertFalse("删除后 GET 不得再出现",
                http("GET", "/admin/routes", null, API_KEY).body().contains("\"slotId\":\"slot-del\""));
        Assert.assertFalse("删除后持久化文件必须清掉",
                Files.exists(storeDir.resolve("route-slot-del.properties")));

        Assert.assertEquals("删不存在的 slotId 也必须 200（幂等）", 200,
                http("DELETE", "/admin/routes/slot-del", null, API_KEY).statusCode());
        Assert.assertEquals("幂等删除后再删别的不存在 slot 仍 200", 200,
                http("DELETE", "/admin/routes/never-existed", null, API_KEY).statusCode());
    }

    // ==================================================================================
    // validate 探针
    // ==================================================================================

    @Test
    public void validateProbe_matchAndMismatch() throws Exception {
        fakeRedis.addUser("slot-v", "slot-pass-v", set("ping", "get", "set"), set("select"));
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":3,"
                + "\"slotUser\":\"slot-v\",\"slotPassword\":\"slot-pass-v\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-v", body, API_KEY).statusCode());
        drainRecordedCommands();

        fakeRedis.seedValue(3, "probe-key-1", "probe-value-1");
        //预置值只进了 db=3，其他 db 拿不到——探针必须落在路由 db 上
        HttpResponse<String> ok = http("POST", "/admin/routes/slot-v/validate",
                "{\"probeKey\":\"probe-key-1\",\"expectedValue\":\"probe-value-1\"}", API_KEY);
        Assert.assertEquals("探针值匹配必须 200", 200, ok.statusCode());

        HttpResponse<String> mismatch = http("POST", "/admin/routes/slot-v/validate",
                "{\"probeKey\":\"probe-key-1\",\"expectedValue\":\"other-value\"}", API_KEY);
        Assert.assertEquals("探针值不匹配必须 502", 502, mismatch.statusCode());

        HttpResponse<String> missing = http("POST", "/admin/routes/never-existed/validate",
                "{\"probeKey\":\"k\",\"expectedValue\":\"v\"}", API_KEY);
        Assert.assertEquals("validate 不存在的路由必须 404", 404, missing.statusCode());
    }

    // ==================================================================================
    // rediss:// 后端：路由加载直取 StoredRoute 凭证（曾经 Resource 盲转 RedisResource 会 CCE → 500）
    // ==================================================================================

    @Test
    public void redissBackend_routeLoads_credentialsReachAuthMap_noCCE() throws Exception {
        //fake server 是明文，不真起 TLS——建连验证走不通是预期；本用例钉的是：
        //①buildResource 对 rediss 后端产出 RedissResource（TLS 语义不丢）；
        //②updateRoute 不再 CCE（凭证直取 StoredRoute，不经过 Resource 反提）；
        //③slotUser/slotPassword 正确进认证表、路由经 getRouteConfig 进入运行时。
        RouteStore.StoredRoute route = new RouteStore.StoredRoute(
                "rediss://127.0.0.1:" + fakeRedis.getPort(), 5,
                "slot-secure", "slot-pass-secure", HELPER_USER, HELPER_PASS);
        Resource resource = AdminRouteConfProvider.buildResource(route);
        Assert.assertTrue("rediss 后端必须产出 RedissResource", resource instanceof RedissResource);
        RedissResource rediss = (RedissResource) resource;
        Assert.assertEquals("slot-secure", rediss.getUserName());
        Assert.assertEquals("slot-pass-secure", rediss.getPassword());
        Assert.assertEquals(5, rediss.getDb());

        //曾经这里抛 ClassCastException（slotUserOf 盲转 (RedisResource)）→ PUT 500
        provider.updateRoute("slot-secure", route, resource);

        ClientIdentity identity = provider.auth("slot-secure", "slot-pass-secure");
        Assert.assertTrue("rediss 路由的 slot 凭证必须命中认证", identity.isPass());
        Assert.assertEquals("bid 恒为 1", AdminRouteConfProvider.BID, identity.getBid().longValue());
        Assert.assertEquals("bgroup 必须是 slotId", "slot-secure", identity.getBgroup());
        Assert.assertEquals("rediss 路由必须经 getRouteConfig 进入运行时", resource.getUrl(),
                provider.getRouteConfig(AdminRouteConfProvider.BID, "slot-secure"));
        Assert.assertTrue(provider.isLoaded("slot-secure"));

        //buildAddr 对 rediss 同样正确提取（host/port/db/helper 齐全，供建连验证/探针用）
        RedisConnectionAddr addr = AdminRouteConfProvider.buildAddr(route);
        Assert.assertEquals("127.0.0.1", addr.getHost());
        Assert.assertEquals(fakeRedis.getPort(), addr.getPort());
        Assert.assertEquals(5, addr.getDb());
        Assert.assertTrue(addr.hasHelperCredentials());
        Assert.assertEquals(HELPER_USER, addr.getHelperUserName());
    }

    // ==================================================================================
    // 凭证轮换：同 slotId 换密码后旧凭证必须撤销（曾经旧 key 残留在认证表 + map 无界增长）
    // ==================================================================================

    @Test
    public void putRotateCredentials_oldAuthRevoked_newAuthWorks() throws Exception {
        fakeRedis.addUser("slot-rot", "pass-a", set("ping", "get"), set("select"));
        String bodyA = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":3,"
                + "\"slotUser\":\"slot-rot\",\"slotPassword\":\"pass-a\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-rot", bodyA, API_KEY).statusCode());
        Assert.assertTrue("轮换前旧凭证必须命中", provider.auth("slot-rot", "pass-a").isPass());

        //后端密码先轮换（真实轮换顺序），再 PUT 新凭证
        fakeRedis.addUser("slot-rot", "pass-b", set("ping", "get"), set("select"));
        String bodyB = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":3,"
                + "\"slotUser\":\"slot-rot\",\"slotPassword\":\"pass-b\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-rot", bodyB, API_KEY).statusCode());

        Assert.assertFalse("轮换后旧凭证必须撤销（不得再命中路由）",
                provider.auth("slot-rot", "pass-a").isPass());
        ClientIdentity newIdentity = provider.auth("slot-rot", "pass-b");
        Assert.assertTrue("新凭证必须命中", newIdentity.isPass());
        Assert.assertEquals("slot-rot", newIdentity.getBgroup());
        Assert.assertEquals("删除路由必须 200", 200,
                http("DELETE", "/admin/routes/slot-rot", null, API_KEY).statusCode());
        Assert.assertFalse("DELETE 后新凭证也不得再命中", provider.auth("slot-rot", "pass-b").isPass());
    }

    // ==================================================================================
    // RouteStore 读失败：GET 返回旧配置 + 日志 ERROR（不 500 不清空）
    // ==================================================================================

    @Test
    public void storeReadFailure_getReturnsOldConfig_logsError_neverClears() throws Exception {
        fakeRedis.addUser("slot-rf", "slot-pass-rf", set("ping", "get"), set("select"));
        String body = "{\"backendUrl\":\"redis://127.0.0.1:" + fakeRedis.getPort() + "\",\"db\":4,"
                + "\"slotUser\":\"slot-rf\",\"slotPassword\":\"slot-pass-rf\","
                + "\"helperUser\":\"" + HELPER_USER + "\",\"helperPassword\":\"" + HELPER_PASS + "\"}";
        Assert.assertEquals(200, http("PUT", "/admin/routes/slot-rf", body, API_KEY).statusCode());

        //持久化文件必须 0600（创建瞬间即收紧，不留 umask 默认 644 的可读窗口）；非 POSIX fs 跳过
        try {
            Set<java.nio.file.attribute.PosixFilePermission> perms =
                    Files.getPosixFilePermissions(storeDir.resolve("route-slot-rf.properties"));
            Assert.assertEquals("持久化文件必须是 0600",
                    java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"), perms);
        } catch (UnsupportedOperationException e) {
            //expected on non-posix fs
        }

        Logger storeLogger = (Logger) org.slf4j.LoggerFactory.getLogger(RouteStore.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        storeLogger.setLevel(Level.ERROR);
        storeLogger.addAppender(appender);
        store.readFailure = true;
        try {
            HttpResponse<String> get = http("GET", "/admin/routes", null, API_KEY);
            Assert.assertEquals("读失败绝不 500", 200, get.statusCode());
            Assert.assertTrue("读失败必须返回旧配置（不清空）", get.body().contains("\"slotId\":\"slot-rf\""));

            boolean sawError = false;
            for (ILoggingEvent event : appender.list) {
                if (event.getLevel() == Level.ERROR) {
                    sawError = true;
                }
            }
            Assert.assertTrue("读失败必须打 ERROR 日志", sawError);
        } finally {
            storeLogger.detachAppender(appender);
            store.readFailure = false;
        }

        //恢复后 GET 一切正常
        Assert.assertEquals(200, http("GET", "/admin/routes", null, API_KEY).statusCode());
    }

    // ==================================================================================
    // 启动无可读配置拒启动
    // ==================================================================================

    @Test
    public void startupWithUnreadableStore_refusesToStart() throws Exception {
        Path corruptDir = Files.createTempDirectory("route-admin-corrupt-store");
        Path file = corruptDir.resolve("route-corrupt.properties");
        //能读但内容残缺（缺必填键）：宁可拒启动也不能带着空路由表跑起来（空 = 把所有路由静默删掉）
        Files.write(file, "db=not-used-alone\n".getBytes(StandardCharsets.UTF_8));
        try {
            new RouteStore(corruptDir);
            Assert.fail("store 内容不可解析时构造必须抛异常（拒启动）");
        } catch (IllegalStateException expected) {
            //expected：报错并指出是哪个文件
            Assert.assertTrue(expected.getMessage().contains("route-corrupt.properties"));
        }

        //目录存在但路由文件是目录（读取必然失败）同样拒启动
        Files.delete(file);
        Files.createDirectory(file);
        try {
            new RouteStore(corruptDir);
            Assert.fail("store 文件不可读时构造必须抛异常（拒启动）");
        } catch (IllegalStateException expected) {
            //expected
        }

        //对照：空目录（首次启动，没有任何路由）是合法形态，可以启动
        Path emptyDir = Files.createTempDirectory("route-admin-empty-store");
        RouteStore emptyStore = new RouteStore(emptyDir);
        Assert.assertTrue("空 store 启动后路由表为空", emptyStore.getAll().isEmpty());
    }

    // ==================================================================================
    // 测试辅助
    // ==================================================================================

    private HttpResponse<String> http(String method, String path, String body, String apiKey) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + adminPort + path))
                .timeout(java.time.Duration.ofSeconds(60));
        if (apiKey != null) {
            builder.header("X-Admin-API-Key", apiKey);
        }
        builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    //裸 socket 抓完整 HTTP 响应字节（服务端 Connection: close，读到流结束即完整报文）
    private byte[] rawHttp(String request) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", adminPort)) {
            socket.setSoTimeout(10000);
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            InputStream in = socket.getInputStream();
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            byte[] b = new byte[4096];
            int n;
            while ((n = in.read(b)) >= 0) {
                buf.write(b, 0, n);
            }
            return buf.toByteArray();
        }
    }

    private boolean startsWithStatus(byte[] response, String status) {
        String head = new String(response, 0, Math.min(response.length, 64), StandardCharsets.ISO_8859_1);
        return head.contains(" " + status + " ");
    }

    private static byte[] readClassBytes(Class<?> clazz) throws IOException {
        String name = clazz.getSimpleName() + ".class";
        try (InputStream in = clazz.getResourceAsStream(name)) {
            Assert.assertNotNull("应能读到类文件字节：" + name, in);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) > 0) {
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        }
    }

    //清空 fake redis 已录命令队列（前序测试的探针连接残留），保证序列断言只看本次
    private static void drainRecordedCommands() throws InterruptedException {
        while (fakeRedis.awaitCommand(50) != null) {
            //drain
        }
    }

    private static Set<String> set(String... items) {
        return new HashSet<>(Arrays.asList(items));
    }
}
