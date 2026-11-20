package com.netease.nim.camellia.redis.proxy.upstream.connection;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.netease.nim.camellia.redis.proxy.conf.CamelliaServerProperties;
import com.netease.nim.camellia.redis.proxy.conf.ServerConf;
import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

/**
 * 建连失败/连接停止路径的 slot 密码脱敏测试（终审 Critical-1 泄漏点 ②③）：
 * <ul>
 *   <li>② {@code RedisConnectionHub.get} 建连不可用（fastFail 路径，确定性触发）时的
 *       "get RedisConnection fail, url = ..." 与 FastFailStats 的 key 日志——url 含
 *       slotUser:slotPassword，修复后必须经 PasswordMaskUtils.maskAddr 脱敏；</li>
 *   <li>③ 同一路径里 {@code RedisConnection._stop} 对未启动连接输出的
 *       "&lt;url&gt; stop, grace = ..." 同款脱敏；</li>
 *   <li>真实建连失败形态：连不可达端口（127.0.0.1:1，连接拒绝），异步失败回调与断连停止的全部
 *       日志（connectionName 本就脱敏、异常路径不得回退到原始 addr）都不含 slot 密码。</li>
 * </ul>
 *
 * <p>日志抓取形态：ErrorLogCollector 的 2 参 collect 走批量合并（10s 定时刷出）——测试里反射调用
 * 私有 {@code print()} 立即刷出，保证断言确定性；直打路径（logger.error）由 ListAppender 直接捕获。
 */
public class ConnectionLogMaskTest {

    private static final String SLOT_USER = "slot-logmask";
    private static final String SLOT_PASS = "slot-secret-pass";

    private static EventLoopGroup eventLoopGroup;

    private final List<ListAppender<ILoggingEvent>> appenders = new ArrayList<>();

    @BeforeClass
    public static void initFixture() {
        //RedisConnection 字段初始化依赖 ServerConf 的 QueueFactory（与 TwoPhaseAuthTest 同款最小初始化）
        ServerConf.init(new CamelliaServerProperties(), -1, "connection-log-mask-test", null);
        eventLoopGroup = new NioEventLoopGroup(1);
    }

    @AfterClass
    public static void destroyFixture() {
        if (eventLoopGroup != null) {
            eventLoopGroup.shutdownGracefully();
        }
    }

    @Before
    public void attachAppenders() {
        //抓全三类日志出口：ErrorLogCollector（批量+直打）、RedisConnection、RedisConnectionHub
        for (Class<?> clazz : new Class<?>[]{ErrorLogCollector.class, RedisConnection.class, RedisConnectionHub.class}) {
            Logger logger = (Logger) LoggerFactory.getLogger(clazz);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            logger.setLevel(Level.INFO);
            appenders.add(appender);
        }
    }

    @After
    public void detachAppenders() {
        for (int i = 0; i < appenders.size(); i++) {
            Class<?> clazz = new Class<?>[]{ErrorLogCollector.class, RedisConnection.class, RedisConnectionHub.class}[i];
            ((Logger) LoggerFactory.getLogger(clazz)).detachAppender(appenders.get(i));
        }
        appenders.clear();
    }

    // ==================================================================================
    // ②③ hub 建连不可用路径（fastFail 确定性触发）
    // ==================================================================================

    @Test
    public void hubGetFail_fastFailRoute_logsMaskedUrl() throws Exception {
        RedisConnectionHub hub = RedisConnectionHub.getInstance();
        hub.init();
        int port = 15432 + (int) (System.nanoTime() % 1000);//不会真正建连（fastFail 拦截），端口只求唯一
        RedisConnectionAddr addr = new RedisConnectionAddr("127.0.0.1", port, SLOT_USER, SLOT_PASS, false, 0, false);

        //预埋失败计数越阈值：让 start() 的 fastFail 判定直接命中（status=INVALID、channel=null，
        //随后 hub.get 的 stop() 走 _stop 的「未启动连接」收集分支——泄漏点 ③ 的真实触发形态）
        FastFailStats stats = hubFastFailStats(hub);
        int threshold = stats.getFailCountThreshold();
        for (int i = 0; i <= threshold; i++) {
            stats.incrFail(addr.getUrl());
        }

        RedisConnection connection = hub.get(null, null, addr);
        flushErrorLogCollector();

        Assert.assertNull("fastFail 命中时 get 必须返回 null", connection);
        String failLog = findLog("get RedisConnection fail");
        Assert.assertNotNull("建连不可用必须打出 fail 日志", failLog);
        Assert.assertFalse("② get fail 日志不得含 slot 密码", failLog.contains(SLOT_PASS));
        Assert.assertTrue("② get fail 日志必须是脱敏后的 url", failLog.contains(SLOT_USER + ":****"));

        String stopLog = findLog("stop, grace = ");
        Assert.assertNotNull("未启动连接的停止路径必须留痕", stopLog);
        Assert.assertFalse("③ stop 日志不得含 slot 密码", stopLog.contains(SLOT_PASS));
        Assert.assertTrue("③ stop 日志必须是脱敏后的 url", stopLog.contains(SLOT_USER + ":****"));

        //FastFailStats 的 fastFail key 日志同族脱敏（终审 Critical-1 同类泄漏点）
        String fastFailLog = findLog("immediate return null, key = ");
        Assert.assertNotNull(fastFailLog);
        Assert.assertFalse("FastFailStats 日志不得含 slot 密码", fastFailLog.contains(SLOT_PASS));

        //整体兜底：三条出口的全部日志事件都不含 slot 密码
        assertNoLogContainsPassword();
    }

    // ==================================================================================
    // 真实建连失败：连不可达端口（连接拒绝）
    // ==================================================================================

    @Test
    public void connectRefused_allLogsFreeOfSlotPassword() throws Exception {
        RedisConnectionConfig config = new RedisConnectionConfig();
        config.setHost("127.0.0.1");
        config.setPort(1);//连接拒绝，异步失败回调立即触发
        config.setUserName(SLOT_USER);
        config.setPassword(SLOT_PASS);
        config.setEventLoop(eventLoopGroup.next());
        config.setHeartbeatIntervalSeconds(-1);
        config.setHeartbeatTimeoutMillis(-1L);
        config.setConnectTimeoutMillis(3000);
        config.setCloseIdleConnection(false);
        config.setTcpNoDelay(true);
        config.setSoKeepalive(true);
        config.setSoSndbuf(64 * 1024);
        config.setSoRcvbuf(64 * 1024);
        config.setWriteBufferWaterMarkLow(32 * 1024);
        config.setWriteBufferWaterMarkHigh(64 * 1024);
        config.setFastFailStats(new FastFailStats(100, 60000L));

        RedisConnection connection = new RedisConnection(config);
        connection.start();
        //等连接拒绝落地（状态翻 INVALID + closeFuture 的 stop 链跑完）
        long deadline = System.currentTimeMillis() + 10000;
        while (System.currentTimeMillis() < deadline && connection.getStatus() != RedisConnectionStatus.INVALID) {
            Thread.sleep(20);
        }
        Assert.assertEquals("不可达端口必须以 INVALID 收场", RedisConnectionStatus.INVALID, connection.getStatus());
        connection.stop();
        flushErrorLogCollector();

        //建连失败路径的全部日志（connectionName 脱敏 + 异常路径）不得含 slot 密码
        String connectFail = findLog("connect fail");
        Assert.assertNotNull("建连失败必须留痕", connectFail);
        assertNoLogContainsPassword();
    }

    // ==================================================================================
    // 测试辅助
    // ==================================================================================

    private static FastFailStats hubFastFailStats(RedisConnectionHub hub) throws Exception {
        Field field = RedisConnectionHub.class.getDeclaredField("fastFailStats");
        field.setAccessible(true);
        return (FastFailStats) field.get(hub);
    }

    //ErrorLogCollector 的 2 参 collect 走批量 map（10s 定时刷出）——测试里反射立即刷出，断言确定性
    private static void flushErrorLogCollector() throws Exception {
        Method print = ErrorLogCollector.class.getDeclaredMethod("print");
        print.setAccessible(true);
        print.invoke(null);
    }

    private String findLog(String keyword) {
        for (ListAppender<ILoggingEvent> appender : appenders) {
            for (ILoggingEvent event : appender.list) {
                if (event.getFormattedMessage().contains(keyword)) {
                    return event.getFormattedMessage();
                }
            }
        }
        return null;
    }

    private void assertNoLogContainsPassword() {
        for (ListAppender<ILoggingEvent> appender : appenders) {
            for (ILoggingEvent event : appender.list) {
                Assert.assertFalse("日志不得含 slot 密码: " + event.getFormattedMessage(),
                        event.getFormattedMessage().contains(SLOT_PASS));
            }
        }
    }
}
