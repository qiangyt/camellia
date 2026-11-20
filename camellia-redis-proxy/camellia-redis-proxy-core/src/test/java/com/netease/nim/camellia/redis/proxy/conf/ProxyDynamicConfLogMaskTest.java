package com.netease.nim.camellia.redis.proxy.conf;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 动态配置变更日志的敏感键脱敏测试（终审 Critical-1 泄漏点 ①）：
 * {@code ProxyDynamicConf.reload} 在配置变化时把整个 newConf 打进 info 日志——
 * 原样打会把 {@code admin.api.key} 的值带出来。修复后日志里敏感键的值必须是 {@code ***}，
 * 其余键原样保留（可观测性不缩水）。
 *
 * <p>驱动方式：反射替换静态 {@code loader}（返回带 admin.api.key 的新配置）后调用
 * {@code reload()}，ListAppender 抓日志断言；结束前把 {@code loader}/{@code conf} 静态字段
 * 原样恢复，不污染同 JVM 的其他测试（如 EvalGateRouteTest 依赖 ProxyDynamicConf 默认值）。
 */
public class ProxyDynamicConfLogMaskTest {

    private static final String SECRET = "super-secret-admin-key";

    private ListAppender<ILoggingEvent> appender;
    private Logger logger;
    private Object previousLoader;
    private Map<String, String> previousConf;
    private Field loaderField;
    private Field confField;

    @Before
    public void attachAppenderAndSnapshotStatics() throws Exception {
        logger = (Logger) LoggerFactory.getLogger(ProxyDynamicConf.class);
        appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.INFO);
        loaderField = ProxyDynamicConf.class.getDeclaredField("loader");
        loaderField.setAccessible(true);
        previousLoader = loaderField.get(null);
        confField = ProxyDynamicConf.class.getDeclaredField("conf");
        confField.setAccessible(true);
        previousConf = (Map<String, String>) confField.get(null);
    }

    @After
    public void restoreStaticsAndDetachAppender() throws Exception {
        loaderField.set(null, previousLoader);
        confField.set(null, previousConf);
        logger.detachAppender(appender);
    }

    @Test
    public void reloadLogsMaskedAdminApiKey() throws Exception {
        //当前 conf 是空 map（快照恢复原值，测试内以确定状态起跑）
        confField.set(null, new HashMap<>());
        //loader 返回一份带敏感键与普通键的新配置——与当前 conf 不同，触发 updated 日志
        Map<String, String> newConf = new LinkedHashMap<>();
        newConf.put("admin.api.key", SECRET);
        newConf.put("dynamic.conf.reload.interval.seconds", "600");
        loaderField.set(null, loaderReturning(newConf));

        ProxyDynamicConf.reload();

        String updatedLog = findUpdatedLog();
        Assert.assertNotNull("配置变化必须打出 updated 日志", updatedLog);
        Assert.assertFalse("日志不得包含 admin.api.key 原值", updatedLog.contains(SECRET));
        Assert.assertTrue("敏感键的值必须置换为 ***", updatedLog.contains("admin.api.key=***"));
        //其余键原样保留（不整 map 藏掉）
        Assert.assertTrue("普通键原样保留", updatedLog.contains("dynamic.conf.reload.interval.seconds=600"));
    }

    @Test
    public void reloadLogsMaskedAdminApiKey_caseInsensitiveKey() throws Exception {
        confField.set(null, new HashMap<>());
        Map<String, String> newConf = new LinkedHashMap<>();
        newConf.put("ADMIN.API.KEY", SECRET);
        loaderField.set(null, loaderReturning(newConf));

        ProxyDynamicConf.reload();

        String updatedLog = findUpdatedLog();
        Assert.assertNotNull(updatedLog);
        Assert.assertFalse("键名大小写不同的敏感键同样必须脱敏", updatedLog.contains(SECRET));
        Assert.assertTrue(updatedLog.contains("ADMIN.API.KEY=***"));
    }

    @Test
    public void maskConfForLog_onlyTouchesSensitiveKeys() {
        //脱敏视图本体：敏感键置 ***、其余键值不动、原 map 不被修改
        Map<String, String> conf = new LinkedHashMap<>();
        conf.put("admin.api.key", SECRET);
        conf.put("some.plain.key", "plain-value");
        Map<String, String> masked = ProxyDynamicConf.maskConfForLog(conf);
        Assert.assertEquals("***", masked.get("admin.api.key"));
        Assert.assertEquals("plain-value", masked.get("some.plain.key"));
        Assert.assertEquals("原 map 不被修改", SECRET, conf.get("admin.api.key"));
    }

    // ==================================================================================
    // 测试辅助
    // ==================================================================================

    private static ProxyDynamicConfLoader loaderReturning(Map<String, String> conf) {
        return new ProxyDynamicConfLoader() {
            @Override
            public void init(Map<String, String> initConf) {
            }

            @Override
            public Map<String, String> load() {
                return conf;
            }
        };
    }

    private String findUpdatedLog() {
        List<ILoggingEvent> events = appender.list;
        for (int i = events.size() - 1; i >= 0; i--) {
            ILoggingEvent event = events.get(i);
            if (event.getFormattedMessage().contains("ProxyDynamicConf updated")) {
                return event.getFormattedMessage();
            }
        }
        return null;
    }
}
