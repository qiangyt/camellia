package com.netease.nim.camellia.redis.proxy.conf;

import com.netease.nim.camellia.redis.proxy.command.QueueFactory;
import com.netease.nim.camellia.redis.proxy.enums.ProxyMode;
import com.netease.nim.camellia.redis.proxy.plugin.DefaultBeanFactory;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyBeanFactory;
import com.netease.nim.camellia.redis.proxy.util.BeanInitUtils;
import com.netease.nim.camellia.redis.proxy.util.ConfigInitUtil;

import java.util.HashSet;
import java.util.Set;

/**
 * Created by caojiajun on 2026/2/9
 */
public class ServerConf {

    private static int port;
    private static String applicationName = "camellia-redis-proxy";
    private static ProxyBeanFactory proxyBeanFactory = new DefaultBeanFactory();
    private static QueueFactory queueFactory;
    private static String password;
    private static String cportPassword;

    public static void init(CamelliaServerProperties serverProperties, int port, String applicationName, ProxyBeanFactory proxyBeanFactory) {
        if (port > 0) {
            ServerConf.port = port;
        }
        if (applicationName != null) {
            ServerConf.applicationName = applicationName;
        }
        if (proxyBeanFactory != null) {
            ServerConf.proxyBeanFactory = proxyBeanFactory;
        }
        //
        ProxyDynamicConfLoader confLoader;
        String className = serverProperties.getProxyDynamicConfLoaderClassName();
        if (className != null) {
            confLoader = (ProxyDynamicConfLoader) ServerConf.proxyBeanFactory.getBean(BeanInitUtils.parseClass(className));
        } else {
            confLoader = new FileBasedProxyDynamicConfLoader();
        }
        ProxyDynamicConf.init(serverProperties.getConfig(), confLoader);
        //
        password = ProxyDynamicConf.getString("password", null);
        cportPassword = ProxyDynamicConf.getString("cport.password", null);
        queueFactory = ConfigInitUtil.initQueueFactory();
    }

    public static String getApplicationName() {
        return ProxyDynamicConf.getString("application.name", applicationName);
    }

    public static int port() {
        return ProxyDynamicConf.getInt("port", port);
    }

    public static int consolePort() {
        return ProxyDynamicConf.getInt("console.port", Constants.Server.consolePort);
    }

    public static int cport() {
        return ProxyDynamicConf.getInt("cport", -1);
    }

    public static int tlsPort() {
        return ProxyDynamicConf.getInt("tls.port", -1);
    }

    public static int httpPort() {
        return ProxyDynamicConf.getInt("http.port", -1);
    }

    /**
     * 管理 API 端口（fork 补丁，kailash 集成形态专用，配置键 admin.port）。
     * 语义：AdminApiServer 被装配即代表管理面启用，此时 admin.port <= 0 = 配置错误 → 装配方拒启动；
     * 不装配则本键无消费方（纯代理形态向后兼容）。端口只应暴露给栈网络。
     */
    public static int adminPort() {
        return ProxyDynamicConf.getInt("admin.port", -1);
    }

    /**
     * 管理 API 的路由存储目录（配置键 admin.route.store.dir）。
     * 目录下每个 slotId 一个私有格式文件，由 RouteStore 读写；目录不存在会在 RouteStore 构造时创建。
     */
    public static String adminRouteStoreDir() {
        return ProxyDynamicConf.getString("admin.route.store.dir", null);
    }

    /**
     * 管理 API 的认证 key（配置键 admin.api.key），请求头 X-Admin-API-Key 与它做常数时间比较。
     * 管理面启用时为空 = 配置错误 → 拒启动；key 内容不进任何日志。
     */
    public static String adminApiKey() {
        return ProxyDynamicConf.getString("admin.api.key", null);
    }

    public static String udsPath() {
        return ProxyDynamicConf.getString("uds.path", null);
    }

    public static String password() {
        return password;
    }

    public static String cportPassword() {
        return cportPassword;
    }

    public static ProxyMode proxyMode() {
        return ProxyMode.valueOf(ProxyDynamicConf.getString("proxy.mode", ProxyMode.standalone.name()));
    }

    public static boolean isProxyProtocolEnable() {
        return ProxyDynamicConf.getBoolean("proxy.protocol.enable", false);
    }

    public static Set<Integer> proxyProtocolPorts(int port, int tlsPort) {
        Set<Integer> set = new HashSet<>();
        String ports = ProxyDynamicConf.getString("proxy.protocol.ports", null);
        if (ports == null || ports.trim().isEmpty()) {
            if (port > 0) {
                set.add(port);
            }
            if (tlsPort > 0) {
                set.add(tlsPort);
            }
        } else {
            String[] split = ports.trim().split(",");
            for (String str : split) {
                if (port > 0 && str.trim().equalsIgnoreCase(String.valueOf(port))) {
                    set.add(port);
                }
                if (tlsPort > 0 && str.trim().equalsIgnoreCase(String.valueOf(tlsPort))) {
                    set.add(tlsPort);
                }
            }
        }
        return set;
    }

    public static ProxyBeanFactory getProxyBeanFactory() {
        return proxyBeanFactory;
    }

    public static QueueFactory getQueueFactory() {
        return queueFactory;
    }
}
