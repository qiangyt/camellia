package com.netease.nim.camellia.redis.proxy.admin;

import com.netease.nim.camellia.core.model.Resource;
import com.netease.nim.camellia.core.util.ResourceTableUtil;
import com.netease.nim.camellia.redis.base.resource.RedissResource;
import com.netease.nim.camellia.redis.base.resource.RedisResource;
import com.netease.nim.camellia.redis.base.resource.RedisResourceUtil;
import com.netease.nim.camellia.redis.proxy.auth.ClientIdentity;
import com.netease.nim.camellia.redis.proxy.route.RouteConfProvider;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionAddr;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 管理面路由配置提供器（kailash 集成形态）：RouteStore 持久化的路由经本类进入
 * Camellia 既有路由链路——UpstreamRedisClientTemplateFactory 用本 provider 构造
 * UpstreamRedisClientTemplate（bid=1, bgroup=slotId），路由变更经
 * {@link #updateRoute}/{@link #removeRoute} 走既有 ResourceTableUpdateCallback/RemoveCallback 回调路径。
 *
 * <p>身份模型（spec 定案）：bid 恒为 1，bgroup = slotId；消费方拿 slot 凭证（slotUser/slotPassword）
 * AUTH 到代理，命中即路由到对应 slot。kailash-camellia 集成已按此装配（proxy 进程由 kailash 部署，
 * 本 provider 即其路由配置源）。
 *
 * <p>资源 URL 由 {@link #buildResource} 统一构造：backendUrl 只取 scheme/host/port，
 * db/slot 凭证/helper 凭证来自路由记录本体；helper 凭证以 URL 参数（helperUserName/helperPassword）
 * 随资源流动（与上游 sentinelUserName/sentinelPassword 参数同范式），由 RedisResourceUtil 解析、
 * RedisStandaloneClient 接线进 RedisConnectionAddr（两阶段认证的生产启用入口）。
 */
public class AdminRouteConfProvider extends RouteConfProvider {

    private static final Logger logger = LoggerFactory.getLogger(AdminRouteConfProvider.class);

    //spec 定案：身份 bid=1, bgroup=slotId
    public static final long BID = 1;

    //selector 状态：slotId → 资源 URL（getRouteConfig 的数据源）
    private final ConcurrentHashMap<String, String> routeUrlMap = new ConcurrentHashMap<>();
    //已确认进入运行时的路由：slotId → 资源 URL（loaded 判定基准，GET /admin/routes 的对账输出）
    private final ConcurrentHashMap<String, String> loadedUrlMap = new ConcurrentHashMap<>();
    //slot 凭证 → slotId（auth 用；内存态，随 updateRoute/removeRoute 同步）
    private final ConcurrentHashMap<String, String> authMap = new ConcurrentHashMap<>();

    private final RouteStore store;

    public AdminRouteConfProvider(RouteStore store) {
        this.store = store;
        //启动时从 store 恢复路由（store 构造已保证可读，这里不会再触发读失败）
        for (Map.Entry<String, RouteStore.StoredRoute> entry : store.getAll().entrySet()) {
            String slotId = entry.getKey();
            RouteStore.StoredRoute route = entry.getValue();
            Resource resource = buildResource(route);
            routeUrlMap.put(slotId, resource.getUrl());
            authMap.put(authKey(route.getSlotUser(), route.getSlotPassword()), slotId);
            //重启后路由是否真正进运行时取决于懒加载（首个客户端连接时 getRouteConfig 被调），
            //这里先标记为已加载：装配形态下 store 即路由唯一真源，GET 对账以 store 为准
            loadedUrlMap.put(slotId, resource.getUrl());
        }
        logger.info("[admin-route] provider init, route.count = {}", routeUrlMap.size());
    }

    // ==================================================================================
    // RouteConfProvider 契约
    // ==================================================================================

    @Override
    public ClientIdentity auth(String userName, String password) {
        String slotId = authMap.get(authKey(userName, password));
        if (slotId == null) {
            return ClientIdentity.AUTH_FAIL;
        }
        return new ClientIdentity(BID, slotId, true);
    }

    @Override
    public boolean isPasswordRequired() {
        return true;
    }

    @Override
    public String getRouteConfig() {
        //kailash 集成形态没有默认路由（未声明 bid/bgroup 的客户端不路由）
        return null;
    }

    @Override
    public String getRouteConfig(long bid, String bgroup) {
        if (bid != BID) {
            return null;
        }
        String url = routeUrlMap.get(bgroup);
        if (url != null) {
            //懒加载路径：UpstreamRedisClientTemplate 初始化正以此 URL 构建路由 = 已进入运行时
            loadedUrlMap.put(bgroup, url);
        }
        return url;
    }

    @Override
    public boolean isMultiTenantsSupport() {
        return true;
    }

    // ==================================================================================
    // 管理面操作（RouteAdminHandler 调用）
    // ==================================================================================

    /**
     * 路由更新（PUT 的「触发路由加载」步骤）：更新 selector 状态 + 走既有 update 回调路径
     * （UpstreamRedisClientTemplateFactory 在 provider 上注册的 template::update——模板已初始化则热更，
     * 未初始化则首个客户端连接时按新路由懒加载）。
     *
     * <p>slot 凭证直取 StoredRoute 原文（不经过 Resource 反提——Resource 对 rediss 后端是 RedissResource，
     * 盲转 RedisResource 会 CCE；凭证反提层既多余又是 bug 源）。凭证轮换语义：先把该 slotId 的旧凭证
     * 从认证表撤销，再登记新凭证——同 slotId 换密码后旧凭证不能再命中路由，认证表也不会随每次轮换无界增长。
     *
     * @param route    路由记录原文（slotUser/slotPassword 权威来源）
     * @param resource 已由 buildResource 构造好的资源对象（进既有回调路径）
     * @throws IllegalArgumentException 资源表非法（格式/必填校验不过）——PUT 侧据此回滚并返回 409
     */
    public synchronized void updateRoute(String slotId, RouteStore.StoredRoute route, Resource resource) {
        String url = resource.getUrl();
        //先过一遍资源表校验（invokeUpdateResourceTable 内部同样会校验，这里显式抛出让 409 语义清晰）
        checkResourceTable(ResourceTableUtil.simpleTable(resource));
        routeUrlMap.put(slotId, url);
        //凭证轮换：先撤销该 slotId 的旧凭证再登记新的（同 slotId 换密后旧凭证不得残留命中，map 不无界增长）
        authMap.values().removeIf(v -> v.equals(slotId));
        authMap.put(authKey(route.getSlotUser(), route.getSlotPassword()), slotId);
        //走既有回调路径（RouteConfProvider 的 updateCallbackMap → template::update）
        invokeUpdateResourceTable(BID, slotId, url);
        loadedUrlMap.put(slotId, url);
    }

    /**
     * 路由删除（DELETE 的连接切换序入口）：移除 selector 状态 + 走既有 remove 回调路径——
     * 回调里是上游 1.4.3 的既有断连机制（executor.remove + template.shutdown +
     * ChannelMonitor.getChannelMap(bid, bgroup) 逐个 close 客户端连接，in-flight 命令随 close 结算）。
     * 幂等：不存在的 slotId 是 no-op。
     */
    public synchronized void removeRoute(String slotId) {
        String url = routeUrlMap.remove(slotId);
        loadedUrlMap.remove(slotId);
        authMap.values().removeIf(v -> v.equals(slotId));
        if (url != null) {
            invokeRemoveResourceTable(BID, slotId);
        }
    }

    /**
     * GET /admin/routes 的 loaded 判定：路由在 selector 里且已确认进运行时（PUT 全流程完成/懒加载已服务）
     */
    public boolean isLoaded(String slotId) {
        String url = routeUrlMap.get(slotId);
        return url != null && url.equals(loadedUrlMap.get(slotId));
    }

    // ==================================================================================
    // 路由记录 → 资源/addr
    // ==================================================================================

    /**
     * 路由记录 → 资源对象：backendUrl 只提供 scheme/host/port（redis:// 或 rediss:// 的 standalone 形态，
     * 其他类型一律拒绝），db/slot 凭证/helper 凭证来自路由记录本体（body 字段权威，backendUrl 自带的凭证/db 被忽略）。
     *
     * <p>backendUrl 兼容两种写法：带空凭证段的 {@code redis://@host:port}（上游资源 URL 的标准形态）
     * 与省略 @ 的 {@code redis://host:port}——后者在此归一化补 @ 再走上游解析。
     *
     * @throws IllegalArgumentException backendUrl 非 standalone redis 地址，或 helper 凭证只配一边——PUT 侧据此返回 409
     */
    public static Resource buildResource(RouteStore.StoredRoute route) {
        Resource backend = parseBackendUrl(route.getBackendUrl());
        if (route.getHelperUser() != null && route.getHelperPassword() == null
                || route.getHelperUser() == null && route.getHelperPassword() != null) {
            throw new IllegalArgumentException("helper 凭证必须同时设置或同时为空");
        }
        if (backend instanceof RedissResource) {
            RedissResource rediss = (RedissResource) backend;
            if (route.getHelperUser() != null) {
                return new RedissResource(rediss.getHost(), rediss.getPort(), route.getSlotUser(), route.getSlotPassword(),
                        route.getDb(), route.getHelperUser(), route.getHelperPassword());
            }
            return new RedissResource(rediss.getHost(), rediss.getPort(), route.getSlotUser(), route.getSlotPassword(), route.getDb());
        }
        RedisResource redis = (RedisResource) backend;
        if (route.getHelperUser() != null) {
            return new RedisResource(redis.getHost(), redis.getPort(), route.getSlotUser(), route.getSlotPassword(),
                    route.getDb(), route.getHelperUser(), route.getHelperPassword());
        }
        return new RedisResource(redis.getHost(), redis.getPort(), route.getSlotUser(), route.getSlotPassword(), route.getDb());
    }

    /**
     * 路由记录 → 连接地址（建连验证/validate 探针用）：带 helper 两字段，
     * 让 Task 0.2 的两阶段认证真实生效（AUTH helper → PING → SELECT 路由 db → AUTH slot）
     */
    public static RedisConnectionAddr buildAddr(RouteStore.StoredRoute route) {
        Resource backend = parseBackendUrl(route.getBackendUrl());
        String host;
        int port;
        if (backend instanceof RedissResource) {
            host = ((RedissResource) backend).getHost();
            port = ((RedissResource) backend).getPort();
        } else {
            host = ((RedisResource) backend).getHost();
            port = ((RedisResource) backend).getPort();
        }
        return new RedisConnectionAddr(host, port, route.getSlotUser(), route.getSlotPassword(), false, route.getDb(),
                false, route.getHelperUser(), route.getHelperPassword());
    }

    //解析 backendUrl：只接受 redis:// 或 rediss:// 的 standalone 形态；凭证段可有可无（省略 @ 会补上）。
    //任何解析错误都包成 IllegalArgumentException（PUT 侧的 409 语义）
    private static Resource parseBackendUrl(String backendUrl) {
        String normalized = backendUrl;
        for (String prefix : new String[]{"redis://", "rediss://"}) {
            if (backendUrl.startsWith(prefix) && !backendUrl.substring(prefix.length()).contains("@")) {
                normalized = prefix + "@" + backendUrl.substring(prefix.length());
                break;
            }
        }
        try {
            Resource backend = RedisResourceUtil.parseResourceByUrl(new Resource(normalized));
            if (backend instanceof RedisResource || backend instanceof RedissResource) {
                return backend;
            }
            //错误信息不带 backendUrl 原文——URL 可能内嵌凭证，409 报文回显它就是泄漏
            throw new IllegalArgumentException("backendUrl 只支持 redis:// 或 rediss:// 的 standalone 地址");
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("backendUrl 非法, " + e.getMessage(), e);
        }
    }

    private static String authKey(String userName, String password) {
        return userName + "|" + password;
    }
}
