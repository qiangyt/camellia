package com.netease.nim.camellia.redis.proxy.upstream.connection;


import java.util.Objects;

/**
 *
 * Created by caojiajun on 2020/7/10.
 */
public class RedisConnectionAddr {
    private final String host;
    private final int port;
    private final String udsPath;
    private final String userName;
    private final String password;
    private final boolean readonly;
    private final int db;

    //两阶段认证的辅助用户凭证（kailash 固定 db 场景专用，普通场景为 null）：
    //建连时先用 helper 用户 AUTH -> PING -> SELECT(路由固定 db)，再 AUTH 业务用户。
    //两个字段要么都为 null（走原来的单阶段认证），要么都不为 null（启用两阶段认证），
    //只配一个属于配置错误，在构造时直接报错，不允许静默降级成单阶段。
    //【留痕/划界】本字段只是两阶段认证的传输层能力；生产启用入口 = 管理 API 的内部路由存储
    //（AdminRouteConfProvider.buildResource 把 helper 凭证写进资源 URL 参数，RedisResourceUtil
    //解析后由 RedisStandaloneClient 接线进 addr——该链路已落地，TwoPhaseAuthTest 钉住行为）。
    private final String helperUserName;
    private final String helperPassword;

    private final String url;

    private final ThreadLocal<RedisConnection> cache;

    public RedisConnectionAddr(String host, int port, String userName, String password) {
        this(host, port, userName, password, false);
    }

    public RedisConnectionAddr(String host, int port, String userName, String password, int db) {
        this(host, port, userName, password, false, db);
    }

    public RedisConnectionAddr(String host, int port, String userName, String password, boolean readonly) {
        this(host, port, userName, password, readonly, 0);
    }

    public RedisConnectionAddr(String host, int port, String userName, String password, boolean readonly, int db) {
        this(host, port, null, userName, password, readonly, db, true, null, null);
    }

    public RedisConnectionAddr(String host, int port, String userName, String password, boolean readonly, int db, boolean cacheEnable) {
        this(host, port, null, userName, password, readonly, db, cacheEnable, null, null);
    }

    public RedisConnectionAddr(String udsPath, String userName, String password, boolean readonly, int db, boolean cacheEnable) {
        this(null, -1, udsPath, userName, password, readonly, db, cacheEnable, null, null);
    }

    /**
     * 带两阶段认证辅助凭证的构造（tcp）
     * helperUserName/helperPassword 同时非 null 才启用两阶段认证，同时为 null 走原单阶段认证
     */
    public RedisConnectionAddr(String host, int port, String userName, String password, boolean readonly, int db,
                               boolean cacheEnable, String helperUserName, String helperPassword) {
        this(host, port, null, userName, password, readonly, db, cacheEnable, helperUserName, helperPassword);
    }

    /**
     * 带两阶段认证辅助凭证的构造（uds）
     * helperUserName/helperPassword 同时非 null 才启用两阶段认证，同时为 null 走原单阶段认证
     */
    public RedisConnectionAddr(String udsPath, String userName, String password, boolean readonly, int db,
                               boolean cacheEnable, String helperUserName, String helperPassword) {
        this(null, -1, udsPath, userName, password, readonly, db, cacheEnable, helperUserName, helperPassword);
    }

    //私有主构造：所有公开构造都收敛到这里，保证 url 拼接逻辑只有一份
    private RedisConnectionAddr(String host, int port, String udsPath, String userName, String password,
                                boolean readonly, int db, boolean cacheEnable, String helperUserName, String helperPassword) {
        this.host = host;
        this.port = port;
        this.udsPath = udsPath;
        this.password = password;
        this.userName = userName;
        this.readonly = readonly;
        this.db = db;
        if ((helperUserName == null) != (helperPassword == null)) {
            throw new IllegalArgumentException("helperUserName 与 helperPassword 必须同时设置或同时为空, helperUserName = " + helperUserName);
        }
        //两阶段认证开启时业务用户密码必须存在：否则建连最后的 AUTH(slot) 会因无密码静默跳过，
        //连接保持 helper 身份进入服务，属于禁止的静默降级，这里直接报错
        if (helperUserName != null && password == null) {
            throw new IllegalArgumentException("两阶段认证模式下业务用户密码不能为空（否则 AUTH(slot) 会静默跳过）, host = " + host + ", port = " + port);
        }
        this.helperUserName = helperUserName;
        this.helperPassword = helperPassword;
        StringBuilder builder = new StringBuilder();
        if (userName != null && password != null) {
            builder.append(userName).append(":").append(password);
        } else if (userName == null && password != null) {
            builder.append(password);
        }
        //注意：helper 凭证不进 url——url 会进日志（connectionName 等），带上 helper 密码会泄漏；
        //helper 凭证的身份区分只靠下面的 equals/hashCode（适用边界见 equals 处注释）
        boolean withParam = false;
        if (readonly) {
            if (host != null) {
                builder.append("@").append(host).append(":").append(port).append("?readonly=").append(true);
            } else {
                builder.append("@").append(udsPath).append("?readonly=").append(true);
            }
            withParam = true;
        } else {
            if (host != null) {
                builder.append("@").append(host).append(":").append(port);
            } else {
                builder.append("@").append(udsPath);
            }
        }
        if (db > 0) {
            if (withParam) {
                builder.append("&db=").append(db);
            } else {
                builder.append("?db=").append(db);
            }
        }
        this.url = builder.toString();
        if (cacheEnable) {
            this.cache = new ThreadLocal<>();
        } else {
            this.cache = null;
        }
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getUdsPath() {
        return udsPath;
    }

    public String getPassword() {
        return password;
    }

    public String getUserName() {
        return userName;
    }

    public int getDb() {
        return db;
    }

    public String getHelperUserName() {
        return helperUserName;
    }

    public String getHelperPassword() {
        return helperPassword;
    }

    /**
     * 是否启用了两阶段认证（带辅助用户凭证）
     * @return true/false
     */
    public boolean hasHelperCredentials() {
        return helperUserName != null && helperPassword != null;
    }

    public String getUrl() {
        return url;
    }

    public RedisConnection getCache() {
        if (cache == null) return null;
        return cache.get();
    }

    public void setCache(RedisConnection cache) {
        if (this.cache == null || cache == null) return;
        this.cache.set(cache);
    }

    public boolean isReadonly() {
        return readonly;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RedisConnectionAddr that = (RedisConnectionAddr) o;
        //helper 凭证不进 url 但参与相等性判断：同 url 不同 helper 凭证视为不同 addr。
        //【适用边界】equals 只保护「以 Addr 为键的比较场景」（Addr 集合去重、测试断言等）；
        //RedisConnectionHub 的连接池（eventLoopMap / 公共 map）以 url 字符串为键（map.get(url) / map.put(url, ...)），
        //不经过 equals——若真出现同 url 异 helper 凭证，hub 池里会共享同一连接，equals 拦不住；
        //kailash 拓扑下每个实例一套 helper 凭证（url 含 host:port，实例不同则 url 必不同），不存在同 url 异凭证形态
        return Objects.equals(url, that.url)
                && Objects.equals(helperUserName, that.helperUserName)
                && Objects.equals(helperPassword, that.helperPassword);
    }

    @Override
    public int hashCode() {
        return Objects.hash(url, helperUserName, helperPassword);
    }

    @Override
    public String toString() {
        return url;
    }
}
