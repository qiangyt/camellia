package com.netease.nim.camellia.redis.proxy.admin;

import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionHub;
import com.netease.nim.camellia.tools.executor.CamelliaThreadFactory;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 管理 API 服务器（定案 50）：独立 Netty HTTP 端口（仅栈网络可达——部署面不对外暴露该端口），
 * 承载路由的 PUT/DELETE/GET/validate（见 {@link RouteAdminHandler} 的 HTTP 契约），
 * 认证走 {@link AdminApiKeyAuthHandler}（X-Admin-API-Key 头 + 常数时间比较）。
 *
 * <p>启停语义（controller 裁定）：本类被装配（kailash-camellia 集成形态下由装配方构造，
 * 装配方从配置键 admin.port / admin.api.key / admin.route.store.dir 读值传入，见 ServerConf 同名 accessor）
 * 即代表管理面被要求启用——此时 {@code admin.port <= 0} 或 API key 为空都是配置错误，
 * 构造直接抛 IllegalArgumentException 拒绝启动，不静默跳过。不装配则无管理面（纯代理形态向后兼容）。
 *
 * <p>复用上游 proxy-core 的 HTTP 编解码基建（HttpServerCodec + HttpObjectAggregator，与
 * CamelliaRedisProxyHttpServer 同款管线形态），但 boss/worker 是本类私有的独立 group
 * （管理面流量极小，不与代理转发面共享 IO 线程）。
 */
public class AdminApiServer {

    private static final Logger logger = LoggerFactory.getLogger(AdminApiServer.class);

    private final int port;
    private final RouteStore store;
    private final AdminApiKeyAuthHandler authHandler;
    private final RouteAdminHandler routeHandler;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    /**
     * @param port    管理端口（配置键 admin.port；&lt;= 0 视为配置错误，构造即抛异常拒启动）
     * @param apiKey  API key（配置键 admin.api.key；空视为配置错误，构造即抛异常拒启动）
     * @param store   内部路由存储（构造前须已成功加载——启动无可读配置拒启动由 RouteStore 构造承担）
     * @param provider 管理面路由提供器（与代理主流程共用同一实例，路由变更走既有回调路径）
     */
    public AdminApiServer(int port, String apiKey, RouteStore store, AdminRouteConfProvider provider) {
        if (port <= 0) {
            throw new IllegalArgumentException("管理面已装配但 admin.port <= 0（配置错误，拒绝启动）, admin.port = " + port);
        }
        if (apiKey == null || apiKey.isEmpty()) {
            throw new IllegalArgumentException("管理面已装配但 admin.api.key 为空（配置错误，拒绝启动）");
        }
        this.port = port;
        this.store = store;
        this.authHandler = new AdminApiKeyAuthHandler(apiKey);
        this.routeHandler = new RouteAdminHandler(store, provider);
    }

    /**
     * 启动：绑定管理端口。建连验证依赖 RedisConnectionHub 的上游 event loop，
     * 这里确保 hub 已初始化（hub.init 幂等——与 UpstreamRedisClientTemplateFactory 的装配顺序无关，
     * 后到的一方只会收到 duplicate init 警告）。绑定失败（端口占用等）时清理已建的线程组再抛出，
     * 不留泄漏的 event loop 线程。
     */
    public void start() throws InterruptedException {
        RedisConnectionHub.getInstance().init();
        bossGroup = new NioEventLoopGroup(1, new CamelliaThreadFactory("camellia-admin-api-boss"));
        workerGroup = new NioEventLoopGroup(1, new CamelliaThreadFactory("camellia-admin-api-worker"));
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel channel) {
                            channel.pipeline()
                                    .addLast(new HttpServerCodec())
                                    .addLast(new HttpObjectAggregator(1024 * 1024))
                                    .addLast(authHandler)
                                    .addLast(routeHandler);
                        }
                    });
            serverChannel = bootstrap.bind(port).sync().channel();
        } catch (Exception e) {
            //绑定失败：线程组是本方法建的，必须自己收掉再抛（终审 Minor-9——否则两个 event loop 线程组泄漏）
            shutdownGroupsQuietly();
            throw e;
        }
        logger.info("[admin-api] AdminApiServer started, port = {}, route.count = {}", port, store.getAll().size());
    }

    /**
     * 停止：关监听、关业务 executor（限时等在手任务收尾）、关 IO 线程（限时等优雅关闭完成）。
     * 各步限时（5s）——停机不被卡死的连接/任务无限拖住，超时即返回（线程组随后被 JVM 回收）。
     */
    public void stop() {
        routeHandler.shutdown();
        if (serverChannel != null) {
            serverChannel.close();
        }
        shutdownGroupsQuietly();
        logger.info("[admin-api] AdminApiServer stopped, port = {}", port);
    }

    //限时关闭两个 event loop 线程组（shutdownGracefully + 限时等待完成；不 sync——中断/超时不当失败抛出）
    private void shutdownGroupsQuietly() {
        if (bossGroup != null) {
            bossGroup.shutdownGracefully().awaitUninterruptibly(5, TimeUnit.SECONDS);
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully().awaitUninterruptibly(5, TimeUnit.SECONDS);
        }
    }
}
