package com.netease.nim.camellia.redis.proxy.admin;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.netease.nim.camellia.core.model.Resource;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.reply.BulkReply;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnection;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionHub;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionStatus;
import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;
import com.netease.nim.camellia.redis.proxy.util.Utils;
import com.netease.nim.camellia.tools.executor.CamelliaThreadFactory;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


/**
 * 管理 API 的路由管理 handler（kailash driver 消费的 HTTP 契约，定案 50/附录 A-3）：
 *
 * <ul>
 * <li>{@code PUT /admin/routes/{slotId}} body
 *     {@code {"backendUrl":"redis://...","db":N,"slotUser":"slot-X","slotPassword":"...","helperUser":"kailash-db-mover","helperPassword":"..."}}
 *     → 200（持久化 + 路由加载 + 建连验证全过）| 502（后端建连失败，路由回滚不落地）| 409（格式非法）
 *     | 500（store 写失败或路由加载抛非格式异常，均已回滚）；</li>
 * <li>{@code DELETE /admin/routes/{slotId}} → 200 幂等（删路由走既有 remove 回调的连接切换序）
 *     | 500（store 删失败）；</li>
 * <li>{@code GET /admin/routes} → {@code [{"slotId":"...","db":3,"loaded":true}]}（密码零输出，
 *     GET 输出与内存路由一致，是 kailash 侧的对账比对基准）；</li>
 * <li>{@code POST /admin/routes/{slotId}/validate} body {@code {"probeKey":"...","expectedValue":"..."}}
 *     → 200（探针值匹配）| 502（不匹配/建连失败）| 404（路由不存在）。</li>
 * </ul>
 *
 * <p>错误形态兜底：请求处理中任何未预期异常 → 500 internal error（channelRead0 提交 executor 的
 * catch 分支，见 {@code handle} 外层）。
 *
 * <p>PUT 流程顺序（spec 定案）：校验（格式/必填）→ RouteStore 写（temp+原子 rename+0600）→
 * 触发路由加载（AdminRouteConfProvider 走既有 UpstreamRedisClientTemplateFactory 回调路径）→
 * 同步建连验证（两阶段认证真实跑通）→ 200；任一步失败回滚 store 并返回错误码，
 * 回滚 = 恢复上一份持久化内容与内存路由。
 *
 * <p>业务处理在独立单线程 executor 上执行（PUT 的建连验证是秒级阻塞操作，不能占住 Netty IO 线程；
 * 单线程同时保证 RouteStore「进程内单写者」的前提）。
 */
@ChannelHandler.Sharable
public class RouteAdminHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private static final Logger logger = LoggerFactory.getLogger(RouteAdminHandler.class);

    private static final String PATH_PREFIX = "/admin/routes";

    private final RouteStore store;
    private final AdminRouteConfProvider provider;
    private final ExecutorService executor;

    public RouteAdminHandler(RouteStore store, AdminRouteConfProvider provider) {
        this.store = store;
        this.provider = provider;
        this.executor = Executors.newSingleThreadExecutor(new CamelliaThreadFactory("camellia-admin-api-handler"));
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        //先拷出业务数据再提交 executor：SimpleChannelInboundHandler 返回后会释放请求对象，
        //异步任务不能再碰 ByteBuf
        String method = request.method().name();
        String uri = request.uri();
        byte[] bodyBytes = new byte[request.content().readableBytes()];
        request.content().readBytes(bodyBytes);
        Channel channel = ctx.channel();
        executor.execute(() -> {
            try {
                handle(channel, method, uri, new String(bodyBytes, StandardCharsets.UTF_8));
            } catch (Exception e) {
                logger.error("[admin-api] handle error, method = {}, uri = {}", method, uri, e);
                writeJson(channel, 500, "{\"error\":\"internal error\"}");
            }
        });
    }

    private void handle(Channel channel, String method, String uri, String body) {
        //路径形态：/admin/routes、/admin/routes/{slotId}、/admin/routes/{slotId}/validate
        String path = uri.contains("?") ? uri.substring(0, uri.indexOf('?')) : uri;
        if (!path.startsWith(PATH_PREFIX)) {
            writeJson(channel, 404, "{\"error\":\"not found\"}");
            return;
        }
        String rest = path.substring(PATH_PREFIX.length());
        if (rest.isEmpty() || rest.equals("/")) {
            if (method.equals("GET")) {
                handleGet(channel);
            } else {
                writeJson(channel, 405, "{\"error\":\"method not allowed\"}");
            }
            return;
        }
        if (!rest.startsWith("/")) {
            writeJson(channel, 404, "{\"error\":\"not found\"}");
            return;
        }
        String[] parts = rest.substring(1).split("/");
        if (parts.length == 1) {
            String slotId = parts[0];
            if (method.equals("PUT")) {
                handlePut(channel, slotId, body);
            } else if (method.equals("DELETE")) {
                handleDelete(channel, slotId);
            } else {
                writeJson(channel, 405, "{\"error\":\"method not allowed\"}");
            }
            return;
        }
        if (parts.length == 2 && parts[1].equals("validate")) {
            if (method.equals("POST")) {
                handleValidate(channel, parts[0], body);
            } else {
                writeJson(channel, 405, "{\"error\":\"method not allowed\"}");
            }
            return;
        }
        writeJson(channel, 404, "{\"error\":\"not found\"}");
    }

    // ==================================================================================
    // PUT：校验 → store 写 → 路由加载 → 建连验证 → 200；任一步失败回滚
    // ==================================================================================

    private void handlePut(Channel channel, String slotId, String body) {
        //① 校验（格式/必填）——非法直接 409，不动 store
        RouteStore.StoredRoute route;
        Resource resource;
        try {
            RouteStore.checkSlotId(slotId);
            route = parseRouteBody(body);
            resource = AdminRouteConfProvider.buildResource(route);
        } catch (IllegalArgumentException e) {
            writeJson(channel, 409, errorJson("invalid route: " + e.getMessage()));
            return;
        }

        RouteStore.StoredRoute previous = store.get(slotId);

        //② RouteStore 写（temp+原子 rename+0600）
        try {
            store.save(slotId, route);
        } catch (IOException e) {
            logger.error("[admin-api] route store save fail, slotId = {}", slotId, e);
            writeJson(channel, 500, errorJson("route store write fail"));
            return;
        }

        //③ 触发路由加载（既有 UpstreamRedisClientTemplateFactory 回调路径；slot 凭证直取 route 原文）
        try {
            provider.updateRoute(slotId, route, resource);
        } catch (IllegalArgumentException e) {
            logger.error("[admin-api] route load fail, slotId = {}", slotId, e);
            rollback(slotId, previous);
            writeJson(channel, 409, errorJson("invalid route: " + e.getMessage()));
            return;
        } catch (Exception e) {
            logger.error("[admin-api] route load fail, slotId = {}", slotId, e);
            rollback(slotId, previous);
            writeJson(channel, 500, errorJson("route load fail"));
            return;
        }

        //④ 同步建连验证（两阶段认证真实跑通：AUTH helper → PING → SELECT 路由 db → AUTH slot → PING）
        String validateError = validateConnection(route, resource);
        if (validateError != null) {
            logger.error("[admin-api] route validate fail, slotId = {}, reason = {}", slotId, validateError);
            rollback(slotId, previous);
            writeJson(channel, 502, errorJson(validateError));
            return;
        }

        //⑤ 全部完成
        JSONObject json = new JSONObject();
        json.put("slotId", slotId);
        json.put("loaded", true);
        writeJson(channel, 200, json.toJSONString());
    }

    //回滚 = 恢复上一份持久化内容与内存路由（上一份本身已是验证过的配置，不再重复建连验证）
    private void rollback(String slotId, RouteStore.StoredRoute previous) {
        try {
            if (previous != null) {
                store.save(slotId, previous);
                provider.updateRoute(slotId, previous, AdminRouteConfProvider.buildResource(previous));
            } else {
                store.delete(slotId);
                provider.removeRoute(slotId);
            }
        } catch (Exception e) {
            //回滚失败是严重状态：store 与运行时路由可能不一致，必须显式暴露而非吞掉
            ErrorLogCollector.collect(RouteAdminHandler.class,
                    "route rollback fail, slotId = " + slotId + ", store 与运行时路由可能不一致，请检查 admin.route.store.dir", e);
        }
    }

    // ==================================================================================
    // DELETE：幂等；连接切换序 = 既有 remove 回调（template.shutdown + 关闭该 bid/bgroup 的客户端连接）
    // ==================================================================================

    private void handleDelete(Channel channel, String slotId) {
        try {
            RouteStore.checkSlotId(slotId);
            store.delete(slotId);
            provider.removeRoute(slotId);
        } catch (IllegalArgumentException e) {
            writeJson(channel, 409, errorJson("invalid slotId"));
            return;
        } catch (IOException e) {
            logger.error("[admin-api] route store delete fail, slotId = {}", slotId, e);
            writeJson(channel, 500, errorJson("route store delete fail"));
            return;
        }
        writeJson(channel, 200, "{\"deleted\":\"" + slotId + "\"}");
    }

    // ==================================================================================
    // GET：对账比对基准（密码零输出）
    // ==================================================================================

    private void handleGet(Channel channel) {
        Map<String, RouteStore.StoredRoute> routes = store.getAll();
        JSONArray array = new JSONArray();
        for (Map.Entry<String, RouteStore.StoredRoute> entry : routes.entrySet()) {
            JSONObject json = new JSONObject();
            json.put("slotId", entry.getKey());
            json.put("db", entry.getValue().getDb());
            json.put("loaded", provider.isLoaded(entry.getKey()));
            array.add(json);
        }
        writeJson(channel, 200, array.toJSONString());
    }

    // ==================================================================================
    // validate：探针 GET probeKey，值必须等于 expectedValue
    // ==================================================================================

    private void handleValidate(Channel channel, String slotId, String body) {
        RouteStore.StoredRoute route = store.get(slotId);
        if (route == null) {
            writeJson(channel, 404, errorJson("route not found"));
            return;
        }
        String probeKey;
        String expectedValue;
        try {
            JSONObject json = JSONObject.parseObject(body);
            probeKey = json.getString("probeKey");
            expectedValue = json.getString("expectedValue");
            if (probeKey == null || probeKey.isEmpty() || expectedValue == null) {
                throw new IllegalArgumentException("probeKey/expectedValue 必填");
            }
        } catch (Exception e) {
            writeJson(channel, 409, errorJson("invalid validate body"));
            return;
        }
        try {
            Resource resource = AdminRouteConfProvider.buildResource(route);
            String error = probeKey(route, resource, probeKey, expectedValue);
            if (error == null) {
                writeJson(channel, 200, "{\"match\":true}");
            } else {
                writeJson(channel, 502, errorJson(error));
            }
        } catch (IllegalArgumentException e) {
            //持久化的路由解析失败（正常流程不会发生——PUT 时已验证过；真发生说明 store 被外部改坏）
            writeJson(channel, 502, errorJson("route invalid: " + e.getMessage()));
        }
    }

    // ==================================================================================
    // 建连验证与探针（真实走 RedisConnectionHub + 两阶段认证）
    // ==================================================================================

    /**
     * 同步建连验证：newConnection（不走连接池的独立探针连接）→ 等两阶段认证初始化完成（VALID）→ 发 PING 验证可用 → 关闭。
     *
     * @return null = 验证通过；非 null = 失败原因（用于 502 报文）
     */
    private String validateConnection(RouteStore.StoredRoute route, Resource resource) {
        RedisConnection connection = openValidatedConnection(route, resource, "put-validate");
        if (connection == null) {
            return "backend connect/auth fail";
        }
        try {
            //初始化序列里已有一次 PING，这里再发一次证明「初始化完成后」连接确实可用
            Reply reply;
            try {
                reply = connection.sendCommand(RedisCommand.PING.raw()).get(validateTimeoutMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                return "backend ping fail";
            }
            if (Utils.checkPingReply(reply) == null) {
                return "backend ping fail, reply = " + reply;
            }
            return null;
        } finally {
            connection.stop();
        }
    }

    //探针：两阶段认证连接上 GET probeKey，值必须等于 expectedValue
    private String probeKey(RouteStore.StoredRoute route, Resource resource, String probeKey, String expectedValue) {
        RedisConnection connection = openValidatedConnection(route, resource, "validate-probe");
        if (connection == null) {
            return "backend connect/auth fail";
        }
        try {
            Reply reply;
            try {
                reply = connection.sendCommand(RedisCommand.GET.raw(), probeKey.getBytes(StandardCharsets.UTF_8))
                        .get(validateTimeoutMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                return "probe fail";
            }
            if (reply instanceof BulkReply) {
                byte[] raw = ((BulkReply) reply).getRaw();
                String value = raw == null ? null : new String(raw, StandardCharsets.UTF_8);
                if (expectedValue.equals(value)) {
                    return null;
                }
                return "probe value mismatch";
            }
            return "probe fail, reply = " + reply;
        } finally {
            connection.stop();
        }
    }

    //建一条独立探针连接并等两阶段认证初始化完成（VALID）；失败返回 null（连接已自清理）
    private RedisConnection openValidatedConnection(RouteStore.StoredRoute route, Resource resource, String scene) {
        RedisConnectionHub hub = RedisConnectionHub.getInstance();
        RedisConnection connection;
        try {
            connection = hub.newConnection(resource, null, AdminRouteConfProvider.buildAddr(route));
        } catch (Exception e) {
            logger.error("[admin-api] {} newConnection error", scene, e);
            return null;
        }
        if (connection == null) {
            return null;
        }
        long deadline = System.currentTimeMillis() + validateTimeoutMillis();
        while (System.currentTimeMillis() < deadline) {
            RedisConnectionStatus status = connection.getStatus();
            if (status == RedisConnectionStatus.VALID) {
                return connection;
            }
            if (status == RedisConnectionStatus.INVALID) {
                connection.stop();
                return null;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                connection.stop();
                return null;
            }
        }
        //超时仍未完成初始化（连接挂起等）：按失败处理
        logger.error("[admin-api] {} wait VALID timeout", scene);
        connection.stop();
        return null;
    }

    private long validateTimeoutMillis() {
        return ProxyDynamicConf.getLong("admin.route.validate.timeout.millis", 10000L);
    }

    // ==================================================================================
    // body 解析与响应
    // ==================================================================================

    private RouteStore.StoredRoute parseRouteBody(String body) {
        JSONObject json;
        try {
            json = JSONObject.parseObject(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("body 不是合法 JSON");
        }
        if (json == null) {
            throw new IllegalArgumentException("body 为空");
        }
        String backendUrl = json.getString("backendUrl");
        Integer db = json.getInteger("db");
        String slotUser = json.getString("slotUser");
        String slotPassword = json.getString("slotPassword");
        String helperUser = json.getString("helperUser");
        String helperPassword = json.getString("helperPassword");
        if (backendUrl == null || backendUrl.isEmpty()) {
            throw new IllegalArgumentException("backendUrl 必填");
        }
        if (db == null || db < 0) {
            throw new IllegalArgumentException("db 必填且不小于 0");
        }
        if (slotUser == null || slotUser.isEmpty()) {
            throw new IllegalArgumentException("slotUser 必填");
        }
        if (slotPassword == null || slotPassword.isEmpty()) {
            throw new IllegalArgumentException("slotPassword 必填");
        }
        if ((helperUser == null || helperUser.isEmpty()) != (helperPassword == null || helperPassword.isEmpty())) {
            throw new IllegalArgumentException("helperUser/helperPassword 必须同时设置或同时为空");
        }
        return new RouteStore.StoredRoute(backendUrl, db, slotUser, slotPassword,
                helperUser == null || helperUser.isEmpty() ? null : helperUser,
                helperPassword == null || helperPassword.isEmpty() ? null : helperPassword);
    }

    private static String errorJson(String message) {
        JSONObject json = new JSONObject();
        json.put("error", message);
        return json.toJSONString();
    }

    private void writeJson(Channel channel, int status, String bodyJson) {
        byte[] body = bodyJson.getBytes(StandardCharsets.UTF_8);
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1,
                HttpResponseStatus.valueOf(status, statusText(status)), Unpooled.wrappedBuffer(body));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
        HttpUtil.setContentLength(response, body.length);
        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        channel.writeAndFlush(response).addListener(future -> channel.close());
    }

    private static String statusText(int status) {
        switch (status) {
            case 200: return "OK";
            case 404: return "Not Found";
            case 405: return "Method Not Allowed";
            case 409: return "Conflict";
            case 500: return "Internal Server Error";
            case 502: return "Bad Gateway";
            default: return "Status";
        }
    }

    /**
     * 关停 handler 的业务 executor（AdminApiServer.stop 时调用）：shutdown 后限时（5s）等在手
     * 请求（如 PUT 建连验证）收尾——超时即返回并留痕，不无限拖住停机（终审 Minor-9）
     */
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                logger.warn("[admin-api] handler executor not terminated in 5s, pending tasks abandoned");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
