package com.netease.nim.camellia.redis.proxy.admin;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * 管理 API 的 API key 认证 handler（定案 §5.1）。
 *
 * <p>认证规则：
 * <ul>
 * <li>请求头 {@code X-Admin-API-Key} 与配置的 {@code admin.api.key} 比较，
 *     用 {@link MessageDigest#isEqual(byte[], byte[])}（常数时间）——防时序侧信道逐字节猜 key；</li>
 * <li>401 不区分缺 key/错 key：两种情况构造内容完全相同的响应（状态行/头/体逐字节一致，无时间戳/无差异头）；</li>
 * <li>审计日志记来源 IP/方法/路径与结果，key 的内容绝不出现在任何日志里。</li>
 * </ul>
 */
@ChannelHandler.Sharable
public class AdminApiKeyAuthHandler extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(AdminApiKeyAuthHandler.class);

    public static final String API_KEY_HEADER = "X-Admin-API-Key";

    private static final byte[] UNAUTHORIZED_BODY = "{\"error\":\"unauthorized\"}".getBytes(StandardCharsets.UTF_8);

    private final byte[] expectedKey;

    /**
     * @param apiKey 配置键 admin.api.key 的值（装配方读取后传入；空值在 AdminApiServer 构造时已 fail-fast）
     */
    public AdminApiKeyAuthHandler(String apiKey) {
        this.expectedKey = apiKey.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (!(msg instanceof HttpRequest)) {
            super.channelRead(ctx, msg);
            return;
        }
        HttpRequest request = (HttpRequest) msg;
        String presented = request.headers().get(API_KEY_HEADER);
        String ip = remoteIp(ctx);
        if (!verifyKey(presented)) {
            //审计：记 IP/方法/路径与结果，不记 key 的内容
            logger.info("[admin-api] audit, ip = {}, method = {}, path = {}, auth = fail", ip, request.method(), request.uri());
            ReferenceCountUtil.release(msg);
            writeUnauthorized(ctx);
            return;
        }
        logger.info("[admin-api] audit, ip = {}, method = {}, path = {}, auth = ok", ip, request.method(), request.uri());
        //透传给后续 handler（RouteAdminHandler 负责释放请求对象）
        ctx.fireChannelRead(msg);
    }

    //key 校验：常数时间比较（MessageDigest.isEqual），缺 key 返回 false
    //package-private：测试反射调用钉住语义（对/错/缺三态）
    boolean verifyKey(String presentedKey) {
        if (presentedKey == null) {
            return false;
        }
        return MessageDigest.isEqual(expectedKey, presentedKey.getBytes(StandardCharsets.UTF_8));
    }

    private static String remoteIp(ChannelHandlerContext ctx) {
        if (ctx.channel().remoteAddress() instanceof InetSocketAddress) {
            InetSocketAddress address = (InetSocketAddress) ctx.channel().remoteAddress();
            if (address.getAddress() != null) {
                return address.getAddress().getHostAddress();
            }
        }
        return String.valueOf(ctx.channel().remoteAddress());
    }

    //缺 key 与错 key 走同一份构造逻辑（固定头、无时间戳），响应字节逐字节相同
    private static void writeUnauthorized(ChannelHandlerContext ctx) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.UNAUTHORIZED,
                Unpooled.wrappedBuffer(UNAUTHORIZED_BODY));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
        HttpUtil.setContentLength(response, UNAUTHORIZED_BODY.length);
        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        ctx.writeAndFlush(response).addListener(future -> ctx.close());
    }
}
