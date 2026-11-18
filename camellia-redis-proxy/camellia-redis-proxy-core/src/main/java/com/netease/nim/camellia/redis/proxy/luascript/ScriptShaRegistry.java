package com.netease.nim.camellia.redis.proxy.luascript;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 脚本 sha1 登记表（controller 裁定 1）：EVALSHA 只有 sha1 无脚本原文、无法 AST 匹配，因此
 * proxy 在拦截 SCRIPT LOAD（放行透传的同时）把 sha1 → 脚本原文记进本表，EVALSHA 按 sha1 查回
 * 原文后走规则引擎。
 *
 * <p>key 的算法与 Redis 一致：SHA-1(脚本原文 bytes) 的小写 hex——SCRIPT LOAD 透传后后端返回的
 * sha1（以及客户端如 Redisson 本地计算的 sha1）都是这个值，EVALSHA 按 sha1 查表必能命中。
 * 重启丢表可接受：Redisson 遇 NOSCRIPT 会自动重新 SCRIPT LOAD；proxy 对查不到的 sha1 保守拒绝
 * （错误串与未注册一致），客户端重 LOAD 即恢复。
 *
 * <p>容量防护：超过 capacity 后不再记录新条目并 WARN（只 WARN 一次，防滥用刷日志；已记录条目
 * 不受影响）。SCRIPT LOAD 是低频操作（客户端启动期），正常部署不会触顶。
 */
public final class ScriptShaRegistry {

    private static final Logger logger = LoggerFactory.getLogger(ScriptShaRegistry.class);

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private final Map<String, byte[]> scripts = new ConcurrentHashMap<>();
    private final int capacity;
    private final AtomicBoolean overflowWarned = new AtomicBoolean(false);

    public ScriptShaRegistry(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.capacity = capacity;
    }

    /**
     * 与 Redis 一致的脚本 sha1：SHA-1(原文 bytes) 小写 hex。
     */
    public static String sha1Hex(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-1");
            byte[] hash = digest.digest(data);
            char[] hex = new char[hash.length * 2];
            for (int i = 0; i < hash.length; i++) {
                int v = hash[i] & 0xFF;
                hex[i * 2] = HEX[v >>> 4];
                hex[i * 2 + 1] = HEX[v & 0xF];
            }
            return new String(hex);
        } catch (NoSuchAlgorithmException e) {
            //JDK 必带 SHA-1，理论不可达
            throw new IllegalStateException("SHA-1 algorithm not available", e);
        }
    }

    /**
     * SCRIPT LOAD 拦截时记录（key = sha1(原文)）。超容量后拒绝记录并 WARN（防滥用）。
     */
    public void record(byte[] script) {
        if (script == null || script.length == 0) {
            return;
        }
        if (scripts.size() >= capacity) {
            if (overflowWarned.compareAndSet(false, true)) {
                //只 WARN 一次：满容后每次都告警会被恶意刷屏；已满这一事实不随重复 LOAD 变化
                logger.warn("[lua-script] script sha registry full (capacity={}), new SCRIPT LOAD entries are ignored;"
                        + " the proxy will reject their EVALSHA (clients re-LOAD on NOSCRIPT to recover)", capacity);
            } else if (logger.isDebugEnabled()) {
                logger.debug("[lua-script] script sha registry full, ignore new entry");
            }
            return;
        }
        scripts.putIfAbsent(sha1Hex(script), script);
    }

    /**
     * EVALSHA 按 sha1（小写 hex，大小写不敏感——防御性归一）查回脚本原文；未记录返回 null。
     */
    public byte[] get(String sha1Hex) {
        if (sha1Hex == null) {
            return null;
        }
        return scripts.get(sha1Hex.toLowerCase());
    }

    public int size() {
        return scripts.size();
    }

    @Override
    public String toString() {
        return "ScriptShaRegistry{size=" + scripts.size() + ", capacity=" + capacity + "}";
    }
}
