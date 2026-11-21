package com.netease.nim.camellia.redis.proxy.monitor;

import com.netease.nim.camellia.core.model.Resource;
import com.netease.nim.camellia.core.model.ResourceTable;
import com.netease.nim.camellia.core.util.ReadableResourceTableUtil;
import com.netease.nim.camellia.core.util.ResourceTransferUtil;
import com.netease.nim.camellia.redis.base.resource.RedissResource;
import com.netease.nim.camellia.redis.base.resource.RedisResource;
import com.netease.nim.camellia.redis.base.resource.RedisSentinelResource;
import com.netease.nim.camellia.redis.base.resource.RedisSentinelSlavesResource;
import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.conf.Constants;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionAddr;
import com.netease.nim.camellia.redis.base.resource.RedisResourceUtil;
import com.netease.nim.camellia.redis.proxy.util.ExecutorUtils;
import com.netease.nim.camellia.redis.proxy.util.Utils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 *
 * Created by caojiajun on 2021/6/25
 */
public class PasswordMaskUtils {

    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();
    static {
        ExecutorUtils.scheduleAtFixedRate(cache::clear, 1, 1, TimeUnit.HOURS);
    }

    private static boolean isMaskEnable() {
        return ProxyDynamicConf.getBoolean("monitor.data.mask.password.enable", Constants.Server.monitorDataMaskPassword);
    }

    public static String maskResource(Resource resource) {
        if (resource == null) return null;
        return maskResource(resource.getUrl());
    }

    public static String maskResource(String url) {
        if (!isMaskEnable()) return url;
        try {
            String maskUrl = cache.get(url);
            if (maskUrl != null) {
                return maskUrl;
            }
            Resource resource = RedisResourceUtil.parseResourceByUrl(new Resource(url));
            if (resource instanceof RedisSentinelResource) {
                String password = ((RedisSentinelResource) resource).getPassword() == null ? null : maskStr(((RedisSentinelResource) resource).getPassword().length());
                String sentinelPassword = ((RedisSentinelResource) resource).getSentinelPassword() == null ? null : maskStr(((RedisSentinelResource) resource).getSentinelPassword().length());
                RedisSentinelResource redisSentinelResource = new RedisSentinelResource(((RedisSentinelResource) resource).getMaster(),
                        ((RedisSentinelResource) resource).getNodes(), ((RedisSentinelResource) resource).getUserName(),
                        password, ((RedisSentinelResource) resource).getDb(), ((RedisSentinelResource) resource).getSentinelUserName(), sentinelPassword);
                cache.put(url, redisSentinelResource.getUrl());
                return redisSentinelResource.getUrl();
            } else if (resource instanceof RedisSentinelSlavesResource) {
                String password = ((RedisSentinelSlavesResource) resource).getPassword() == null ? null : maskStr(((RedisSentinelSlavesResource) resource).getPassword().length());
                String sentinelPassword = ((RedisSentinelSlavesResource) resource).getSentinelPassword() == null ? null : maskStr(((RedisSentinelSlavesResource) resource).getSentinelPassword().length());
                RedisSentinelSlavesResource redisSentinelSlavesResource = new RedisSentinelSlavesResource(((RedisSentinelSlavesResource) resource).getMaster(),
                        ((RedisSentinelSlavesResource) resource).getNodes(), ((RedisSentinelSlavesResource) resource).getUserName(),
                        password, ((RedisSentinelSlavesResource) resource).isWithMaster(), ((RedisSentinelSlavesResource) resource).getDb(),
                        ((RedisSentinelSlavesResource) resource).getSentinelUserName(), sentinelPassword);
                cache.put(url, redisSentinelSlavesResource.getUrl());
                return redisSentinelSlavesResource.getUrl();
            } else if (resource instanceof RedisResource || resource instanceof RedissResource) {
                //fork 补丁：带两阶段认证辅助凭证的 redis/rediss 资源，helper 密码在 URL 参数段，
                //下方通用分支只遮 @ 前的账号密码段、参数段会原样带出——这里显式重建遮蔽后的 URL
                String userName;
                String password;
                int db;
                String host;
                int port;
                String helperUserName = null;
                String maskedHelperPassword = null;
                String maskedPassword;
                boolean rediss;
                if (resource instanceof RedissResource) {
                    RedissResource redissResource = (RedissResource) resource;
                    userName = redissResource.getUserName();
                    password = redissResource.getPassword();
                    db = redissResource.getDb();
                    host = redissResource.getHost();
                    port = redissResource.getPort();
                    helperUserName = redissResource.getHelperUserName();
                    maskedHelperPassword = redissResource.getHelperPassword() == null ? null : maskStr(redissResource.getHelperPassword().length());
                    maskedPassword = password == null ? null : maskStr(password.length());
                    rediss = true;
                } else {
                    RedisResource redisResource = (RedisResource) resource;
                    userName = redisResource.getUserName();
                    password = redisResource.getPassword();
                    db = redisResource.getDb();
                    host = redisResource.getHost();
                    port = redisResource.getPort();
                    helperUserName = redisResource.getHelperUserName();
                    maskedHelperPassword = redisResource.getHelperPassword() == null ? null : maskStr(redisResource.getHelperPassword().length());
                    maskedPassword = password == null ? null : maskStr(password.length());
                    rediss = false;
                }
                String maskedUrl;
                if (helperUserName != null) {
                    maskedUrl = rediss
                            ? new RedissResource(host, port, userName, maskedPassword, db, helperUserName, maskedHelperPassword).getUrl()
                            : new RedisResource(host, port, userName, maskedPassword, db, helperUserName, maskedHelperPassword).getUrl();
                } else {
                    maskedUrl = rediss
                            ? new RedissResource(host, port, userName, maskedPassword, db).getUrl()
                            : new RedisResource(host, port, userName, maskedPassword, db).getUrl();
                }
                cache.put(url, maskedUrl);
                return maskedUrl;
            }

            int i = url.indexOf("://");
            int j = url.lastIndexOf("@");
            String userNameAndPassword = url.substring(i + 3, j);
            if (userNameAndPassword.length() != 0) {
                int k = userNameAndPassword.indexOf(":");
                if (k != -1) {
                    userNameAndPassword = userNameAndPassword.substring(0, k) + ":" + maskStr(userNameAndPassword.length() - k - 1);
                } else {
                    userNameAndPassword = maskStr(userNameAndPassword.length());
                }
            }
            maskUrl = url.substring(0, i+3) + userNameAndPassword + url.substring(j);
            cache.put(url, maskUrl);
            return maskUrl;
        } catch (Exception e) {
            return url;
        }
    }

    public static String maskAddrs(Collection<RedisConnectionAddr> addrs) {
        if (addrs == null) return null;
        List<String> list = new ArrayList<>();
        for (RedisConnectionAddr addr : addrs) {
            list.add(maskAddr(addr));
        }
        return list.toString();
    }

    public static String maskAddr(RedisConnectionAddr addr) {
        if (addr == null) return null;
        return maskAddr(addr.getUrl());
    }

    /**
     * 监控展示面的地址脱敏：受 monitor.data.mask.password.enable 总开关控制，关闭时保留上游原语义。
     * 认证日志（AUTH/连接凭证）不得调用本方法，应使用 {@link #maskAddrForAuth(String)}。
     */
    public static String maskAddr(String addr) {
        if (!isMaskEnable()) return addr;
        return maskAddrAlways(addr);
    }

    /**
     * 认证日志的地址脱敏：不受 monitor.data.mask.password.enable 监控开关影响——关闭监控脱敏不能打开
     * AUTH/连接凭证的泄漏面。原 {@link #maskAddr(String)} 的开关语义保持不变，供非认证监控展示面使用。
     */
    public static String maskAddrForAuth(String addr) {
        return maskAddrAlways(addr);
    }

    private static String maskAddrAlways(String addr) {
        try {
            String maskAddr = cache.get(addr);
            if (maskAddr != null) {
                return maskAddr;
            }
            int i = addr.lastIndexOf("@");
            if (i == 0) return addr;
            String substring = addr.substring(0, i);
            int k = substring.indexOf(":");
            if (k != -1) {
                substring = substring.substring(0, k) + ":" + maskStr(substring.length() - k - 1);
            } else {
                substring = maskStr(substring.length());
            }
            maskAddr = substring + addr.substring(i);
            cache.put(addr, maskAddr);
            return maskAddr;
        } catch (Exception e) {
            return addr;
        }
    }

    public static ResourceTable maskResourceTable(ResourceTable resourceTable) {
        if (!isMaskEnable()) return resourceTable;
        String readableResourceTable = ReadableResourceTableUtil.readableResourceTable(resourceTable);
        ResourceTable resourceTable1 = ReadableResourceTableUtil.parseTable(readableResourceTable);
        return ResourceTransferUtil.transfer(resourceTable1,
                resource -> RedisResourceUtil.parseResourceByUrl(new Resource(maskResource(resource.getUrl()))));
    }

    public static String maskStr(int len) {
        StringBuilder builder = new StringBuilder();
        for (int i=0; i<len; i++) {
            builder.append("*");
        }
        return builder.toString();
    }

    /**
     * 客户端命令的日志脱敏形态（fork 补丁，plan Task 0.4 Step 5，spec 定案 36）：
     * 把命令参数拼成空格分隔的日志串，其中 AUTH/HELLO 的密码参数置换为固定 {@code *****}。
     * 调用点是 CommandsRouter.route 的 debug 日志拼装——那里把整条命令的参数原样打进日志，
     * AUTH/HELLO 的密码会跟着泄漏（上游 1.4.3 现状；上游侧 receive/send 日志只打命令名，无泄漏）。
     * 只动日志形态，不改命令对象本身（返回的是新拼的字符串，参数数组零改动）。
     *
     * <p>遮蔽规则（与 auth 包的解析逐条对齐）：AUTH 恒遮最后一个参数（单参数形态
     * {@code AUTH password}、双参数形态 {@code AUTH username password}）；HELLO 遮 AUTH 关键字
     * 后第二个位置的参数（HelloCommandUtil 同款下标关系：objects[i]="AUTH" 时
     * password=objects[i+2]）；其余命令（含参数里碰巧出现 "AUTH" 字样的非 AUTH/HELLO 命令）
     * 一律不遮——密码面只在 AUTH/HELLO 两条命令上。
     */
    public static String maskCommand(Command command) {
        byte[][] objects = command.getObjects();
        if (objects == null || objects.length == 0) {
            return "";
        }
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < objects.length; i++) {
            if (i > 0) {
                builder.append(" ");
            }
            if (isPasswordArg(command.getRedisCommand(), objects, i)) {
                builder.append("*****");
            } else {
                builder.append(Utils.bytesToString(objects[i]));
            }
        }
        return builder.toString();
    }

    /**
     * 判断第 i 个参数是否是密码参数（规则见 {@link #maskCommand} 的 javadoc）。
     */
    private static boolean isPasswordArg(RedisCommand redisCommand, byte[][] objects, int i) {
        if (i == 0 || redisCommand == null) {
            return false;
        }
        //AUTH：最后一个参数是密码（单参数形态 AUTH password、双参数形态 AUTH username password，
        //与 DefaultSentinelModeProcessor 的解析下标一致）；超过两个参数是非法语法，遮最后一个保底
        if (redisCommand == RedisCommand.AUTH) {
            return i == objects.length - 1;
        }
        //HELLO：objects[i]="AUTH" 时 username=objects[i+1]、password=objects[i+2]
        //（HelloCommandUtil 同款下标关系）
        if (redisCommand == RedisCommand.HELLO) {
            return i >= 3 && Utils.bytesToString(objects[i - 2]).equalsIgnoreCase("AUTH");
        }
        return false;
    }
}
