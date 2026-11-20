package com.netease.nim.camellia.redis.proxy.command;


import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.enums.RedisKeyword;
import com.netease.nim.camellia.redis.proxy.http.HttpCommandTask;
import com.netease.nim.camellia.redis.proxy.netty.ChannelInfo;
import com.netease.nim.camellia.redis.proxy.util.KeyParser;
import com.netease.nim.camellia.redis.proxy.util.Utils;

import java.util.List;

public class Command {

    private byte[][] objects;
    private String name;
    private RedisCommand redisCommand;
    private ChannelInfo channelInfo;
    private boolean hasCheckBlocking = false;
    private boolean blocking = false;
    private List<byte[]> keys = null;
    private String keysStr = null;
    private CommandContext commandContext;
    private long startNanoTime = -1;
    private HttpCommandTask httpCommandTask;
    /**
     * STORE 写检测的惰性缓存（fork 补丁，终审 Important-5 方案 A）：SORT 带 STORE、
     * GEORADIUS/GEORADIUSBYMEMBER 带 STORE/STOREDIST 时命令从 READ 变读写——枚举类型是静态的
     * 表达不了「按参数变读写」，由 {@link #isWriteCommand()} 自行解析参数判定。识别前移到这里
     * （原来是 ns converter 改写 STORE 目标时才置标记，但 converter 在插件链最后，readOnly/
     * multiWrite 等前置消费者看不到标记）；解析结果按命令实例缓存（hasCheckStoreWrite/storeWrite，
     * 与 hasCheckBlocking/blocking 同款形态），updateObjects 时重置。
     */
    private boolean hasCheckStoreWrite = false;
    private boolean storeWrite = false;

    public Command(byte[][] objects) {
        this.objects = objects;
    }

    public void updateObjects(byte[][] args) {
        this.objects = args;
        this.name = null;
        this.keys = null;
        this.keysStr = null;
        this.hasCheckBlocking = false;
        this.blocking = false;
        this.hasCheckStoreWrite = false;
        this.storeWrite = false;
        this.redisCommand = null;
    }

    public String getName() {
        if (name != null) return name;
        if (objects != null && objects.length > 0) {
            name = new String(objects[0], Utils.utf8Charset).toLowerCase();
        }
        return name;
    }

    public RedisCommand getRedisCommand() {
        if (redisCommand != null) return redisCommand;
        this.redisCommand = RedisCommand.getSupportRedisCommandByName(getName());
        return redisCommand;
    }

    public byte[][] getObjects() {
        return objects;
    }

    public void clearKeysCache() {
        keysStr = null;
        keys = null;
    }

    public void initStartNanoTime() {
        this.startNanoTime = System.nanoTime();
    }

    public long getStartNanoTime() {
        return startNanoTime;
    }

    public List<byte[]> getKeys() {
        if (keys != null) return keys;
        keys = KeyParser.findKeys(this);
        return keys;
    }

    public String getKeysStr() {
        if (keysStr != null) return keysStr;
        List<byte[]> keys = getKeys();
        if (keys.isEmpty()) {
            keysStr = "";
        } else {
            StringBuilder builder = new StringBuilder();
            for (int i=0; i<keys.size(); i++) {
                if (i == keys.size() - 1) {
                    builder.append(Utils.bytesToString(keys.get(i)));
                } else {
                    builder.append(Utils.bytesToString(keys.get(i))).append(",");
                }
            }
            keysStr = builder.toString();
        }
        return keysStr;
    }

    public boolean isBlocking() {
        RedisCommand redisCommand = getRedisCommand();
        if (redisCommand == null) return false;
        RedisCommand.Blocking blocking = redisCommand.isBlocking();
        if (blocking == RedisCommand.Blocking.TRUE) {
            return true;
        }
        if (blocking == RedisCommand.Blocking.FALSE) {
            return false;
        }
        if (hasCheckBlocking) {
            return this.blocking;
        }
        //下面这些命令是否blocking取决于参数
        if (redisCommand == RedisCommand.XREAD || redisCommand == RedisCommand.XREADGROUP) {
            for (byte[] object : getObjects()) {
                String string = new String(object, Utils.utf8Charset);
                if (string.equalsIgnoreCase(RedisKeyword.BLOCK.name())) {
                    this.blocking = true;
                    break;
                }
            }
        }
        hasCheckBlocking = true;
        return this.blocking;
    }

    /**
     * 本命令是否按写命令处理（fork 补丁）：枚举 WRITE 类型为写；SORT 带 STORE、
     * GEORADIUS/GEORADIUSBYMEMBER 带 STORE/STOREDIST（STORE 变体实际写目标 key）也判写——
     * 参数级解析按实例惰性缓存（SORT_RO/_RO 语法上无 STORE，不在解析范围）。
     * 路由/传播/只读门禁的读写判断应走本方法而不是直接读 {@code redisCommand.getType()}，
     * 否则 STORE 写会被当只读处理（readOnly 门禁放过、读写分摊发到 slave）。
     */
    public boolean isWriteCommand() {
        RedisCommand redisCommand = getRedisCommand();
        if (redisCommand != null && redisCommand.getType() == RedisCommand.Type.WRITE) {
            return true;
        }
        if (hasCheckStoreWrite) {
            return storeWrite;
        }
        storeWrite = detectStoreWrite(redisCommand, objects);
        hasCheckStoreWrite = true;
        return storeWrite;
    }

    //STORE 写变体参数解析：SORT 带 STORE 关键字、GEORADIUS/GEORADIUSBYMEMBER 带 STORE/STOREDIST
    //关键字即写（大小写不敏感的 token 等值比较）。GE0 家族其余成员（_RO 变体、GEOSEARCH 等）
    //不走本判定（_RO 语法无 STORE；其余读写性由枚举类型表达）。只在 STORE 变体命令上执行且
    //按实例缓存，热路径（普通命令）零解析成本。
    private static boolean detectStoreWrite(RedisCommand redisCommand, byte[][] objects) {
        if (redisCommand == null || objects == null) {
            return false;
        }
        final boolean geo;
        if (redisCommand == RedisCommand.GEORADIUS || redisCommand == RedisCommand.GEORADIUSBYMEMBER) {
            geo = true;
        } else if (redisCommand == RedisCommand.SORT) {
            geo = false;
        } else {
            return false;
        }
        for (int i = 2; i < objects.length; i++) {
            String arg = Utils.bytesToString(objects[i]);
            if ("STORE".equalsIgnoreCase(arg)) {
                return true;
            }
            if (geo && "STOREDIST".equalsIgnoreCase(arg)) {
                return true;
            }
            if (!geo && ("BY".equalsIgnoreCase(arg) || "GET".equalsIgnoreCase(arg))) {
                //SORT 的 BY/GET pattern 值可能恰好是 "STORE" 字面——只识别选项位：跳过
                //BY/GET 关键字与其后紧邻的 pattern 值（Redis 语法里 STORE 只在选项位出现）
                i++;
            }
        }
        return false;
    }

    public ChannelInfo getChannelInfo() {
        if (channelInfo == null) {
            channelInfo = new ChannelInfo();
        }
        return channelInfo;
    }

    public CommandContext getCommandContext() {
        if (commandContext != null) return commandContext;
        if (channelInfo != null) {
            commandContext = new CommandContext(channelInfo.getBid(), channelInfo.getBgroup(), channelInfo.getClientSocketAddress());
        } else {
            commandContext = new CommandContext(null, null, null);
        }
        return commandContext;
    }

    public void setChannelInfo(ChannelInfo channelInfo) {
        this.channelInfo = channelInfo;
    }

    public HttpCommandTask getHttpCommandTask() {
        return httpCommandTask;
    }

    public void setHttpCommandTask(HttpCommandTask httpCommandTask) {
        this.httpCommandTask = httpCommandTask;
    }

    public void fillParameters(Class<?>[] parameterTypes, Object[] parameters) {
        int position = 0;
        for (Class<?> type : parameterTypes) {
            if (type == byte[].class) {
                if (position >= parameters.length) {
                    throw new IllegalArgumentException("wrong number of arguments for '" + getName() + "' command");
                }
                if (objects.length - 1 > position) {
                    parameters[position] = objects[1 + position];
                }
            } else {
                int left = objects.length - position - 1;
                byte[][] lastArgument = new byte[left][];
                for (int i = 0; i < left; i++) {
                    lastArgument[i] = objects[i + position + 1];
                }
                parameters[position] = lastArgument;
            }
            position++;
        }
    }
}
