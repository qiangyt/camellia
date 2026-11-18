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
     * 写标记覆盖（fork 补丁，plan Task 0.4 Step 5，spec §11）：SORT/SORT_RO 带 STORE、
     * GEORADIUS/GEORADIUSBYMEMBER 带 STORE/STOREDIST 时，ns 形态 converter 改写 STORE 目标 key
     * 的同时置位——命令从 READ 变读写，路由/传播按写命令处理（防 STORE 写被当只读发到 slave）。
     * channel-only converter 形态不发生改写、也不会置位（spec 定案 26 边界）。
     */
    private boolean writeCommand = false;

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
     * ns 形态 converter 对 SORT/GEO 的 STORE 目标 key 改写成功时调用（fork 补丁）：
     * 把本命令实例标记为写命令。只影响本命令实例，不改 RedisCommand 枚举的全局定义。
     */
    public void markWriteCommand() {
        this.writeCommand = true;
    }

    /**
     * 本命令是否按写命令处理（fork 补丁）：带写标记（SORT/GEO 的 STORE 变体）为写，
     * 否则回落到 RedisCommand 枚举的类型定义。路由/传播侧的读写判断应走本方法而不是直接读
     * {@code redisCommand.getType()}，否则 STORE 写会被当只读处理。
     */
    public boolean isWriteCommand() {
        if (writeCommand) {
            return true;
        }
        RedisCommand redisCommand = getRedisCommand();
        return redisCommand != null && redisCommand.getType() == RedisCommand.Type.WRITE;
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
