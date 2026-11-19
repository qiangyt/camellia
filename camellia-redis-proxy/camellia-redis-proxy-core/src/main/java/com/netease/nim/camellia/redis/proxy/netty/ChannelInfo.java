package com.netease.nim.camellia.redis.proxy.netty;

import com.netease.nim.camellia.redis.proxy.command.CommandTaskQueue;
import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.conf.GlobalRedisProxyEnv;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.http.HttpCommandTask;
import com.netease.nim.camellia.redis.proxy.http.HttpCommandTaskQueue;
import com.netease.nim.camellia.redis.proxy.monitor.ProxyMonitorCollector;
import com.netease.nim.camellia.redis.proxy.monitor.UpstreamFailMonitor;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.upstream.IUpstreamClient;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnection;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionAddr;
import com.netease.nim.camellia.redis.proxy.upstream.connection.RedisConnectionHub;
import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;
import com.netease.nim.camellia.redis.proxy.util.TimeCache;
import com.netease.nim.camellia.tools.utils.BytesKey;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.AttributeKey;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 *
 * Created by caojiajun on 2019/11/6.
 */
public class ChannelInfo {

    private static final AttributeKey<ChannelInfo> ATTRIBUTE_KEY = AttributeKey.valueOf("CI");

    private static final AtomicLong idGen = new AtomicLong(0);

    private final long id = idGen.incrementAndGet();

    private final String consid;
    private final long createTime = TimeCache.currentMillis;
    private long updateTime = TimeCache.currentMillis;
    private RedisCommand lastCommand = null;
    private ChannelStats channelStats = ChannelStats.NO_AUTH;
    private final ChannelHandlerContext ctx;
    /**
     * 接受命令的队列
     * The queue for accepting commands
     */
    private final CommandTaskQueue commandTaskQueue;
    private volatile ConcurrentHashMap<String, RedisConnection> bindRedisConnectionCache;
    private volatile ConcurrentHashMap<String, RedisConnection> bindSubscribeRedisConnectionCache;
    private RedisConnection bindConnection = null;
    private int bindSlot = -1;
    private boolean inTransaction = false;
    private boolean inSubscribe = false;
    /**
     * 连接代理的客户端地址
     * The client address of the proxy server.
     */
    private SocketAddress clientSocketAddress;
    private final boolean fromCport;
    private final ChannelType channelType;
    private HttpCommandTaskQueue httpCommandTaskQueue;
    private volatile ConcurrentHashMap<BytesKey, Boolean> subscribeChannels;
    private volatile ConcurrentHashMap<BytesKey, Boolean> psubscribeChannels;
    private volatile ConcurrentHashMap<BytesKey, Boolean> ssubscribeChannels;
    private volatile long subscribeCount = 0;
    private volatile long ssubscribeCount = 0;

    private boolean transactionTag = false;

    private Command cachedMultiCommand;

    private volatile List<Command> cachedCommands;//for transaction commands multi-write

    /**
     * 事务内全量有序命令记录（fork 补丁，plan Task 0.4 Step 5，spec 定案 31）。
     * 与上面只记 WRITE、只用于 multi-write 重放的 cachedCommands 不同：本记录读写都记、
     * 顺序与客户端命令序一致，条目是发送形态深拷贝（见 {@link TransactionRecordEntry}），
     * 用途是 EXEC 回包到达时按序配对逐项做响应侧转换 + 虚拟占位合成 OK。
     * 与上游 cachedCommands（重放共享原 Command 实例）刻意分开、互不影响。
     */
    private final ArrayDeque<TransactionRecordEntry> transactionRecord = new ArrayDeque<>();

    private long lastCommandMoveTime;

    private String clientName;
    private Long bid;
    private String bgroup;
    private String userName;
    private int multi = -1;

    private int db = -1;

    private String sourceAddress = null;
    private int sourcePort = -1;

    public ChannelInfo() {
        this.consid = null;
        this.ctx = null;
        this.clientSocketAddress = null;
        this.commandTaskQueue = null;
        this.fromCport = false;
        this.channelType = ChannelType.unknown;
    }

    private ChannelInfo(ChannelHandlerContext ctx, ChannelType channelType) {
        this.ctx = ctx;
        this.consid = UUID.randomUUID().toString();
        this.clientSocketAddress = ctx.channel().remoteAddress();
        this.commandTaskQueue = new CommandTaskQueue(this);
        SocketAddress socketAddress = ctx.channel().localAddress();
        this.channelType = channelType;
        if (socketAddress instanceof InetSocketAddress) {
            this.fromCport = ((InetSocketAddress) socketAddress).getPort() == GlobalRedisProxyEnv.getCport();
        } else {
            this.fromCport = false;
        }
        if (channelType == ChannelType.http) {
            httpCommandTaskQueue = new HttpCommandTaskQueue(this);
        }
    }

    /**
     * 初始化ChannelInfo
     * @param ctx ChannelHandlerContex
     * @param channelType channelType
     * @return ChannelInfo ChannelInfo
     */
    public static ChannelInfo init(ChannelHandlerContext ctx, ChannelType channelType) {
        ChannelInfo channelInfo = new ChannelInfo(ctx, channelType);
        ctx.channel().attr(ATTRIBUTE_KEY).set(channelInfo);
        if (channelType != ChannelType.http) {
            ReplyFlushEncoder.init(ctx);
        }
        return channelInfo;
    }

    /**
     * 获取ChannelInfo
     * @param ctx ChannelHandlerContext
     * @return ChannelInfo
     */
    public static ChannelInfo get(ChannelHandlerContext ctx) {
        if (ctx == null) return null;
        return ctx.channel().attr(ATTRIBUTE_KEY).get();
    }

    public CommandTaskQueue getCommandTaskQueue() {
        return commandTaskQueue;
    }

    public void updateBindRedisConnectionCache(RedisConnection redisConnection) {
        if (channelType == ChannelType.unknown) {
            return;
        }
        if (bindRedisConnectionCache == null) {
            synchronized (this) {
                if (bindRedisConnectionCache == null) {
                    bindRedisConnectionCache = new ConcurrentHashMap<>();
                }
            }
        }
        bindRedisConnectionCache.put(redisConnection.getAddr().getUrl(), redisConnection);
    }

    public RedisConnection tryAcquireBindRedisConnection(RedisConnectionAddr addr) {
        if (channelType == ChannelType.unknown) {
            return null;
        }
        if (bindRedisConnectionCache != null && !bindRedisConnectionCache.isEmpty()) {
            RedisConnection connection = bindRedisConnectionCache.get(addr.getUrl());
            if (connection != null && connection.isValid()) {
                return connection;
            }
        }
        return null;
    }

    public RedisConnection acquireBindRedisConnection(IUpstreamClient upstreamClient, RedisConnectionAddr addr) {
        if (channelType == ChannelType.unknown) {
            return null;
        }
        if (bindRedisConnectionCache != null && !bindRedisConnectionCache.isEmpty()) {
            RedisConnection connection = bindRedisConnectionCache.get(addr.getUrl());
            if (connection != null && connection.isValid()) {
                connection.stopIdleCheck();
                return connection;
            }
        }
        RedisConnection connection = RedisConnectionHub.getInstance().newConnection(upstreamClient, addr);
        if (connection == null || !connection.isValid()) return null;
        if (bindRedisConnectionCache == null) {
            synchronized (this) {
                if (bindRedisConnectionCache == null) {
                    bindRedisConnectionCache = new ConcurrentHashMap<>();
                }
            }
        }
        bindRedisConnectionCache.put(addr.getUrl(), connection);
        return connection;
    }

    public RedisConnection acquireBindSubscribeRedisConnection(IUpstreamClient upstreamClient, RedisConnectionAddr addr) {
        if (channelType == ChannelType.unknown) {
            return null;
        }
        if (bindSubscribeRedisConnectionCache != null && !bindSubscribeRedisConnectionCache.isEmpty()) {
            RedisConnection connection = bindSubscribeRedisConnectionCache.get(addr.getUrl());
            if (connection != null && connection.isValid()) {
                connection.stopIdleCheck();
                return connection;
            }
        }
        RedisConnection connection = RedisConnectionHub.getInstance().newConnection(upstreamClient, addr);
        if (connection == null || !connection.isValid()) return null;
        if (bindSubscribeRedisConnectionCache == null) {
            synchronized (this) {
                if (bindSubscribeRedisConnectionCache == null) {
                    bindSubscribeRedisConnectionCache = new ConcurrentHashMap<>();
                }
            }
        }
        bindSubscribeRedisConnectionCache.put(addr.getUrl(), connection);
        return connection;
    }

    public ConcurrentHashMap<String, RedisConnection> getBindSubscribeRedisConnectionCache() {
        return bindSubscribeRedisConnectionCache;
    }

    public ConcurrentHashMap<String, RedisConnection> getBindRedisConnectionCache() {
        return bindRedisConnectionCache;
    }

    public void clear() {
        commandTaskQueue.clear();
        inSubscribe = false;
        inTransaction = false;
        clearTransactionRecord();
    }

    public ChannelHandlerContext getCtx() {
        return ctx;
    }

    public ChannelFuture writeAndFlush(Command command, Object object) {
        if (channelType == ChannelType.http) {
            HttpCommandTask httpCommandTask = command.getHttpCommandTask();
            if (httpCommandTask == null) {
                throw new IllegalArgumentException("illegal http command");
            }
            httpCommandTask.write(object);
            DefaultChannelPromise future = new DefaultChannelPromise(ctx.channel());
            future.setSuccess();
            return future;
        } else {
            return ctx.writeAndFlush(object);
        }
    }

    public ChannelFuture writeAndFlush(Object object) {
        if (channelType == ChannelType.http) {
            throw new IllegalArgumentException("illegal invoke in http channel");
        } else {
            return ctx.writeAndFlush(object);
        }
    }


    public ChannelType getChannelType() {
        return channelType;
    }

    public String getConsid() {
        return consid;
    }

    public ChannelStats getChannelStats() {
        return channelStats;
    }

    public void setChannelStats(ChannelStats channelStats) {
        this.channelStats = channelStats;
    }

    public String getClientName() {
        return clientName;
    }

    public void setClientName(String clientName) {
        this.clientName = clientName;
    }

    public Long getBid() {
        return bid;
    }

    public void setBid(Long bid) {
        this.bid = bid;
    }

    public String getBgroup() {
        return bgroup;
    }

    public SocketAddress getClientSocketAddress() {
        return clientSocketAddress;
    }

    public void setBgroup(String bgroup) {
        this.bgroup = bgroup;
    }

    public RedisConnection getBindConnection() {
        return bindConnection;
    }

    public boolean isInTransaction() {
        return inTransaction;
    }

    public void setInTransaction(boolean inTransaction) {
        this.inTransaction = inTransaction;
        if (!inTransaction) {
            this.transactionTag = false;
            this.multi = -1;
        }
        if (inTransaction) {
            this.multi = 0;
        }
    }

    public void setBindConnection(RedisConnection bindConnection) {
        this.bindConnection = bindConnection;
    }

    public void setBindConnection(int bindSlot, RedisConnection bindConnection) {
        if (bindSlot >= 0 && bindConnection == null) {
            return;
        }
        this.bindConnection = bindConnection;
        this.bindSlot = bindSlot;
    }

    public int getBindSlot() {
        return bindSlot;
    }

    public void updateCachedMultiCommand(Command command) {
        this.cachedMultiCommand = command;
    }

    public Command getCachedMultiCommand() {
        return this.cachedMultiCommand;
    }

    public void addInTransactionCommands(Command command) {
        if (command.isBlocking()) {
            ErrorLogCollector.collect(ChannelInfo.class, "blocking command do not support transaction multi-write");
            return;
        }
        if (cachedCommands == null) {
            synchronized (this) {
                if (cachedCommands == null) {
                    cachedCommands = new ArrayList<>();
                }
            }
        }
        cachedCommands.add(command);
    }

    public void flushInTransactionCommands(int db, IUpstreamClient upstreamClient) {
        if (upstreamClient == null) return;
        if (cachedCommands == null) return;
        if (cachedCommands.isEmpty()) return;
        List<CompletableFuture<Reply>> futureList = new ArrayList<>();
        for (Command command : cachedCommands) {
            CompletableFuture<Reply> future = new CompletableFuture<>();
            if (ProxyMonitorCollector.isMonitorEnable()) {
                UpstreamFailMonitor.stats(upstreamClient.getResource().getUrl(), command, future);
            }
            futureList.add(future);
        }
        upstreamClient.sendCommand(db, cachedCommands, futureList);
    }

    public void clearInTransactionCommands() {
        if (cachedCommands == null) return;
        cachedCommands.clear();
    }

    /**
     * 记录一条上游已 QUEUED 的真实命令（fork 补丁，spec 定案 31）。
     * 深拷贝命令参数数组（外层与内层逐层数组拷贝——参数字节内容从不被原位写，改写都是换新数组，
     * 逐层拷贝保证记录与原 Command 双向隔离：回复链路反向剥原参数不影响记录，EXEC 逐项转换
     * 用记录也不污染原命令）。拷贝出的 Command 挂在原命令同一个 ChannelInfo 上，
     * 这样 EXEC 回包时它的 commandContext（bid/bgroup/客户端地址）与请求一致。
     * 必须在回复侧插件处理之前调用——那一刻参数还是发送形态（物理值）。
     */
    public void recordTransactionCommand(Command command) {
        if (command == null) return;
        byte[][] objects = command.getObjects();
        if (objects == null) return;
        byte[][] objectsCopy = new byte[objects.length][];
        for (int i = 0; i < objects.length; i++) {
            byte[] item = objects[i];
            if (item == null) {
                objectsCopy[i] = null;
                continue;
            }
            byte[] itemCopy = new byte[item.length];
            System.arraycopy(item, 0, itemCopy, 0, item.length);
            objectsCopy[i] = itemCopy;
        }
        Command copy = new Command(objectsCopy);
        copy.setChannelInfo(command.getChannelInfo());
        synchronized (transactionRecord) {
            transactionRecord.addLast(new TransactionRecordEntry(copy, false));
        }
    }

    /**
     * 记录一条虚拟占位（fork 补丁，spec 定案 28）：被 proxy 本地拦截、没发上游的事务内命令
     * （典型：SELECT）。EXEC 回包重整时在该位置合成 +OK。占位登记的拦截入口 Phase 1 由
     * 安全插件接线，本方法只提供占位登记机制。
     *
     * <p><b>调用方契约（fromPlugin）</b>：拦截方必须经插件路径（{@code replyCompleted(reply, fromPlugin=true)}）
     * 回 QUEUED——fromPlugin=true 时 CommandTask 跳过 TransactionUtils 的 QUEUED 登记；若走非插件路径
     * 回 QUEUED，CommandTask 的 QUEUED 分支会把该命令再登记一条真实条目，叠加本占位
     * → 事务记录计数永久失配，该连接每个 EXEC 都 fail-loud 原样透传
     * （kailash 侧 KailashProxySecurityPlugin 的 SELECT 处理即按此契约接线）。
     */
    public void recordVirtualTransactionCommand() {
        synchronized (transactionRecord) {
            transactionRecord.addLast(new TransactionRecordEntry(null, true));
        }
    }

    /**
     * 清空事务记录（MULTI 开始新事务 / DISCARD 放弃 / EXEC 回包处理完毕时调用）。
     */
    public void clearTransactionRecord() {
        synchronized (transactionRecord) {
            transactionRecord.clear();
        }
    }

    /**
     * 事务记录快照（顺序与客户端命令序一致）。返回的是拷贝列表，遍历期间记录可安全变更。
     */
    public List<TransactionRecordEntry> getTransactionRecordSnapshot() {
        synchronized (transactionRecord) {
            return new ArrayList<>(transactionRecord);
        }
    }

    public int getTransactionRecordSize() {
        synchronized (transactionRecord) {
            return transactionRecord.size();
        }
    }

    public void addSubscribeChannels(byte[]...channels) {
        if (channels == null) return;
        if (subscribeChannels == null) {
            synchronized (this) {
                if (subscribeChannels == null) {
                    subscribeChannels = new ConcurrentHashMap<>();
                }
            }
        }
        for (byte[] channel : channels) {
            subscribeChannels.put(new BytesKey(channel), true);
            setInSubscribe(true);
        }
    }

    public void removeSubscribeChannels(byte[]...channels) {
        if (subscribeChannels == null) return;
        if (channels == null) return;
        for (byte[] channel : channels) {
            subscribeChannels.remove(new BytesKey(channel));
        }
    }

    public void addPSubscribeChannels(byte[]...channels) {
        if (channels == null) return;
        if (psubscribeChannels == null) {
            synchronized (this) {
                if (psubscribeChannels == null) {
                    psubscribeChannels = new ConcurrentHashMap<>();
                }
            }
        }
        for (byte[] channel : channels) {
            psubscribeChannels.put(new BytesKey(channel), true);
            setInSubscribe(true);
        }
    }

    public void addSSubscribeChannels(byte[]...channels) {
        if (channels == null) return;
        if (ssubscribeChannels == null) {
            synchronized (this) {
                if (ssubscribeChannels == null) {
                    ssubscribeChannels = new ConcurrentHashMap<>();
                }
            }
        }
        for (byte[] channel : channels) {
            ssubscribeChannels.put(new BytesKey(channel), true);
            setInSubscribe(true);
        }
    }

    public void removePSubscribeChannels(byte[]...channels) {
        if (psubscribeChannels == null) return;
        if (channels == null) return;
        for (byte[] channel : channels) {
            psubscribeChannels.remove(new BytesKey(channel));
        }
    }

    public void removeSSubscribeChannels(byte[]...channels) {
        if (ssubscribeChannels == null) return;
        if (channels == null) return;
        for (byte[] channel : channels) {
            ssubscribeChannels.remove(new BytesKey(channel));
        }
    }

    public boolean hasSubscribeChannels() {
        if (subscribeChannels != null && !subscribeChannels.isEmpty())  {
            return true;
        }
        if (psubscribeChannels != null && !psubscribeChannels.isEmpty()) {
            return true;
        }
        if (ssubscribeChannels != null && !ssubscribeChannels.isEmpty()) {
            return true;
        }
        return false;
    }

    public void updateSubscribeCount(long subscribeCount) {
        this.subscribeCount = subscribeCount;
    }

    public void updateSSubscribeCount(long ssubscribeCount) {
        this.ssubscribeCount = ssubscribeCount;
    }

    public boolean isSubscribeCountZero() {
        if (hasSubscribeChannels()) {
            return false;
        }
        return subscribeCount == 0 && ssubscribeCount == 0;
    }

    public boolean isInSubscribe() {
        return inSubscribe;
    }

    public void setInSubscribe(boolean inSubscribe) {
        if (this.inSubscribe && !inSubscribe) {
            ReplyFlushEncoder.reset(ctx);
        }
        this.inSubscribe = inSubscribe;
    }

    public long getLastCommandMoveTime() {
        return lastCommandMoveTime;
    }

    public void setLastCommandMoveTime(long lastCommandMoveTime) {
        this.lastCommandMoveTime = lastCommandMoveTime;
    }

    public boolean isFromCport() {
        return fromCport;
    }

    public int getDb() {
        return db;
    }

    public void setDb(int db) {
        this.db = db;
    }

    public boolean isTransactionTag() {
        return transactionTag;
    }

    public void setTransactionTag(boolean transactionTag) {
        this.transactionTag = transactionTag;
    }

    public long getId() {
        return id;
    }

    public long getAge() {
        return (TimeCache.currentMillis - createTime) / 1000L;
    }

    public int getSub() {
        if (subscribeChannels == null) {
            return 0;
        }
        return subscribeChannels.size();
    }

    public int getPSub() {
        if (psubscribeChannels == null) {
            return 0;
        }
        return psubscribeChannels.size();
    }

    public int getMulti() {
        if (inTransaction) {
            return multi;//这里实现是不严格的
        }
        return -1;
    }

    public long getIdle() {
        return (TimeCache.currentMillis - updateTime) / 1000L;
    }

    public void active(List<Command> commands) {
        try {
            if (commands.isEmpty()) return;
            updateTime = TimeCache.currentMillis;
            lastCommand = commands.get(commands.size() - 1).getRedisCommand();
            if (inTransaction) {
                multi += commands.size();
            }
        } catch (Exception e) {
            ErrorLogCollector.collect(ChannelInfo.class, "active error", e);
        }
    }

    public String getCmd() {
        if (lastCommand == null) {
            return "NULL";
        }
        return lastCommand.strRaw();
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    public String getUserName() {
        if (userName == null) {
            return "default";
        }
        return userName;
    }

    public String getAddr() {
        try {
            if (sourceAddress != null && sourcePort > 0) {
                return sourceAddress + ":" + sourcePort;
            }
            SocketAddress address = ctx.channel().remoteAddress();
            if (address instanceof InetSocketAddress) {
                String ip = ((InetSocketAddress) address).getAddress().getHostAddress();
                int port = ((InetSocketAddress) address).getPort();
                return ip + ":" + port;
            }
            return null;
        } catch (Exception e) {
            ErrorLogCollector.collect(ChannelInfo.class, "parse addr for client info error", e);
            return null;
        }
    }

    public String getSourceAddress() {
        try {
            if (sourceAddress != null) {
                return sourceAddress;
            }
            SocketAddress address = ctx.channel().remoteAddress();
            if (address instanceof InetSocketAddress) {
                return ((InetSocketAddress) address).getAddress().getHostAddress();
            }
            return null;
        } catch (Exception e) {
            ErrorLogCollector.collect(ChannelInfo.class, "parse source addr error", e);
            return null;
        }
    }

    public String getLAddr() {
        try {
            SocketAddress address = ctx.channel().localAddress();
            if (address instanceof InetSocketAddress) {
                String ip = ((InetSocketAddress) address).getAddress().getHostAddress();
                int port = ((InetSocketAddress) address).getPort();
                return ip + ":" + port;
            }
            return null;
        } catch (Exception e) {
            ErrorLogCollector.collect(ChannelInfo.class, "parse laddr for client info error", e);
            return null;
        }
    }

    public boolean getAuth() {
        return channelStats == ChannelStats.AUTH_OK;
    }

    public void updateSourceAddr(String sourceAddress, int sourcePort) {
        this.sourceAddress = sourceAddress;
        this.sourcePort = sourcePort;
        this.clientSocketAddress = new InetSocketAddress(sourceAddress, sourcePort);
    }

    public HttpCommandTaskQueue getHttpCommandTaskQueue() {
        return httpCommandTaskQueue;
    }

    public static enum ChannelStats {
        AUTH_OK,
        NO_AUTH,
        INVALID,
        ;
    }
}
