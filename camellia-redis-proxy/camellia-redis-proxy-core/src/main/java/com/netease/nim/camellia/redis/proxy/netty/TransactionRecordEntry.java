package com.netease.nim.camellia.redis.proxy.netty;

import com.netease.nim.camellia.redis.proxy.command.Command;

/**
 * 事务记录条目（fork 补丁，plan Task 0.4 Step 5，spec 定案 31）。
 *
 * <p>MULTI/EXEC 之间的每个命令在 {@link ChannelInfo} 的事务记录里占一个条目，分两种：
 * <ul>
 *   <li><b>真实命令</b>（virtual=false）：上游已回 QUEUED 的命令的深拷贝，保存的是
 *       <b>发送形态</b>（请求侧 converter 改写后的物理参数）——EXEC 回包到达时用它逐项驱动
 *       响应侧转换（reverseConvert 剥前缀等）。深拷贝是必须的：回复链路会把原 Command 的参数
 *       数组反向剥回逻辑值（{@code Converters.keyConvert} 的 convert=false 分支原位替换数组元素），
 *       不拷贝则 EXEC 逐项转换拿到的是已被改回逻辑值的参数、配不上物理回复。</li>
 *   <li><b>虚拟占位</b>（virtual=true）：被 proxy 本地拦截、没有发往上游的命令（典型：事务内
 *       SELECT，spec 定案 28）。它占一个回复位但没有上游回复——EXEC 回包重整时在对应位置合成
 *       {@code +OK}，保证客户端看到的回复数与发送的命令数一致。占位的登记入口
 *       （未认证 NOAUTH/事务外本地 OK 的判定与响应）是安全插件域，Phase 1 接线；本类只提供
 *       占位数据结构与 EXEC 合成机制。</li>
 * </ul>
 *
 * <p>线程安全：不可变对象，构造后字段不再变。
 */
public class TransactionRecordEntry {

    /** 真实命令的发送形态深拷贝；虚拟占位为 null。 */
    private final Command command;

    /** true=虚拟占位（本地拦截命令，EXEC 时合成 OK）；false=上游已 QUEUED 的真实命令。 */
    private final boolean virtual;

    public TransactionRecordEntry(Command command, boolean virtual) {
        this.command = command;
        this.virtual = virtual;
    }

    public Command getCommand() {
        return command;
    }

    public boolean isVirtual() {
        return virtual;
    }
}
