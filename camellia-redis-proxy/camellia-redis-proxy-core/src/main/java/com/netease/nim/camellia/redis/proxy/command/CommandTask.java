package com.netease.nim.camellia.redis.proxy.command;

import com.netease.nim.camellia.redis.proxy.plugin.ProxyPlugin;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyPluginResponse;
import com.netease.nim.camellia.redis.proxy.plugin.ProxyReply;
import com.netease.nim.camellia.redis.proxy.plugin.rewrite.RouteRewriteResult;
import com.netease.nim.camellia.redis.proxy.reply.Reply;
import com.netease.nim.camellia.redis.proxy.util.ErrorLogCollector;

import java.util.List;

/**
 *
 * Created by caojiajun on 2019/12/12.
 */
public class CommandTask {

    private final CommandTaskQueue taskQueue;
    private final Command command;
    private final List<ProxyPlugin> plugins;
    private Reply reply;

    public CommandTask(CommandTaskQueue taskQueue, Command command, List<ProxyPlugin> plugins) {
        this.command = command;
        this.taskQueue = taskQueue;
        this.plugins = plugins;
    }

    public List<ProxyPlugin> getPlugins() {
        return plugins;
    }

    public void replyCompleted(Reply reply, boolean fromPlugin) {
        replyCompleted(reply, fromPlugin, false);
    }

    public RouteRewriteResult replyCompleted(Reply reply, boolean fromPlugin, boolean supportRedirect) {
        try {
            //fork 补丁（plan Task 0.4 Step 5，spec 定案 28/31）：事务回包处理——QUEUED 记录/
            //MULTI/DISCARD 清理/EXEC 回包按事务记录重整（虚拟占位合成 OK + 逐项响应侧转换）。
            //必须在插件回复处理之前：QUEUED 记录要抢在回复链路把原命令参数反向剥回逻辑值之前
            //深拷贝；EXEC 重整后插件链（含 converter）看到的是补齐虚拟占位后的完整回复数组。
            if (!fromPlugin) {
                reply = TransactionUtils.onCommandReply(command, reply);
            }
            if (plugins != null && !plugins.isEmpty()) {
                ProxyReply proxyReply = new ProxyReply(command, reply, fromPlugin, supportRedirect);
                for (ProxyPlugin plugin : plugins) {
                    try {
                        ProxyPluginResponse response = plugin.executeReply(proxyReply);
                        if (supportRedirect && response.getRouteRewriterResult() != null) {
                            return response.getRouteRewriterResult();
                        }
                        if (!response.isPass()) {
                            this.reply = response.getReply();
                            this.taskQueue.callback();
                            return null;
                        }
                    } catch (Exception e) {
                        ErrorLogCollector.collect(CommandTask.class, "executeReply error", e);
                    }
                }
            }
            this.reply = reply;
            this.taskQueue.callback();
            return null;
        } catch (Exception e) {
            ErrorLogCollector.collect(CommandTask.class, e.getMessage(), e);
            this.reply = reply;
            this.taskQueue.callback();
            return null;
        }
    }

    public void replyCompleted(Reply reply) {
        replyCompleted(reply, false, false);
    }

    public Command getCommand() {
        return command;
    }

    public Reply getReply() {
        return reply;
    }
}
