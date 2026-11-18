package com.netease.nim.camellia.redis.base.resource;

import com.netease.nim.camellia.core.model.Resource;

/**
 * 格式如下：
 * 1、没有密码
 * rediss://@host:port
 * 2、有密码
 * rediss://password@host:port
 * 3、有密码且有账号
 * rediss://username:password@host:port
 * 4、设置了db
 * rediss://username:password@host:port?db=1
 * 5、带两阶段认证辅助凭证（kailash 固定 db 场景，fork 补丁）
 * rediss://username:password@host:port?db=1&helperUserName=..&helperPassword=..
 * Created by caojiajun on 2019/11/8.
 */
public class RedissResource extends Resource {

    private final String host;
    private final int port;
    private final String password;
    private final String userName;
    private final int db;
    //两阶段认证的辅助用户凭证，语义同 RedisResource（helperUserName/helperPassword URL 参数随资源流动）
    private final String helperUserName;
    private final String helperPassword;

    public RedissResource(String host, int port, String userName, String password, int db) {
        this(host, port, userName, password, db, null, null);
    }

    /**
     * 带两阶段认证辅助凭证的构造：helperUserName/helperPassword 同时非 null 才启用两阶段认证，同时为 null 走原单阶段
     */
    public RedissResource(String host, int port, String userName, String password, int db,
                          String helperUserName, String helperPassword) {
        this.host = host;
        this.port = port;
        this.userName = userName;
        this.password = password;
        this.db = db;
        this.helperUserName = helperUserName;
        this.helperPassword = helperPassword;
        StringBuilder url = new StringBuilder();
        url.append(RedisType.Rediss.getPrefix());
        if (userName != null && password != null) {
            url.append(userName).append(":").append(password);
        } else if (userName == null && password != null) {
            url.append(password);
        }
        url.append("@");
        url.append(host).append(":").append(port);
        boolean withParam = false;
        if (db > 0) {
            url.append("?db=").append(db);
            withParam = true;
        }
        if (helperUserName != null && helperPassword != null) {
            url.append(withParam ? "&" : "?")
                    .append("helperUserName=").append(helperUserName)
                    .append("&helperPassword=").append(helperPassword);
        }
        this.setUrl(url.toString());
    }

    public RedissResource(String host, int port, String userName, String password) {
        this(host, port, userName, password, 0);
    }

    public RedissResource(String host, int port, String password) {
        this(host, port, null, password);
    }

    public String getUserName() {
        return userName;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getPassword() {
        return password;
    }

    public int getDb() {
        return db;
    }

    public String getHelperUserName() {
        return helperUserName;
    }

    public String getHelperPassword() {
        return helperPassword;
    }
}
