package com.netease.nim.camellia.redis.proxy.upstream.connection;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 进程内的假 Redis 服务器（测试共享资产，原为 TwoPhaseAuthTest 的私有内部类，Task 0.3 提取复用）：
 * 只实现测试需要的命令语义（AUTH/PING/SELECT/GET/SET），
 * 按真实 Redis 的 ACL 语义建模：每个用户有密码与允许/拒绝的命令集合（+cmd/-cmd）。
 * 每条收到的命令（含执行时的登录用户、当前 db、AUTH 是否成功）都会记进队列，供测试断言建连命令序列。
 * GET/SET 按 db 维度存取键值（内存 map），供管理 API 的 validate 探针等需要真实数据的场景使用。
 */
public final class FakeAclRedisServer {

    //单个 ACL 用户：密码 + 允许的命令（+cmd）+ 拒绝的命令（-cmd）
    public static final class User {
        final Set<String> allowed = new HashSet<>();
        final Set<String> denied = new HashSet<>();
        volatile String password;

        boolean can(String cmd) {
            return allowed.contains(cmd) && !denied.contains(cmd);
        }
    }

    //一条被记录的命令
    public static final class RecordedCommand {
        final String name;
        final List<String> args;
        final String user;//执行该命令时连接上已登录的用户（未登录为 null）
        final boolean authSuccess;//仅 AUTH 命令有意义：密码是否校验通过

        RecordedCommand(String name, List<String> args, String user, boolean authSuccess) {
            this.name = name;
            this.args = args;
            this.user = user;
            this.authSuccess = authSuccess;
        }

        public String getName() {
            return name;
        }

        public List<String> getArgs() {
            return args;
        }

        public String getUser() {
            return user;
        }

        public boolean isAuthSuccess() {
            return authSuccess;
        }
    }

    private final int port;
    private final Map<String, User> users = new HashMap<>();
    //按 db 分桶的键值存储（GET/SET 语义），模拟真实 redis 的 db 维度隔离
    private final Map<Integer, Map<String, String>> store = new HashMap<>();
    private final LinkedBlockingQueue<RecordedCommand> commands = new LinkedBlockingQueue<>();
    private volatile ServerSocket serverSocket;
    private volatile boolean running = true;
    private volatile int currentDbOfLastConnection = 0;

    public FakeAclRedisServer() throws IOException {
        //绑定 127.0.0.1 随机端口（不用已弃用的三参 ServerSocket 构造，改用 bind 形态）
        ServerSocket socket = new ServerSocket();
        socket.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 64);
        this.serverSocket = socket;
        this.port = socket.getLocalPort();
        Thread acceptThread = new Thread(this::acceptLoop, "fake-redis-accept-" + port);
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    public int getPort() {
        return port;
    }

    public User addUser(String name, String password, Set<String> allowed, Set<String> denied) {
        User user = new User();
        user.password = password;
        user.allowed.addAll(allowed);
        user.denied.addAll(denied);
        users.put(name, user);
        return user;
    }

    //预置一个键值（测试 arrange 用，不经过 RESP 协议、不记命令）
    public void seedValue(int db, String key, String value) {
        synchronized (store) {
            store.computeIfAbsent(db, k -> new HashMap<>()).put(key, value);
        }
    }

    //取走一条被记录的命令（带超时），供测试逐条断言建连序列
    public RecordedCommand awaitCommand(long timeoutMillis) throws InterruptedException {
        return commands.poll(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    //非阻塞快照：诊断失败现场用（看服务端实际收到了哪些命令）
    List<String> snapshotCommands() {
        List<String> lines = new ArrayList<>();
        for (RecordedCommand c : commands) {
            lines.add(c.name + " " + c.args + " (user=" + c.user + ", authSuccess=" + c.authSuccess + ")");
        }
        return lines;
    }

    int getCurrentDbOfLastConnection() {
        return currentDbOfLastConnection;
    }

    public void stop() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException e) {
            //关闭失败不影响测试结论，忽略
        }
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                Thread handler = new Thread(() -> handleConnection(socket), "fake-redis-conn-" + port);
                handler.setDaemon(true);
                handler.start();
            } catch (IOException e) {
                if (running) {
                    //accept 异常但没停服：记一条日志便于排查，不吞栈
                    System.err.println("[fake-redis] accept error, port = " + port + ", " + e);
                }
                return;
            }
        }
    }

    //处理一条连接：连接态（当前登录用户/当前 db）与真实 redis 一致，是连接私有的
    private void handleConnection(Socket socket) {
        String currentUser = null;
        int currentDb = 0;
        try (Socket s = socket) {
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            while (running) {
                List<String> args = readCommand(in);
                if (args == null) {
                    return;
                }
                String name = args.get(0).toLowerCase(Locale.ROOT);
                List<String> cmdArgs = args.subList(1, args.size());
                //记录用大写命令名（redis 命令名大小写不敏感，归一化方便断言）
                String recordName = args.get(0).toUpperCase(Locale.ROOT);
                //记录执行前的登录态：AUTH 本身会改变登录态，"以谁的身份到达"必须看执行前的值
                String userBefore = currentUser;
                String reply;
                boolean authSuccess = true;
                switch (name) {
                    case "auth":
                        if (cmdArgs.size() == 2) {
                            //AUTH user pass
                            User user = users.get(cmdArgs.get(0));
                            if (user != null && user.password.equals(cmdArgs.get(1))) {
                                currentUser = cmdArgs.get(0);
                                reply = "+OK";
                            } else {
                                authSuccess = false;
                                reply = "-WRONGPASS invalid username-password pair or user is disabled.";
                            }
                        } else if (cmdArgs.size() == 1) {
                            //AUTH pass（单参形式只作用于 default 用户，与真实 redis 一致）
                            User user = users.get("default");
                            if (user != null && user.password.equals(cmdArgs.get(0))) {
                                currentUser = "default";
                                reply = "+OK";
                            } else {
                                authSuccess = false;
                                reply = "-WRONGPASS invalid username-password pair or user is disabled.";
                            }
                        } else {
                            authSuccess = false;
                            reply = "-ERR wrong number of arguments for 'auth' command";
                        }
                        break;
                    case "ping":
                        if (currentUser == null) {
                            reply = "-NOAUTH Authentication required.";
                        } else if (!users.get(currentUser).can("ping")) {
                            reply = "-NOPERM this user has no permissions to run the 'ping' command";
                        } else {
                            reply = "+PONG";
                        }
                        break;
                    case "select":
                        if (currentUser == null) {
                            reply = "-NOAUTH Authentication required.";
                        } else if (!users.get(currentUser).can("select")) {
                            reply = "-NOPERM this user has no permissions to run the 'select' command";
                        } else {
                            currentDb = Integer.parseInt(cmdArgs.get(0));
                            currentDbOfLastConnection = currentDb;
                            reply = "+OK";
                        }
                        break;
                    case "get":
                        if (currentUser == null) {
                            reply = "-NOAUTH Authentication required.";
                        } else if (!users.get(currentUser).can("get")) {
                            reply = "-NOPERM this user has no permissions to run the 'get' command";
                        } else {
                            String value;
                            synchronized (store) {
                                Map<String, String> dbStore = store.get(currentDb);
                                value = dbStore == null ? null : dbStore.get(cmdArgs.get(0));
                            }
                            if (value == null) {
                                reply = "$-1\r\n";//nil bulk
                            } else {
                                reply = "$" + value.getBytes(StandardCharsets.UTF_8).length + "\r\n" + value + "\r\n";
                            }
                        }
                        break;
                    case "set":
                        if (currentUser == null) {
                            reply = "-NOAUTH Authentication required.";
                        } else if (!users.get(currentUser).can("set")) {
                            reply = "-NOPERM this user has no permissions to run the 'set' command";
                        } else if (cmdArgs.size() != 2) {
                            reply = "-ERR wrong number of arguments for 'set' command";
                        } else {
                            synchronized (store) {
                                store.computeIfAbsent(currentDb, k -> new HashMap<>()).put(cmdArgs.get(0), cmdArgs.get(1));
                            }
                            reply = "+OK";
                        }
                        break;
                    default:
                        if (currentUser == null) {
                            reply = "-NOAUTH Authentication required.";
                        } else if (!users.get(currentUser).can(name)) {
                            reply = "-NOPERM this user has no permissions to run the '" + name + "' command";
                        } else {
                            reply = "+OK";
                        }
                        break;
                }
                commands.add(new RecordedCommand(recordName, new ArrayList<>(cmdArgs), userBefore, authSuccess));
                out.write((reply + "\r\n").getBytes(StandardCharsets.UTF_8));
                out.flush();
            }
        } catch (Exception e) {
            if (running) {
                //连接处理异常：记日志不吞栈，便于排查测试自身的问题
                System.err.println("[fake-redis] connection error, port = " + port + ", " + e);
            }
        }
    }

    //读一条 RESP 数组命令（camellia 上游只发数组形态），流结束返回 null
    private List<String> readCommand(InputStream in) throws IOException {
        int flag = in.read();
        if (flag < 0) {
            return null;
        }
        if (flag != '*') {
            throw new IOException("expect '*', got " + (char) flag);
        }
        int count = readIntLine(in);
        List<String> args = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int dollar = in.read();
            if (dollar != '$') {
                throw new IOException("expect '$', got " + (char) dollar);
            }
            int len = readIntLine(in);
            byte[] buf = new byte[len];
            int read = 0;
            while (read < len) {
                int n = in.read(buf, read, len - read);
                if (n < 0) {
                    throw new IOException("stream ended in bulk string");
                }
                read += n;
            }
            int cr = in.read();
            int lf = in.read();
            if (cr != '\r' || lf != '\n') {
                throw new IOException("bulk string not terminated by CRLF");
            }
            args.add(new String(buf, StandardCharsets.UTF_8));
        }
        return args;
    }

    //读一行数字（以 CRLF 结尾）
    private int readIntLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int c = in.read();
            if (c < 0) {
                throw new IOException("stream ended in number line");
            }
            if (c == '\n') {
                break;
            }
            if (c != '\r') {
                sb.append((char) c);
            }
        }
        return Integer.parseInt(sb.toString().trim());
    }
}
