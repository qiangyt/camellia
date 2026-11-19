package com.netease.nim.camellia.redis.proxy.admin;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Camellia 内部路由存储（定案 50：路由所有权整体移交 Camellia）。
 *
 * <p>存储形态：目录下每个 slotId 一个 properties 文件（route-&lt;slotId&gt;.properties，文件即本类的私有格式，
 * 外部不得读写）。目录路径来自配置键 admin.route.store.dir（由装配方读取后传入，见 AdminApiServer）。
 *
 * <p>三条不变量（spec §10.1，RouteAdminApiTest 钉住）：
 * <ol>
 * <li>读取失败/解析失败 = 打 ERROR 日志并保留上一份有效配置（内存里的 last-good 副本），绝不解释为路由删除；</li>
 * <li>构造（= 启动）时存储不可读或内容不可解析 = 抛 IllegalStateException 拒绝启动——宁可起不来，
 *     也不能带着空路由表跑起来（空表等价于把所有路由静默删掉）。空目录是合法形态（首次启动，尚无路由）；</li>
 * <li>写入 = temp 文件 + 原子 rename + 0600 权限（进程内单写者，synchronized 足够——管理 API 单实例）。</li>
 * </ol>
 */
public class RouteStore {

    private static final Logger logger = LoggerFactory.getLogger(RouteStore.class);

    //slotId 会直接拼进文件名，必须限定字符集（防路径穿越/特殊字符）
    static final Pattern SLOT_ID_PATTERN = Pattern.compile("[A-Za-z0-9_-]{1,128}");
    private static final String FILE_PREFIX = "route-";
    private static final String FILE_SUFFIX = ".properties";
    private static final String KEY_BACKEND_URL = "backendUrl";
    private static final String KEY_DB = "db";
    private static final String KEY_SLOT_USER = "slotUser";
    private static final String KEY_SLOT_PASSWORD = "slotPassword";
    private static final String KEY_HELPER_USER = "helperUser";
    private static final String KEY_HELPER_PASSWORD = "helperPassword";

    private final Path dir;

    //上一份有效配置（last-good）：所有读路径失败时对外返回的就是它
    private volatile Map<String, StoredRoute> memory = new TreeMap<>();

    /**
     * 构造即启动加载：目录不存在则创建（首次启动合法）；任何路由文件不可读/不可解析
     * 都抛 IllegalStateException——拒启动，不静默给空表。
     *
     * @param dir 存储目录（配置键 admin.route.store.dir 的值）
     */
    public RouteStore(Path dir) {
        if (dir == null) {
            throw new IllegalArgumentException("admin.route.store.dir 未配置（RouteStore 目录不能为空）");
        }
        this.dir = dir;
        try {
            if (!Files.exists(dir)) {
                Files.createDirectories(dir);
                logger.info("[route-store] store dir created, dir = {}", dir);
            }
            if (!Files.isDirectory(dir)) {
                throw new IllegalStateException("route store 路径不是目录, dir = " + dir);
            }
        } catch (IOException e) {
            throw new IllegalStateException("route store 目录不可用, dir = " + dir, e);
        }
        //启动加载：失败直接抛（拒启动）——消息带上具体原因，指出是哪个文件/什么问题
        Map<String, StoredRoute> loaded;
        try {
            loaded = readAllFromDisk();
        } catch (Exception e) {
            throw new IllegalStateException("route store 启动加载失败, 拒绝启动, dir = " + dir + ", reason = " + e.getMessage(), e);
        }
        this.memory = loaded;
        logger.info("[route-store] loaded, dir = {}, route.count = {}", dir, loaded.size());
    }

    /**
     * 一条持久化的路由记录（PUT body 的字段原样落盘；密码只落盘，不进任何日志/监控输出）
     */
    public static final class StoredRoute {
        private final String backendUrl;
        private final int db;
        private final String slotUser;
        private final String slotPassword;
        private final String helperUser;
        private final String helperPassword;

        public StoredRoute(String backendUrl, int db, String slotUser, String slotPassword,
                           String helperUser, String helperPassword) {
            this.backendUrl = backendUrl;
            this.db = db;
            this.slotUser = slotUser;
            this.slotPassword = slotPassword;
            this.helperUser = helperUser;
            this.helperPassword = helperPassword;
        }

        public String getBackendUrl() {
            return backendUrl;
        }

        public int getDb() {
            return db;
        }

        public String getSlotUser() {
            return slotUser;
        }

        public String getSlotPassword() {
            return slotPassword;
        }

        public String getHelperUser() {
            return helperUser;
        }

        public String getHelperPassword() {
            return helperPassword;
        }
    }

    /**
     * 查单个路由（读内存 last-good；内存与磁盘在每次写/读成功后保持一致）
     */
    public synchronized StoredRoute get(String slotId) {
        return memory.get(slotId);
    }

    /**
     * 全量读取（GET /admin/routes 的数据源）：先尝试重读磁盘；读失败/解析失败时
     * 打 ERROR 日志并返回上一份有效配置（内存 last-good），绝不返回空表、绝不抛 500。
     */
    public synchronized Map<String, StoredRoute> getAll() {
        try {
            Map<String, StoredRoute> fresh = readAllFromDisk();
            this.memory = fresh;
            return fresh;
        } catch (Exception e) {
            //不变量①：读失败 ≠ 路由删除。报错保留上一份，GET 继续对账
            logger.error("[route-store] read fail, keep last-good routes, route.count = {}, dir = {}", memory.size(), dir, e);
            return memory;
        }
    }

    /**
     * 写单个路由：temp 文件创建即带 0600（不留 umask 默认 644 的中间窗口），写完原子 rename 到目标文件，
     * 成功后才更新内存。抛 IOException = 写失败（内存未动，调用方据此回滚上层状态）。
     */
    public synchronized void save(String slotId, StoredRoute route) throws IOException {
        checkSlotId(slotId);
        Path target = dir.resolve(FILE_PREFIX + slotId + FILE_SUFFIX);
        Path temp = dir.resolve(FILE_PREFIX + slotId + FILE_SUFFIX + ".tmp");
        try {
            createTempFile(temp);
        } catch (FileAlreadyExistsException e) {
            //上次写崩残留的 temp：清掉重建（重建时权限即收紧）
            Files.delete(temp);
            createTempFile(temp);
        }
        Properties properties = new Properties();
        properties.setProperty(KEY_BACKEND_URL, route.getBackendUrl());
        properties.setProperty(KEY_DB, String.valueOf(route.getDb()));
        properties.setProperty(KEY_SLOT_USER, route.getSlotUser());
        properties.setProperty(KEY_SLOT_PASSWORD, route.getSlotPassword());
        if (route.getHelperUser() != null) {
            properties.setProperty(KEY_HELPER_USER, route.getHelperUser());
            properties.setProperty(KEY_HELPER_PASSWORD, route.getHelperPassword());
        }
        try (OutputStream out = Files.newOutputStream(temp)) {
            properties.store(new OutputStreamWriter(out, StandardCharsets.UTF_8), null);
            out.flush();
        }
        try {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            logger.warn("[route-store] atomic move not supported, fallback to plain move, file = {}", target);
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        }
        Map<String, StoredRoute> newMemory = new TreeMap<>(memory);
        newMemory.put(slotId, route);
        this.memory = newMemory;
    }

    //创建 temp 文件：创建瞬间即 0600（先建后 chmod 会在 umask 默认 644 上留一个可读窗口）。
    //非 POSIX 文件系统没有 0600 可设（如 Windows）：退 plain 创建，权限兜底交给部署面
    private static void createTempFile(Path temp) throws IOException {
        try {
            Files.createFile(temp, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException | IllegalArgumentException e) {
            logger.warn("[route-store] posix 0600 not supported (non-posix fs?), plain create, file = {}", temp);
            Files.createFile(temp);
        }
    }

    /**
     * 删单个路由：删文件 + 更新内存。删不存在的 slotId 是幂等 no-op。
     */
    public synchronized void delete(String slotId) throws IOException {
        checkSlotId(slotId);
        Path target = dir.resolve(FILE_PREFIX + slotId + FILE_SUFFIX);
        Files.deleteIfExists(target);
        Map<String, StoredRoute> newMemory = new TreeMap<>(memory);
        newMemory.remove(slotId);
        this.memory = newMemory;
    }

    /**
     * 磁盘全量读取 + 逐文件解析校验。protected 是测试注入点（读失败语义的故障注入缝），
     * 语义契约：抛 IOException/RuntimeException = 读失败；内容残缺/缺必填键 = 抛 IllegalStateException。
     */
    protected Map<String, StoredRoute> readAllFromDisk() throws IOException {
        Map<String, StoredRoute> result = new TreeMap<>();
        try (java.util.stream.Stream<Path> files = Files.list(dir)) {
            for (Path file : (Iterable<Path>) files.sorted()::iterator) {
                String name = file.getFileName().toString();
                if (!name.startsWith(FILE_PREFIX) || !name.endsWith(FILE_SUFFIX)) {
                    continue;//非路由文件（如写一半的 .tmp、外部杂物）不进路由表
                }
                String slotId = name.substring(FILE_PREFIX.length(), name.length() - FILE_SUFFIX.length());
                StoredRoute route = readFile(file);
                result.put(slotId, route);
            }
        }
        return result;
    }

    //读单个路由文件：不可读抛 IOException（包成 IllegalStateException 拒启动）；内容残缺抛 IllegalStateException
    private StoredRoute readFile(Path file) throws IOException {
        String fileName = file.getFileName().toString();
        if (!Files.isRegularFile(file)) {
            throw new IllegalStateException("route store 文件不可读: " + fileName);
        }
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        String backendUrl = properties.getProperty(KEY_BACKEND_URL);
        String dbStr = properties.getProperty(KEY_DB);
        String slotUser = properties.getProperty(KEY_SLOT_USER);
        String slotPassword = properties.getProperty(KEY_SLOT_PASSWORD);
        String helperUser = properties.getProperty(KEY_HELPER_USER);
        String helperPassword = properties.getProperty(KEY_HELPER_PASSWORD);
        try {
            if (backendUrl == null || backendUrl.isEmpty()) {
                throw new IllegalArgumentException("missing " + KEY_BACKEND_URL);
            }
            if (dbStr == null) {
                throw new IllegalArgumentException("missing " + KEY_DB);
            }
            int db = Integer.parseInt(dbStr);
            if (db < 0) {
                throw new IllegalArgumentException("illegal " + KEY_DB + " = " + db);
            }
            if (slotUser == null || slotUser.isEmpty()) {
                throw new IllegalArgumentException("missing " + KEY_SLOT_USER);
            }
            if (slotPassword == null || slotPassword.isEmpty()) {
                throw new IllegalArgumentException("missing " + KEY_SLOT_PASSWORD);
            }
            if ((helperUser == null) != (helperPassword == null)) {
                throw new IllegalArgumentException("helper 凭证必须同时设置或同时为空");
            }
            return new StoredRoute(backendUrl, db, slotUser, slotPassword, helperUser, helperPassword);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("route store 文件内容不可解析（拒启动，不静默给空表）: " + fileName + ", " + e.getMessage(), e);
        }
    }

    static void checkSlotId(String slotId) {
        if (slotId == null || !SLOT_ID_PATTERN.matcher(slotId).matches()) {
            throw new IllegalArgumentException("非法 slotId（只允许字母/数字/下划线/中划线，长度 1-128）: " + slotId);
        }
    }
}
