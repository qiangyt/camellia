package com.netease.nim.camellia.redis.proxy.luascript;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Lua 规则仓库：启动时扫 classpath {@code luascript/rules/*.json} 加载预置规则（0.4a 产出的
 * 6 条 Redisson 家族规则即内置预置；docs/ 下为审计留痕原件，运行时只认 classpath）。
 *
 * <p>加载期强校验（任何一条不过即抛异常拒启动，fail-fast）：
 * <ul>
 *   <li>单条规则 schema 校验（param 形态 / action 合法 / match 类型与字段自洽）；</li>
 *   <li>exact 档 digest 与 canonical 自洽（digest == sha256(canonical)，防手改规则文件破坏指纹）；</li>
 *   <li>digest 冲突（两条规则同 digest）拒启动。</li>
 * </ul>
 *
 * <p>版本兼容区间：{@link #inVersionRange} 按规则的 minProxyVersion/maxProxyVersion 闭区间判定，
 * 当前 proxy 版本读配置键 {@code lua.rule.proxy.version}（缺省 = 当前 revision，见
 * {@link #currentProxyVersion()}）。
 */
public final class LuaRuleRepository {

    private static final Logger logger = LoggerFactory.getLogger(LuaRuleRepository.class);

    /** 预置规则的 classpath 目录（本仓内置预置的唯一来源） */
    public static final String PRESET_RULE_DIR = "luascript/rules";

    /** 当前 proxy 版本的配置键（覆盖缺省用，正常不配） */
    public static final String CURRENT_VERSION_CONF_KEY = "lua.rule.proxy.version";

    private final Map<String, LuaRule> byDigest;
    private final List<LuaRule> dynamicRules;
    private final List<LuaRule> all;

    public LuaRuleRepository(List<LuaRule> rules) {
        Map<String, LuaRule> byDigest = new LinkedHashMap<>();
        List<LuaRule> dynamic = new ArrayList<>();
        for (LuaRule rule : rules) {
            validate(rule);
            LuaRule exist = byDigest.get(rule.getDigest());
            if (exist != null) {
                //digest 是脚本指纹的唯一定位键，冲突说明规则集有问题——拒启动，不许带着模糊匹配上线
                throw new IllegalStateException("[lua-script] rule digest conflict: "
                        + exist.getId() + " and " + rule.getId() + " share digest " + rule.getDigest());
            }
            byDigest.put(rule.getDigest(), rule);
            if (!LuaRuleMatch.TYPE_EXACT.equals(rule.getMatch().getType())) {
                dynamic.add(rule);
            }
        }
        this.byDigest = byDigest;
        this.dynamicRules = List.copyOf(dynamic);
        this.all = List.copyOf(rules);
        if (logger.isInfoEnabled()) {
            logger.info("[lua-script] rule repository loaded, total={}, exact={}, dynamic={}",
                    all.size(), all.size() - dynamic.size(), dynamic.size());
        }
    }

    /**
     * 加载内置预置规则（classpath luascript/rules/*.json，兼容 classes 目录与 jar 内两种形态）。
     *
     * @throws IllegalStateException 目录缺失/文件解析失败/digest 冲突等一切加载期问题
     */
    public static LuaRuleRepository loadFromClasspath() {
        return new LuaRuleRepository(loadRuleJsonResources(PRESET_RULE_DIR));
    }

    /**
     * 解析单条规则 JSON 文本为 LuaRule（fastjson 与模块既有用法一致）。
     */
    public static LuaRule parseRuleJson(String json) {
        JSONObject obj = JSON.parseObject(json);
        String id = obj.getString("id");
        if (id == null || id.isEmpty()) {
            throw new IllegalArgumentException("rule json missing id");
        }
        String digest = obj.getString("digest");
        if (digest == null || digest.isEmpty()) {
            throw new IllegalArgumentException("rule json missing digest, id = " + id);
        }
        JSONObject matchObj = obj.getJSONObject("match");
        if (matchObj == null) {
            throw new IllegalArgumentException("rule json missing match, id = " + id);
        }
        LuaRuleMatch match = parseMatch(id, matchObj);
        JSONArray operations = obj.getJSONArray("operations");
        if (operations == null || operations.isEmpty()) {
            throw new IllegalArgumentException("rule json missing operations, id = " + id);
        }
        List<LuaRuleOperation> ops = new ArrayList<>(operations.size());
        for (int i = 0; i < operations.size(); i++) {
            JSONObject op = operations.getJSONObject(i);
            String action = op.getString("action");
            //allowedValues（可选，终审 Critical-2）：动态命令位的运行时合法值集声明
            JSONArray allowedValues = op.getJSONArray("allowedValues");
            List<String> allowedValueList = null;
            if (allowedValues != null) {
                allowedValueList = new ArrayList<>(allowedValues.size());
                for (int j = 0; j < allowedValues.size(); j++) {
                    allowedValueList.add(allowedValues.getString(j));
                }
            }
            ops.add(new LuaRuleOperation(op.getString("param"),
                    action == null ? null : LuaRuleAction.fromJsonName(action), allowedValueList));
        }
        return new LuaRule(id, digest, match, ops,
                obj.getString("minProxyVersion"), obj.getString("maxProxyVersion"));
    }

    /** 声明的调用名必须是普通命令字面量（引擎内部用 "?" 标记「命令名动态」的调用，规则侧禁用） */
    private static void checkCallLiteral(String id, String call) {
        if (call == null || call.isEmpty() || "?".equals(call)) {
            throw new IllegalArgumentException("rule match.calls entries must be literal command names, id = " + id);
        }
    }

    private static LuaRuleMatch parseMatch(String id, JSONObject matchObj) {
        String type = matchObj.getString("type");
        if (LuaRuleMatch.TYPE_EXACT.equals(type)) {
            String canonical = matchObj.getString("canonical");
            if (canonical == null || canonical.isEmpty()) {
                throw new IllegalArgumentException("exact rule missing match.canonical, id = " + id);
            }
            return new LuaRuleMatch(type, canonical, null, null);
        }
        if (LuaRuleMatch.TYPE_CALL_SEQUENCE.equals(type)) {
            JSONArray calls = matchObj.getJSONArray("calls");
            if (calls == null || calls.isEmpty()) {
                throw new IllegalArgumentException("call-sequence rule missing match.calls, id = " + id);
            }
            List<String> callList = new ArrayList<>(calls.size());
            for (int i = 0; i < calls.size(); i++) {
                String call = calls.getString(i);
                if (call == null || call.isEmpty()) {
                    throw new IllegalArgumentException("empty call in match.calls, id = " + id);
                }
                checkCallLiteral(id, call);
                callList.add(call);
            }
            return new LuaRuleMatch(type, null, callList, null);
        }
        if (LuaRuleMatch.TYPE_CONSTRAINED.equals(type)) {
            JSONArray calls = matchObj.getJSONArray("calls");
            JSONArray bindings = matchObj.getJSONArray("bindings");
            if (calls == null || calls.isEmpty() || bindings == null || bindings.isEmpty()) {
                throw new IllegalArgumentException("constrained rule requires match.calls and match.bindings, id = " + id);
            }
            List<String> callList = new ArrayList<>(calls.size());
            for (int i = 0; i < calls.size(); i++) {
                checkCallLiteral(id, calls.getString(i));
                callList.add(calls.getString(i));
            }
            List<LuaRuleMatch.Binding> bindingList = new ArrayList<>(bindings.size());
            for (int i = 0; i < bindings.size(); i++) {
                JSONObject binding = bindings.getJSONObject(i);
                bindingList.add(new LuaRuleMatch.Binding(binding.getString("var"), binding.getString("from")));
            }
            return new LuaRuleMatch(type, null, callList, bindingList);
        }
        throw new IllegalArgumentException("unknown rule match type: " + type + ", id = " + id);
    }

    /** exact 档按 digest 直查（归一化 token 流摘要，O(1)）；未命中返回 null */
    public LuaRule byDigest(String digest) {
        return byDigest.get(digest);
    }

    /** 动态两档（call-sequence/constrained）规则，数量少，线性匹配 */
    public List<LuaRule> getDynamicRules() {
        return dynamicRules;
    }

    public List<LuaRule> getAll() {
        return all;
    }

    // ==================================================================================
    // 版本兼容区间（闭区间）
    // ==================================================================================

    /**
     * 当前 proxy 版本（读配置键 {@link #CURRENT_VERSION_CONF_KEY}，缺省 = 当前 revision；
     * 发版升 revision 时同步改缺省值——与 .mvn/maven.config 一致）。
     */
    public static String currentProxyVersion() {
        return ProxyDynamicConf.getString(CURRENT_VERSION_CONF_KEY, "1.4.3-wx.2");
    }

    /**
     * 规则是否兼容当前 proxy 版本（闭区间：min &lt;= current &lt;= max；null = 该侧不限）。
     */
    public static boolean inVersionRange(LuaRule rule, String currentVersion) {
        if (rule.getMinProxyVersion() != null && compareVersion(currentVersion, rule.getMinProxyVersion()) < 0) {
            return false;
        }
        if (rule.getMaxProxyVersion() != null && compareVersion(currentVersion, rule.getMaxProxyVersion()) > 0) {
            return false;
        }
        return true;
    }

    /**
     * 版本比较：支持 {@code X.Y.Z} 与 {@code X.Y.Z-wx.N} 两形态。主版本段逐段数值比较；
     * 无后缀 &lt; 有后缀（1.4.3 &lt; 1.4.3-wx.1）；同为 wx 后缀时比 N。
     */
    public static int compareVersion(String a, String b) {
        long[] pa = parseVersion(a);
        long[] pb = parseVersion(b);
        for (int i = 0; i < pa.length; i++) {
            if (pa[i] != pb[i]) {
                return pa[i] < pb[i] ? -1 : 1;
            }
        }
        return 0;
    }

    //返回 [major, minor, patch, hasWxSuffix, suffixN]
    private static long[] parseVersion(String version) {
        String[] halves = version.split("-", 2);
        String[] seg = halves[0].split("\\.");
        if (seg.length != 3) {
            throw new IllegalArgumentException("illegal proxy version (expect X.Y.Z[-wx.N]): " + version);
        }
        long major;
        long minor;
        long patch;
        try {
            major = Long.parseLong(seg[0]);
            minor = Long.parseLong(seg[1]);
            patch = Long.parseLong(seg[2]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("illegal proxy version number segment: " + version, e);
        }
        long hasSuffix = 0;
        long suffixN = 0;
        if (halves.length == 2) {
            String[] suffix = halves[1].split("\\.");
            if (suffix.length != 2 || !"wx".equals(suffix[0])) {
                throw new IllegalArgumentException("illegal proxy version suffix (expect wx.N): " + version);
            }
            try {
                suffixN = Long.parseLong(suffix[1]);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("illegal proxy version suffix number: " + version, e);
            }
            hasSuffix = 1;
        }
        return new long[]{major, minor, patch, hasSuffix, suffixN};
    }

    // ==================================================================================
    // 加载期校验与 classpath 扫描
    // ==================================================================================

    private static void validate(LuaRule rule) {
        LuaRuleMatch match = rule.getMatch();
        if (LuaRuleMatch.TYPE_EXACT.equals(match.getType())) {
            String canonical = match.getCanonical();
            if (canonical == null || canonical.isEmpty()) {
                throw new IllegalStateException("[lua-script] exact rule missing canonical, id = " + rule.getId());
            }
            String expectDigest = LuaScriptNormalizer.sha256Hex(canonical);
            if (!expectDigest.equals(rule.getDigest())) {
                throw new IllegalStateException("[lua-script] exact rule digest mismatch sha256(canonical), id = "
                        + rule.getId() + ", expect = " + expectDigest + ", actual = " + rule.getDigest());
            }
        } else if (LuaRuleMatch.TYPE_CALL_SEQUENCE.equals(match.getType())) {
            if (match.getCalls() == null || match.getCalls().isEmpty()) {
                throw new IllegalStateException("[lua-script] call-sequence rule missing calls, id = " + rule.getId());
            }
        } else if (LuaRuleMatch.TYPE_CONSTRAINED.equals(match.getType())) {
            if (match.getCalls() == null || match.getCalls().isEmpty()
                    || match.getBindings() == null || match.getBindings().isEmpty()) {
                throw new IllegalStateException("[lua-script] constrained rule missing calls/bindings, id = " + rule.getId());
            }
        } else {
            throw new IllegalStateException("[lua-script] unknown rule match type, id = " + rule.getId());
        }
        //版本区间格式在比较前先校验（带后缀/段数不对直接拒启动，不留运行期坑）
        if (rule.getMinProxyVersion() != null) {
            parseVersion(rule.getMinProxyVersion());
        }
        if (rule.getMaxProxyVersion() != null) {
            parseVersion(rule.getMaxProxyVersion());
        }
    }

    //扫 classpath 目录下全部 *.json（兼容 classes 文件目录与 jar 两种形态），按文件名排序加载
    //（冲突报错顺序稳定）
    static List<LuaRule> loadRuleJsonResources(String dir) {
        try {
            Enumeration<URL> urls = LuaRuleRepository.class.getClassLoader().getResources(dir);
            if (!urls.hasMoreElements()) {
                throw new IllegalStateException("[lua-script] preset rule dir not found on classpath: " + dir);
            }
            Map<String, byte[]> contents = new TreeMap<>();
            while (urls.hasMoreElements()) {
                URL url = urls.nextElement();
                String protocol = url.getProtocol();
                if ("file".equals(protocol)) {
                    File dirFile = new File(url.toURI());
                    File[] files = dirFile.listFiles();
                    if (files == null) {
                        throw new IllegalStateException("[lua-script] rule dir unreadable: " + dirFile);
                    }
                    for (File file : files) {
                        if (file.isFile() && file.getName().endsWith(".json")) {
                            contents.put(file.getName(), Files.readAllBytes(file.toPath()));
                        }
                    }
                } else if ("jar".equals(protocol)) {
                    JarURLConnection connection = (JarURLConnection) url.openConnection();
                    String entryDir = dir + "/";
                    Enumeration<java.util.jar.JarEntry> entries = connection.getJarFile().entries();
                    while (entries.hasMoreElements()) {
                        java.util.jar.JarEntry entry = entries.nextElement();
                        String name = entry.getName();
                        if (name.startsWith(entryDir) && name.endsWith(".json")) {
                            String fileName = name.substring(entryDir.length());
                            if (fileName.contains("/")) {
                                continue;
                            }
                            try (InputStream in = connection.getJarFile().getInputStream(entry)) {
                                contents.put(fileName, in.readAllBytes());
                            }
                        }
                    }
                } else {
                    throw new IllegalStateException("[lua-script] unsupported rule dir url: " + url);
                }
            }
            if (contents.isEmpty()) {
                throw new IllegalStateException("[lua-script] no rule json found under classpath: " + dir);
            }
            List<LuaRule> rules = new ArrayList<>(contents.size());
            for (Map.Entry<String, byte[]> entry : contents.entrySet()) {
                rules.add(parseRuleJson(new String(entry.getValue(), StandardCharsets.UTF_8)));
            }
            return rules;
        } catch (IOException e) {
            throw new IllegalStateException("[lua-script] load preset rules failed: " + dir, e);
        } catch (java.net.URISyntaxException e) {
            throw new IllegalStateException("[lua-script] rule dir url illegal: " + dir, e);
        }
    }
}
