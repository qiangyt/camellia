package com.netease.nim.camellia.redis.proxy.luascript;

import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * canonical 一致性测试（Task 0.4 Step 2 的 canonical 验证项；终审 Minor-10 起覆盖审计全集）：
 * Java 版 {@link LuaScriptNormalizer} 对采集脚本（docs/redisson-script-survey/collect.py
 * 同一份 canonical 定义 v1 的 python 实现）产出的 canonical/digest 必须逐行一致。
 *
 * <p>基准：docs/redisson-script-survey/redisson-locks.csv 审计全集（463 行 = header +
 * 154 tag × 3 方法 = 462 行，其中 461 行有脚本——解锁/强制解锁 307 行 + 加锁 154 行）。
 * 加锁 154 行此前只有预置规则 digest 层对账，终审 Minor-10 起并入本测试逐行对账
 * （CSV 以 classpath 资源随测试分发，与 docs/ 原件逐字节一致）。
 */
public class LuaNormalizerConsistencyTest {

    @Test
    public void canonicalAndDigest_matchCollectedCsv_rowByRow() throws IOException {
        List<String[]> rows = readCsv("luascript/redisson-locks.csv");
        Assert.assertEquals("CSV 数据行数（154 tag × 3 方法；文件总行数 463 = 本数 + header）", 462, rows.size());

        int checked = 0;
        int mismatch = 0;
        List<String> mismatchDetail = new ArrayList<>();
        for (String[] row : rows) {
            //列序：tag, method, has_script, script_type, lua, keys, publish, canonical, digest, note
            if (!"yes".equals(row[2])) {
                continue;
            }
            String lua = row[4];
            String expectedCanonical = row[7];
            String expectedDigest = row[8];
            String actualCanonical = LuaScriptNormalizer.canonical(lua);
            String actualDigest = LuaScriptNormalizer.sha256Hex(actualCanonical);
            checked++;
            if (!expectedCanonical.equals(actualCanonical) || !expectedDigest.equals(actualDigest)) {
                mismatch++;
                if (mismatchDetail.size() < 5) {
                    mismatchDetail.add(row[0] + "/" + row[1]
                            + " canonicalMatch=" + expectedCanonical.equals(actualCanonical)
                            + " digestMatch=" + expectedDigest.equals(actualDigest));
                }
            }
        }
        Assert.assertEquals("有脚本的行数", 461, checked);
        Assert.assertTrue("canonical/digest 不一致行（前 5 条）： " + mismatchDetail, mismatch == 0);
    }

    // ==================================================================================
    // 带引号字段的 CSV 行解析（RFC4180 子集：引号内可含逗号与换行；无转义引号场景）
    // ==================================================================================

    private static List<String[]> readCsv(String resource) throws IOException {
        List<String[]> rows = new ArrayList<>();
        try (InputStream in = LuaNormalizerConsistencyTest.class.getClassLoader().getResourceAsStream(resource)) {
            Assert.assertNotNull("测试资源缺失：" + resource, in);
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            List<String> fields = new ArrayList<>();
            StringBuilder current = new StringBuilder();
            boolean inQuotes = false;
            boolean firstLine = true;
            int c = reader.read();
            while (c != -1) {
                char ch = (char) c;
                if (inQuotes) {
                    if (ch == '"') {
                        //看下一个字符决定是收尾还是内容（本 CSV 无 "" 转义，按收尾处理）
                        inQuotes = false;
                    } else {
                        current.append(ch);
                    }
                } else if (ch == '"') {
                    inQuotes = true;
                } else if (ch == ',') {
                    fields.add(current.toString());
                    current.setLength(0);
                } else if (ch == '\n') {
                    fields.add(current.toString());
                    current.setLength(0);
                    if (!firstLine) {
                        rows.add(fields.toArray(new String[0]));
                    }
                    fields = new ArrayList<>();
                    firstLine = false;
                } else if (ch != '\r') {
                    current.append(ch);
                }
                c = reader.read();
            }
            if (current.length() > 0 || !fields.isEmpty()) {
                fields.add(current.toString());
                if (!firstLine) {
                    rows.add(fields.toArray(new String[0]));
                }
            }
        }
        return rows;
    }
}
