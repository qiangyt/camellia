package com.netease.nim.camellia.redis.proxy.monitor;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.conf.ProxyDynamicConf;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * 命令日志脱敏测试（plan Task 0.4 Step 5，spec 定案 36）。
 *
 * <p>覆盖：AUTH 单参数形态（{@code AUTH password}）与双参数形态（{@code AUTH username password}）
 * 密码位置换 {@code *****}；HELLO 的 AUTH 段（{@code HELLO 3 AUTH username password}）密码位
 * 置换、protover/SETNAME 等其余参数原样；大小写变体（auth）同款；非 AUTH/HELLO 命令
 * （含参数里碰巧出现 "AUTH" 字样）一律不遮；只动日志串、命令参数数组零改动。
 *
 * <p>全部纯 JVM 单测，不需要 Redis。
 */
public class PasswordMaskUtilsTest {

    private static Command cmd(String... args) {
        byte[][] objects = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            objects[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return new Command(objects);
    }

    @Test
    public void auth_singleArg_masksPassword() {
        Assert.assertEquals("AUTH *****", PasswordMaskUtils.maskCommand(cmd("AUTH", "s3cret")));
    }

    @Test
    public void auth_userAndPassword_masksPasswordOnly() {
        Assert.assertEquals("AUTH default *****", PasswordMaskUtils.maskCommand(cmd("AUTH", "default", "s3cret")));
    }

    @Test
    public void hello_authOption_masksPasswordOnly() {
        Assert.assertEquals("HELLO 3 AUTH default ***** SETNAME myclient",
                PasswordMaskUtils.maskCommand(cmd("HELLO", "3", "AUTH", "default", "s3cret", "SETNAME", "myclient")));
    }

    @Test
    public void hello_authLowercase_masksPassword() {
        Assert.assertEquals("HELLO 3 auth default *****",
                PasswordMaskUtils.maskCommand(cmd("HELLO", "3", "auth", "default", "s3cret")));
    }

    @Test
    public void hello_protoverOnly_unmasked() {
        Assert.assertEquals("HELLO 3", PasswordMaskUtils.maskCommand(cmd("HELLO", "3")));
    }

    @Test
    public void nonAuthCommand_withAuthLikeArg_unmasked() {
        //GET 的参数碰巧叫 AUTH：密码面只在 AUTH/HELLO 命令上，普通命令不遮
        Assert.assertEquals("GET AUTH k2", PasswordMaskUtils.maskCommand(cmd("GET", "AUTH", "k2")));
        Assert.assertEquals("SET k v", PasswordMaskUtils.maskCommand(cmd("SET", "k", "v")));
    }

    @Test
    public void maskCommand_doesNotMutateCommandArgs() {
        Command command = cmd("AUTH", "default", "s3cret");
        PasswordMaskUtils.maskCommand(command);
        Assert.assertEquals("s3cret", new String(command.getObjects()[2], StandardCharsets.UTF_8));
    }

    @Test
    public void maskCommand_emptyArgs() {
        Assert.assertEquals("", PasswordMaskUtils.maskCommand(cmd()));
    }

    @Test
    public void maskAddrForAuth_ignoresMonitorMaskSwitch() throws Exception {
        Field confField = ProxyDynamicConf.class.getDeclaredField("conf");
        confField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, String> previous = (Map<String, String>) confField.get(null);
        String raw = "slot-user:slot-secret@127.0.0.1:6379";
        try {
            Map<String, String> disabled = new HashMap<>(ProxyDynamicConf.getAll());
            disabled.put("monitor.data.mask.password.enable", "false");
            confField.set(null, disabled);

            Assert.assertEquals("原 maskAddr 保留监控总开关语义", raw, PasswordMaskUtils.maskAddr(raw));
            Assert.assertEquals(
                    "认证面在开关关闭时仍必须脱敏",
                    "slot-user:" + PasswordMaskUtils.maskStr("slot-secret".length()) + "@127.0.0.1:6379",
                    PasswordMaskUtils.maskAddrForAuth(raw));
        } finally {
            confField.set(null, previous);
        }
    }
}
