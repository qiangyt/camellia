package com.netease.nim.camellia.redis.proxy.upstream.cluster;

import com.netease.nim.camellia.redis.base.resource.RedisClusterResource;
import com.netease.nim.camellia.redis.proxy.command.Command;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

public class RedisClusterClientTest {

    @Test
    public void shouldRouteReadCommandToSlave() {
        //EXISTS是读命令，redis-cluster-slaves资源下应该可以分摊到slave节点
        Assert.assertFalse(RedisClusterClient.mustRouteToMaster(command("EXISTS")));
        Assert.assertFalse(RedisClusterClient.mustRouteToMaster(command("MGET", "k1", "k2")));
    }

    @Test
    public void shouldRouteWriteCommandToMaster() {
        //DEL/UNLINK/TOUCH是写命令，必须路由到master节点
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(command("DEL", "k1")));
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(command("UNLINK", "k1")));
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(command("TOUCH", "k1")));
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(command("MSET", "k1", "v1", "k2", "v2")));
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(command("COPY", "k1", "k2")));
    }

    @Test
    public void shouldRouteUnknownCommandToSlave() {
        Assert.assertFalse(RedisClusterClient.mustRouteToMaster(null));
    }

    /**
     * fork 补丁（plan Task 0.4 Step 5，spec §11）：SORT 带 STORE 的实例被 ns 形态 converter
     * 标记为写命令（{@link Command#isWriteCommand()}），必须路由到 master；
     * 不带 STORE 的 SORT 保持只读，可以分摊到 slave。
     */
    @Test
    public void shouldRouteSortWithStoreToMaster() {
        Command sortWithStore = command("SORT", "k1", "BY", "nosort", "STORE", "dst");
        sortWithStore.markWriteCommand();
        Assert.assertTrue(RedisClusterClient.mustRouteToMaster(sortWithStore));

        Command sortPlain = command("SORT", "k1", "ALPHA");
        Assert.assertFalse(RedisClusterClient.mustRouteToMaster(sortPlain));
    }

    private static Command command(String... args) {
        byte[][] objects = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            objects[i] = args[i].getBytes(StandardCharsets.UTF_8);
        }
        return new Command(objects);
    }

    @Test
    public void preheatAndCheckValidShouldUseDbInResourceUrl() {
        RedisClusterResource resource = new RedisClusterResource(
                Collections.singletonList(new RedisClusterResource.Node("127.0.0.1", 6379)), null, null, 2);
        RedisClusterClient client = new RedisClusterClient(resource, 1);
        Assert.assertEquals(2, client.getDefaultDb());

        RedisClusterSlotInfo slotInfo = new RedisClusterSlotInfo(resource, client);
        RedisClusterSlotInfo.Node node = new RedisClusterSlotInfo.Node("127.0.0.1", 6379, null, null, false);
        Assert.assertEquals(2, slotInfo.addrWithDb(node, client.getDefaultDb()).getDb());

        RedisClusterResource resourceWithoutDb = new RedisClusterResource(
                Collections.singletonList(new RedisClusterResource.Node("127.0.0.1", 6379)), null, null, 0);
        Assert.assertEquals(0, new RedisClusterClient(resourceWithoutDb, 1).getDefaultDb());
    }
}
