package com.netease.nim.camellia.redis.proxy.plugin.converter;

import com.netease.nim.camellia.redis.proxy.command.Command;
import com.netease.nim.camellia.redis.proxy.command.CommandContext;
import com.netease.nim.camellia.redis.proxy.upstream.utils.PubSubUtils;
import com.netease.nim.camellia.redis.proxy.enums.RedisCommand;
import com.netease.nim.camellia.redis.proxy.enums.RedisKeyword;
import com.netease.nim.camellia.redis.proxy.reply.*;
import com.netease.nim.camellia.redis.proxy.util.Utils;


/**
 * Created by caojiajun on 2021/8/6
 */
public class Converters {

    private final KeyConverter keyConverter;
    private final StringConverter stringConverter;
    private final SetConverter setConverter;
    private final ListConverter listConverter;
    private final HashConverter hashConverter;
    private final ZSetConverter zSetConverter;

    public Converters(ConverterConfig converterConfig) {
        this.keyConverter = converterConfig.getKeyConverter();
        this.stringConverter = converterConfig.getStringConverter();
        this.setConverter = converterConfig.getSetConverter();
        this.listConverter = converterConfig.getListConverter();
        this.hashConverter = converterConfig.getHashConverter();
        this.zSetConverter = converterConfig.getzSetConverter();
    }

    public KeyConverter getKeyConverter() {
        return keyConverter;
    }

    public StringConverter getStringConverter() {
        return stringConverter;
    }

    public SetConverter getSetConverter() {
        return setConverter;
    }

    public ListConverter getListConverter() {
        return listConverter;
    }

    public HashConverter getHashConverter() {
        return hashConverter;
    }

    public ZSetConverter getzSetConverter() {
        return zSetConverter;
    }

    public void convertRequest(Command command) {
        if (command == null) return;
        RedisCommand redisCommand = command.getRedisCommand();
        if (redisCommand == null) return;
        RedisCommand.CommandType commandType = redisCommand.getCommandType();
        if (commandType == null) return;
        CommandContext commandContext = command.getCommandContext();
        keyConvert(redisCommand, commandContext, command, true);
        if (keyConverter != null) {
            command.clearKeysCache();
        }
        if (commandType == RedisCommand.CommandType.STRING) {
            stringConvertRequest(redisCommand, commandContext, command);
        } else if (commandType == RedisCommand.CommandType.SET) {
            setConvertRequest(redisCommand, commandContext, command);
        } else if (commandType == RedisCommand.CommandType.LIST) {
            listConvertRequest(redisCommand, commandContext, command);
        } else if (commandType == RedisCommand.CommandType.HASH) {
            hashConvertRequest(redisCommand, commandContext, command);
        } else if (commandType == RedisCommand.CommandType.ZSET) {
            zsetConvertRequest(redisCommand, commandContext, command);
        }
    }

    public void convertReply(Command command, Reply reply) {
        if (command == null) return;
        RedisCommand redisCommand = command.getRedisCommand();
        if (redisCommand == null) return;
        RedisCommand.CommandType commandType = redisCommand.getCommandType();
        if (commandType == null) return;
        if (reply == null) return;
        if (reply instanceof ErrorReply) return;
        CommandContext commandContext = command.getCommandContext();
        if (commandType == RedisCommand.CommandType.STRING) {
            stringConvertReply(redisCommand, commandContext, command, reply);
        } else if (commandType == RedisCommand.CommandType.SET) {
            setConvertReply(redisCommand, commandContext, command, reply);
        } else if (commandType == RedisCommand.CommandType.LIST) {
            listConvertReply(redisCommand, commandContext, command, reply);
        } else if (commandType == RedisCommand.CommandType.HASH) {
            hashConvertReply(redisCommand, commandContext, command, reply);
        } else if (commandType == RedisCommand.CommandType.ZSET) {
            zsetConvertReply(redisCommand, commandContext, command, reply);
        }
        keyConvertReply(redisCommand, commandContext, command, reply);
        keyConvert(redisCommand, commandContext, command, false);
        if (keyConverter != null) {
            command.clearKeysCache();
        }
    }

    private byte[] convert(CommandContext commandContext, RedisCommand redisCommand, byte[] key, boolean convert) {
        if (convert) {
            return keyConverter.convert(commandContext, redisCommand, key);
        } else {
            return keyConverter.reverseConvert(commandContext, redisCommand, key);
        }
    }

    /**
     * SORT/SORT_RO 参数改写（fork 补丁，plan Task 0.4 Step 5，spec §11 ns 列）：
     * <ul>
     *   <li>源 key（objects[1]）整体转换；</li>
     *   <li>{@code BY nosort} 与 {@code GET #} 原样返回原实例（nosort 关闭排序参照、# 取元素
     *       本身，都不是 key 语义）；</li>
     *   <li>{@code pattern->field} 只转换 {@code ->} 前 key pattern 段，field 段逐字节不动
     *       （field 是 hash 字段名，不是 key）；</li>
     *   <li>其余 BY/GET pattern 整体转换；</li>
     *   <li>STORE 目标 key 整体转换，并在请求侧（convert=true）置写标记——STORE 使命令从读
     *       变读写，路由/传播按写命令处理（{@link Command#isWriteCommand()}）；SORT_RO 语法上
     *       无 STORE（spec §11「_RO 无 STORE」），不处理 STORE 关键字、不置写标记。</li>
     * </ul>
     * convert=false（回复侧）按同样规则反向剥，把参数还原为逻辑值。LIMIT/ASC/DESC/ALPHA 等
     * 其余参数不碰。
     */
    private void sortConvert(RedisCommand redisCommand, CommandContext commandContext, Command command, boolean convert) {
        byte[][] objects = command.getObjects();
        if (objects.length < 2) {
            return;
        }
        objects[1] = convert(commandContext, redisCommand, objects[1], convert);
        boolean hasStore = false;
        for (int i = 2; i < objects.length; i++) {
            String arg = Utils.bytesToString(objects[i]);
            if ("BY".equalsIgnoreCase(arg) || "GET".equalsIgnoreCase(arg)) {
                if (i + 1 < objects.length) {
                    objects[i + 1] = convertPatternArg(commandContext, redisCommand, objects[i + 1], convert);
                }
                i++;
            } else if ("STORE".equalsIgnoreCase(arg) && redisCommand == RedisCommand.SORT) {
                if (i + 1 < objects.length) {
                    byte[] originalTarget = objects[i + 1];
                    byte[] convertedTarget = convert(commandContext, redisCommand, originalTarget, convert);
                    objects[i + 1] = convertedTarget;
                    //只有目标真的被改写才算 STORE 生效（channel-only 形态对 key 无操作——
                    //spec 定案 26 边界：不改写也不置写标记，路由语义维持上游原样）
                    if (convertedTarget != originalTarget) {
                        hasStore = true;
                    }
                }
                i++;
            }
        }
        if (hasStore && convert) {
            command.markWriteCommand();
        }
    }

    /**
     * SORT 的单个 BY/GET pattern 参数转换（fork 补丁）：{@code #} 与 {@code nosort} 原实例返回；
     * 含 {@code ->} 时只转换前段 key pattern（字节级定位 ASCII "-"+">"），field 段原样拼接；
     * 其余整体转换。
     */
    private byte[] convertPatternArg(CommandContext commandContext, RedisCommand redisCommand, byte[] pattern, boolean convert) {
        //"#"（GET 取元素本身）不是 key 语义，原样
        if (pattern.length == 1 && pattern[0] == '#') {
            return pattern;
        }
        //"nosort"（BY 关闭排序参照）不是 key 语义，原样
        if ("nosort".equalsIgnoreCase(Utils.bytesToString(pattern))) {
            return pattern;
        }
        int arrowIndex = -1;
        for (int i = 0; i < pattern.length - 1; i++) {
            if (pattern[i] == '-' && pattern[i + 1] == '>') {
                arrowIndex = i;
                break;
            }
        }
        if (arrowIndex < 0) {
            return convert(commandContext, redisCommand, pattern, convert);
        }
        byte[] keyPattern = new byte[arrowIndex];
        System.arraycopy(pattern, 0, keyPattern, 0, arrowIndex);
        int fieldLength = pattern.length - arrowIndex - 2;
        byte[] field = new byte[fieldLength];
        System.arraycopy(pattern, arrowIndex + 2, field, 0, fieldLength);
        byte[] convertedKeyPattern = convert(commandContext, redisCommand, keyPattern, convert);
        if (convertedKeyPattern == keyPattern) {
            //converter 对 key 段无操作（channel-only 形态对族外命令返回原实例，spec 定案 26）：
            //整段原实例返回，零痕迹（不重建数组）
            return pattern;
        }
        byte[] result = new byte[convertedKeyPattern.length + 2 + fieldLength];
        System.arraycopy(convertedKeyPattern, 0, result, 0, convertedKeyPattern.length);
        result[convertedKeyPattern.length] = '-';
        result[convertedKeyPattern.length + 1] = '>';
        System.arraycopy(field, 0, result, convertedKeyPattern.length + 2, fieldLength);
        return result;
    }

    /**
     * GEORADIUS/GEORADIUS_RO/GEORADIUSBYMEMBER/GEORADIUSBYMEMBER_RO 参数改写（fork 补丁，
     * plan Task 0.4 Step 5，spec §11 ns 列）：源 key（objects[1]）整体转换；
     * 非只读变体的 {@code STORE}/{@code STOREDIST} 目标 key 整体转换并在请求侧置写标记
     * （dist 存储也是写）；_RO 变体语法上无 STORE（spec §11「_RO 无 STORE」）不处理。
     * WITHCOORD/WITHDIST/WITHHASH/COUNT/ASC/DESC 与距离单位参数不碰。
     */
    private void geoRadiusConvert(RedisCommand redisCommand, CommandContext commandContext, Command command, boolean convert) {
        byte[][] objects = command.getObjects();
        if (objects.length < 2) {
            return;
        }
        objects[1] = convert(commandContext, redisCommand, objects[1], convert);
        if (redisCommand == RedisCommand.GEORADIUS_RO || redisCommand == RedisCommand.GEORADIUSBYMEMBER_RO) {
            return;
        }
        boolean hasStore = false;
        for (int i = 2; i < objects.length; i++) {
            String arg = Utils.bytesToString(objects[i]);
            if ("STORE".equalsIgnoreCase(arg) || "STOREDIST".equalsIgnoreCase(arg)) {
                if (i + 1 < objects.length) {
                    byte[] originalTarget = objects[i + 1];
                    byte[] convertedTarget = convert(commandContext, redisCommand, originalTarget, convert);
                    objects[i + 1] = convertedTarget;
                    //只有目标真的被改写才算 STORE 生效（channel-only 形态对 key 无操作——
                    //spec 定案 26 边界：不改写也不置写标记，路由语义维持上游原样）
                    if (convertedTarget != originalTarget) {
                        hasStore = true;
                    }
                }
                i++;
            }
        }
        if (hasStore && convert) {
            command.markWriteCommand();
        }
    }

    private void keyConvert(RedisCommand redisCommand, CommandContext commandContext, Command command, boolean convert) {
        if (keyConverter == null) return;
        byte[][] objects = command.getObjects();
        RedisCommand.CommandKeyType commandKeyType = redisCommand.getCommandKeyType();
        if (redisCommand == RedisCommand.SORT || redisCommand == RedisCommand.SORT_RO) {
            //fork 补丁（plan Task 0.4 Step 5，spec §11）：SORT 的 BY/GET pattern 与 STORE 目标
            //也是 key 语义参数，SIMPLE_SINGLE 分支只覆盖源 key，走专分支
            sortConvert(redisCommand, commandContext, command, convert);
        } else if (redisCommand == RedisCommand.GEORADIUS || redisCommand == RedisCommand.GEORADIUS_RO
                || redisCommand == RedisCommand.GEORADIUSBYMEMBER || redisCommand == RedisCommand.GEORADIUSBYMEMBER_RO) {
            //fork 补丁（spec §11）：GEORADIUS/GEORADIUSBYMEMBER 的 STORE/STOREDIST 目标 key 同款
            geoRadiusConvert(redisCommand, commandContext, command, convert);
        } else if (commandKeyType == RedisCommand.CommandKeyType.SIMPLE_SINGLE) {
            if (objects.length >= 2) {
                byte[] convertedKey = convert(commandContext, redisCommand, objects[1], convert);
                objects[1] = convertedKey;
            }
        } else if (commandKeyType == RedisCommand.CommandKeyType.SIMPLE_MULTI) {
            if (objects.length >= 2) {
                for (int i = 1; i < objects.length; i++) {
                    byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                    objects[i] = convertedKey;
                }
            }
        } else if (commandKeyType == RedisCommand.CommandKeyType.COMPLEX) {
            switch (redisCommand) {
                case MSET:
                case MSETNX:
                    if (objects.length >= 3 && objects.length % 2 == 1) {
                        for (int i = 1; i < objects.length; i += 2) {
                            byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                            objects[i] = convertedKey;
                        }
                    }
                    break;
                case EVAL:
                case EVALSHA:
                case EVAL_RO:
                case EVALSHA_RO:
                case FCALL:
                case FCALL_RO:
                case TFCALL:
                case TFCALLASYNC:
                    long keyCount = Utils.bytesToNum(objects[2]);
                    if (keyCount == 1) {
                        if (objects.length < 4) {
                            return;
                        }
                        byte[] convertedKey = convert(commandContext, redisCommand, objects[3], convert);
                        objects[3] = convertedKey;
                    } else if (keyCount > 1) {
                        if (objects.length < 3 + keyCount) {
                            return;
                        }
                        for (int i = 3; i < 3 + keyCount; i++) {
                            byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                            objects[i] = convertedKey;
                        }
                    }
                    break;
                case RENAME:
                case RENAMENX:
                case COPY:
                case GEOSEARCHSTORE:
                case SMOVE:
                case LMOVE:
                case ZRANGESTORE:
                case BLMOVE:
                case LCS:
                    if (command.getObjects().length >= 3) {
                        byte[] convertedKey1 = convert(commandContext, redisCommand, objects[1], convert);
                        objects[1] = convertedKey1;
                        byte[] convertedKey2 = convert(commandContext, redisCommand, objects[2], convert);
                        objects[2] = convertedKey2;
                    }
                    break;
                case ZINTERSTORE:
                case ZUNIONSTORE:
                case ZDIFFSTORE:
                case EXZINTERSTORE:
                case EXZUNIONSTORE:
                case EXZDIFFSTORE:
                    if (objects.length >= 4) {
                        int keyCount1 = (int) Utils.bytesToNum(objects[2]);
                        if (keyCount1 > 0) {
                            byte[] convertedKey1 = convert(commandContext, redisCommand, objects[1], convert);
                            objects[1] = convertedKey1;
                            for (int i = 3; i < 3 + keyCount1; i++) {
                                byte[] convertedKey2 = convert(commandContext, redisCommand, objects[i], convert);
                                objects[i] = convertedKey2;
                            }
                        }
                    }
                    break;
                case ZDIFF:
                case ZUNION:
                case ZINTER:
                case ZINTERCARD:
                case EXZDIFF:
                case EXZUNION:
                case EXZINTER:
                case EXZINTERCARD:
                case ZMPOP:
                case LMPOP:
                case SINTERCARD:
                    if (objects.length >= 3) {
                        int keyCount2 = (int) Utils.bytesToNum(objects[1]);
                        if (keyCount2 > 0) {
                            for (int i = 2; i < 2 + keyCount2; i++) {
                                byte[] convertedKey2 = convert(commandContext, redisCommand, objects[i], convert);
                                objects[i] = convertedKey2;
                            }
                        }
                    }
                    break;
                case BLMPOP:
                case BZMPOP:
                    if (objects.length >= 4) {
                        int keyCount2 = (int) Utils.bytesToNum(objects[2]);
                        if (keyCount2 > 0) {
                            for (int i = 3; i < 3 + keyCount2; i++) {
                                byte[] convertedKey2 = convert(commandContext, redisCommand, objects[i], convert);
                                objects[i] = convertedKey2;
                            }
                        }
                    }
                    break;
                case BITOP:
                    if (objects.length >= 4) {
                        for (int i = 2; i < objects.length; i++) {
                            byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                            objects[i] = convertedKey;
                        }
                    }
                    break;
                case BLPOP:
                case BRPOP:
                case BRPOPLPUSH:
                case BZPOPMAX:
                case BZPOPMIN:
                case EXBZPOPMAX:
                case EXBZPOPMIN:
                    for (int i = 1; i < objects.length - 1; i++) {
                        byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                        objects[i] = convertedKey;
                    }
                    break;
                case XREAD:
                case XREADGROUP:
                    int index = -1;
                    for (int i = 1; i < objects.length; i++) {
                        String string = new String(objects[i], Utils.utf8Charset);
                        if (string.equalsIgnoreCase(RedisKeyword.STREAMS.name())) {
                            index = i;
                            break;
                        }
                    }
                    if (index == -1) {
                        break;
                    }
                    int last = objects.length - index - 1;
                    if (last <= 0) {
                        break;
                    }
                    if (last % 2 != 0) {
                        break;
                    }
                    int keyCount3 = last / 2;
                    for (int i = index + 1; i < index + keyCount3 + 1; i++) {
                        byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                        objects[i] = convertedKey;
                    }
                    break;
                case XINFO:
                case XGROUP:
                    if (objects.length >= 3) {
                        byte[] convertedKey = convert(commandContext, redisCommand, objects[2], convert);
                        objects[2] = convertedKey;
                    }
                    break;
                case JSON_MGET:
                    if (objects.length >= 3) {
                        for (int i=1; i<objects.length - 1; i++) {
                            byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                            objects[i] = convertedKey;
                        }
                    }
                    break;
                default:
                    break;
            }
        } else if (redisCommand == RedisCommand.KEYS) {
            if (objects.length >= 2) {
                byte[] convertedKey = convert(commandContext, redisCommand, objects[1], convert);
                objects[1] = convertedKey;
            }
        } else if (redisCommand == RedisCommand.SCAN) {
            int matchIndex = -1;
            for (int i = 2; i < objects.length; i ++) {
                if (i == matchIndex + 1) {
                    byte[] convertedKey = convert(commandContext, redisCommand, objects[i], convert);
                    objects[i] = convertedKey;
                }
                if ("MATCH".equalsIgnoreCase(new String(objects[i], Utils.utf8Charset))) {
                    matchIndex = i;
                }
            }
            if (matchIndex == -1) {
                byte[] convertedKey = convert(commandContext, redisCommand, Utils.stringToBytes("*"), convert);
                byte[][] args = new byte[objects.length + 2][];
                System.arraycopy(objects, 0, args, 0, objects.length);
                args[objects.length] = RedisKeyword.MATCH.getRaw();
                args[objects.length + 1] = convertedKey;
                command.updateObjects(args);
            }
        } else if (redisCommand == RedisCommand.SUBSCRIBE || redisCommand == RedisCommand.PSUBSCRIBE
                || redisCommand == RedisCommand.UNSUBSCRIBE || redisCommand == RedisCommand.PUNSUBSCRIBE
                || redisCommand == RedisCommand.SSUBSCRIBE || redisCommand == RedisCommand.SUNSUBSCRIBE) {
            if (objects.length > 1) {
                for (int i = 1; i < objects.length; i ++) {
                    byte[] convertedChannels = convert(commandContext, redisCommand, objects[i], convert);
                    objects[i] = convertedChannels;
                }
            }
        } else if (redisCommand == RedisCommand.PUBLISH || redisCommand == RedisCommand.SPUBLISH) {
            if (objects.length > 1) {
                byte[] convertedChannels = convert(commandContext, redisCommand, objects[1], convert);
                objects[1] = convertedChannels;
            }
        } else if (redisCommand == RedisCommand.PUBSUB) {
            if (objects.length >= 2) {
                String subCommand = Utils.bytesToString(objects[1]);
                if (subCommand.equalsIgnoreCase("NUMSUB")) {
                    if (objects.length >= 3) {
                        for (int i=2; i<objects.length; i++) {
                            byte[] convertedChannels = convert(commandContext, redisCommand, objects[i], convert);
                            objects[i] = convertedChannels;
                        }
                    }
                } else if (subCommand.equalsIgnoreCase("CHANNELS")) {
                    if (objects.length == 3) {
                        byte[] convertedChannels = convert(commandContext, redisCommand, objects[2], convert);
                        objects[2] = convertedChannels;
                    }
                }
            }
        }
    }

    private void keyConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (keyConverter == null) return;
        if (redisCommand == RedisCommand.RANDOMKEY) {
            reverseConvertKey(redisCommand, commandContext, reply);
        } else if (redisCommand == RedisCommand.KEYS) {
            if (!(reply instanceof MultiBulkReply)) {
                return;
            }
            reverseConvertKeyList(redisCommand, commandContext, (MultiBulkReply) reply);
        } else if (redisCommand == RedisCommand.SCAN) {
            if (!(reply instanceof MultiBulkReply)) {
                return;
            }
            Reply[] replies = ((MultiBulkReply) reply).getReplies();
            if (replies.length < 2) {
                return;
            }
            if (replies[1] instanceof MultiBulkReply) {
                reverseConvertKeyList(redisCommand, commandContext, (MultiBulkReply) replies[1]);
            }
        } else if (redisCommand == RedisCommand.BLPOP || redisCommand == RedisCommand.BRPOP
                || redisCommand == RedisCommand.BZPOPMAX || redisCommand == RedisCommand.BZPOPMIN
                || redisCommand == RedisCommand.EXBZPOPMAX || redisCommand == RedisCommand.EXBZPOPMIN
                || redisCommand == RedisCommand.ZMPOP || redisCommand == RedisCommand.BZMPOP
                || redisCommand == RedisCommand.LMPOP || redisCommand == RedisCommand.BLMPOP) {
            if (reply instanceof MultiBulkReply) {
                Reply[] replies = ((MultiBulkReply) reply).getReplies();
                if (replies != null && replies.length >= 2) {
                    reverseConvertKey(redisCommand, commandContext, replies[0]);
                }
            }
        } else if (redisCommand == RedisCommand.XREAD || redisCommand == RedisCommand.XREADGROUP) {
            //fork 补丁（plan Task 0.4 Step 5，spec §11）：XREAD/XREADGROUP 响应剥 stream 名前缀。
            //回复形态：[ [streamName, entries], ... ]——每个 stream 一个二元组，首元素是 stream 名
            //（BulkReply）。请求侧 keyConvert 的 XREAD/XREADGROUP 分支只改请求参数，
            //响应里回显的 stream 名原样透传会把物理前缀带给客户端，这里按请求侧同款
            //reverseConvert 原位剥回（含 EXEC 嵌套：EXEC 逐项转换复用本方法）。
            if (reply instanceof MultiBulkReply) {
                Reply[] replies = ((MultiBulkReply) reply).getReplies();
                if (replies != null) {
                    for (Reply streamReply : replies) {
                        if (!(streamReply instanceof MultiBulkReply)) {
                            continue;
                        }
                        Reply[] streamPair = ((MultiBulkReply) streamReply).getReplies();
                        if (streamPair == null || streamPair.length != 2 || !(streamPair[0] instanceof BulkReply)) {
                            continue;
                        }
                        byte[] raw = ((BulkReply) streamPair[0]).getRaw();
                        if (raw == null) {
                            continue;
                        }
                        byte[] converted = keyConverter.reverseConvert(commandContext, redisCommand, raw);
                        ((BulkReply) streamPair[0]).updateRaw(converted);
                    }
                }
            }
        } else if (redisCommand == RedisCommand.SUBSCRIBE || redisCommand == RedisCommand.PSUBSCRIBE
                || redisCommand == RedisCommand.UNSUBSCRIBE || redisCommand == RedisCommand.PUNSUBSCRIBE
                || redisCommand == RedisCommand.SSUBSCRIBE || redisCommand == RedisCommand.SUNSUBSCRIBE) {
            PubSubUtils.checkKeyConverter(redisCommand, command.getCommandContext(), keyConverter, reply);
        } else if (redisCommand == RedisCommand.PUBSUB) {
            byte[][] objects = command.getObjects();
            if (objects.length >= 2) {
                String subCommand = Utils.bytesToString(objects[1]);
                if (subCommand.equalsIgnoreCase("NUMSUB")) {
                    if (reply instanceof MultiBulkReply) {
                        Reply[] replies = ((MultiBulkReply) reply).getReplies();
                        if (replies != null) {
                            if (replies.length % 2 == 0) {
                                for (int i=0; i<replies.length; i+=2) {
                                    reverseConvertKey(redisCommand, commandContext, replies[i]);
                                }
                            }
                        }
                    }
                } else if (subCommand.equalsIgnoreCase("CHANNELS")) {
                    if (reply instanceof MultiBulkReply) {
                        Reply[] replies = ((MultiBulkReply) reply).getReplies();
                        if (replies != null) {
                            for (Reply reply1 : replies) {
                                reverseConvertKey(redisCommand, commandContext, reply1);
                            }
                        }
                    }
                }
            }
        }
    }

    private void reverseConvertKeyList(RedisCommand redisCommand, CommandContext commandContext, MultiBulkReply multiBulkReply) {
        Reply[] replies = multiBulkReply.getReplies();
        if (replies != null) {
            for (Reply reply : replies) {
                reverseConvertKey(redisCommand, commandContext, reply);
            }
        }
    }

    private void reverseConvertKey(RedisCommand redisCommand, CommandContext commandContext, Reply reply) {
        if (!(reply instanceof BulkReply)) {
            return;
        }
        byte[] raw = ((BulkReply) reply).getRaw();
        if (raw != null) {
            byte[] bytes = keyConverter.reverseConvert(commandContext, redisCommand, raw);
            ((BulkReply) reply).updateRaw(bytes);
        }
    }

    private void stringConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (stringConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case GET:
            case GETSET:
            case GETDEL:
            case GETEX:
                if (reply instanceof BulkReply) {
                    byte[] raw = ((BulkReply) reply).getRaw();
                    if (raw != null) {
                        byte[] bytes = stringConverter.valueReverseConvert(commandContext, objects[1], raw);
                        ((BulkReply) reply).updateRaw(bytes);
                    }
                }
                break;
            case MGET:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies != null) {
                        int i = 1;
                        for (Reply reply1 : replies) {
                            if (reply1 instanceof BulkReply) {
                                byte[] raw = ((BulkReply) reply1).getRaw();
                                if (raw != null) {
                                    byte[] bytes = stringConverter.valueReverseConvert(commandContext, objects[i], raw);
                                    ((BulkReply) reply1).updateRaw(bytes);
                                }
                            }
                            i++;
                        }
                    }
                }
                break;
        }
    }

    private void stringConvertRequest(RedisCommand redisCommand, CommandContext commandContext, Command command) {
        if (stringConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case SET:
            case SETNX:
            case GETSET:
                if (objects.length >= 3) {
                    byte[] convertedValue = stringConverter.valueConvert(commandContext, objects[1], objects[2]);
                    if (convertedValue != null) {
                        objects[2] = convertedValue;
                    }
                }
                break;
            case SETEX:
            case PSETEX:
                if (objects.length >= 4) {
                    byte[] convertedValue = stringConverter.valueConvert(commandContext, objects[1], objects[3]);
                    if (convertedValue != null) {
                        objects[3] = convertedValue;
                    }
                }
                break;
            case MSET:
            case MSETNX:
                for (int i = 2; i < objects.length; i += 2) {
                    byte[] convertedValue = stringConverter.valueConvert(commandContext, objects[i - 1], objects[i]);
                    if (convertedValue != null) {
                        objects[i] = convertedValue;
                    }
                }
                break;
        }
    }

    private void setConvertRequest(RedisCommand redisCommand, CommandContext commandContext, Command command) {
        if (setConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case SADD:
            case SREM:
            case SISMEMBER:
            case SMISMEMBER:
                if (objects.length >= 2) {
                    for (int i = 2; i < objects.length; i++) {
                        byte[] convertedValue = setConverter.valueConvert(commandContext, objects[1], objects[i]);
                        if (convertedValue != null) {
                            objects[i] = convertedValue;
                        }
                    }
                }
                break;
        }
    }

    private void setConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (setConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case SMEMBERS:
                if (reply instanceof MultiBulkReply) {
                    updateSetMultiBulkReply(commandContext, objects[1], (MultiBulkReply) reply);
                }
                break;
            case SPOP:
            case SRANDMEMBER:
                if (reply instanceof MultiBulkReply) {
                    updateSetMultiBulkReply(commandContext, objects[1], (MultiBulkReply) reply);
                } else if (reply instanceof BulkReply) {
                    byte[] raw = ((BulkReply) reply).getRaw();
                    byte[] bytes = setConverter.valueReverseConvert(commandContext, objects[1], raw);
                    ((BulkReply) reply).updateRaw(bytes);
                }
                break;
            case SSCAN:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies.length == 2) {
                        Reply reply1 = replies[1];
                        if (reply1 instanceof MultiBulkReply) {
                            updateSetMultiBulkReply(commandContext, objects[1], (MultiBulkReply) reply1);
                        }
                    }
                }
                break;
        }
    }

    private void updateSetMultiBulkReply(CommandContext commandContext, byte[] key, MultiBulkReply multiBulkReply) {
        if (multiBulkReply == null) return;
        Reply[] replies = multiBulkReply.getReplies();
        if (replies == null) return;
        for (Reply reply : replies) {
            if (reply instanceof BulkReply) {
                byte[] raw = ((BulkReply) reply).getRaw();
                byte[] bytes = setConverter.valueReverseConvert(commandContext, key, raw);
                ((BulkReply) reply).updateRaw(bytes);
            }
        }
    }

    private void listConvertRequest(RedisCommand redisCommand, CommandContext commandContext, Command command) {
        if (listConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case LINSERT:
                if (objects.length == 5) {
                    byte[] bytes1 = listConverter.valueConvert(commandContext, objects[1], objects[3]);
                    objects[3] = bytes1;
                    byte[] bytes2 = listConverter.valueConvert(commandContext, objects[1], objects[4]);
                    objects[4] = bytes2;
                }
                break;
            case LPOS:
                if (objects.length >= 3) {
                    byte[] bytes1 = listConverter.valueConvert(commandContext, objects[1], objects[2]);
                    objects[2] = bytes1;
                }
                break;
            case LPUSH:
            case LPUSHX:
            case RPUSH:
            case RPUSHX:
                if (objects.length >= 3) {
                    for (int i = 2; i < objects.length; i++) {
                        byte[] bytes1 = listConverter.valueConvert(commandContext, objects[1], objects[i]);
                        objects[i] = bytes1;
                    }
                }
                break;
            case LSET:
            case LREM:
                if (objects.length == 4) {
                    byte[] bytes1 = listConverter.valueConvert(commandContext, objects[1], objects[3]);
                    objects[3] = bytes1;
                }
                break;
        }
    }

    public void listConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (listConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case RPOP:
            case LPOP: {
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies != null) {
                        for (Reply reply1 : replies) {
                            if (reply1 instanceof BulkReply) {
                                byte[] bytes = listConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply1).getRaw());
                                ((BulkReply) reply1).updateRaw(bytes);
                            }
                        }
                    }
                } else if (reply instanceof BulkReply) {
                    byte[] bytes = listConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply).getRaw());
                    ((BulkReply) reply).updateRaw(bytes);
                }
                break;
            }
            case BRPOP:
            case BLPOP:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies != null && replies.length == 2) {
                        Reply reply1 = replies[0];
                        Reply reply2 = replies[1];
                        if (reply1 instanceof BulkReply && reply2 instanceof BulkReply) {
                            byte[] bytes = listConverter.valueReverseConvert(commandContext, ((BulkReply) reply1).getRaw(), ((BulkReply) reply2).getRaw());
                            ((BulkReply) reply2).updateRaw(bytes);
                        }
                    }
                }
                break;
            case LINDEX:
                if (reply instanceof BulkReply) {
                    byte[] bytes = listConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply).getRaw());
                    ((BulkReply) reply).updateRaw(bytes);
                }
                break;
            case LRANGE:
                if (reply instanceof MultiBulkReply) {
                    for (Reply reply1 : ((MultiBulkReply) reply).getReplies()) {
                        if (reply1 instanceof BulkReply) {
                            byte[] bytes = listConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply1).getRaw());
                            ((BulkReply) reply1).updateRaw(bytes);
                        }
                    }
                }
                break;
        }
    }

    private void hashConvertRequest(RedisCommand redisCommand, CommandContext commandContext, Command command) {
        if (hashConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case HDEL:
            case HEXISTS:
            case HINCRBY:
            case HINCRBYFLOAT:
            case HGET:
            case HMGET:
                if (objects.length >= 3) {
                    for (int i = 2; i < objects.length; i++) {
                        byte[] bytes = hashConverter.fieldConvert(commandContext, objects[1], objects[i]);
                        objects[i] = bytes;
                    }
                }
                break;
            case HSET:
            case HSETNX:
            case HMSET:
                if (objects.length >= 4 && objects.length % 2 == 0) {
                    for (int i = 2; i < objects.length; i += 2) {
                        byte[] field = objects[i];
                        byte[] value = objects[i + 1];
                        byte[] bytes1 = hashConverter.fieldConvert(commandContext, objects[1], field);
                        byte[] bytes2 = hashConverter.valueConvert(commandContext, objects[1], value);
                        objects[i] = bytes1;
                        objects[i + 1] = bytes2;
                    }
                }
                break;
        }
    }

    public void hashConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (hashConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case HGET:
                if (reply instanceof BulkReply) {
                    byte[] raw = ((BulkReply) reply).getRaw();
                    if (raw != null) {
                        byte[] bytes = hashConverter.valueReverseConvert(commandContext, objects[1], raw);
                        ((BulkReply) reply).updateRaw(bytes);
                    }
                }
                break;
            case HVALS:
            case HMGET:
                if (reply instanceof MultiBulkReply) {
                    updateHashValues(commandContext, objects[1], (MultiBulkReply) reply);
                }
                break;
            case HGETALL:
                if (reply instanceof MultiBulkReply) {
                    updateHashKVs(commandContext, objects[1], (MultiBulkReply) reply);
                }
                break;
            case HKEYS:
                if (reply instanceof MultiBulkReply) {
                    updateHashFields(commandContext, objects[1], (MultiBulkReply) reply);
                }
                break;
            case HRANDFIELD:
                if (reply instanceof BulkReply) {
                    byte[] raw = ((BulkReply) reply).getRaw();
                    byte[] bytes = hashConverter.fieldReverseConvert(commandContext, objects[1], raw);
                    ((BulkReply) reply).updateRaw(bytes);
                } else if (reply instanceof MultiBulkReply) {
                    updateHashFields(commandContext, objects[1], (MultiBulkReply) reply);
                }
                break;
            case HSCAN:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies.length == 2) {
                        Reply reply1 = replies[1];
                        if (reply1 instanceof MultiBulkReply) {
                            updateHashKVs(commandContext, objects[1], (MultiBulkReply) reply1);
                        }
                    }
                }
                break;
        }
    }

    private void updateHashKVs(CommandContext commandContext, byte[] key, MultiBulkReply reply) {
        Reply[] replies = reply.getReplies();
        if (replies == null) return;
        if (replies.length % 2 != 0) return;
        for (int i = 0; i < replies.length; i += 2) {
            Reply field = reply.getReplies()[i];
            Reply value = reply.getReplies()[i + 1];
            if (field instanceof BulkReply) {
                byte[] raw = ((BulkReply) field).getRaw();
                byte[] bytes = hashConverter.fieldReverseConvert(commandContext, key, raw);
                ((BulkReply) field).updateRaw(bytes);
            }
            if (value instanceof BulkReply) {
                byte[] raw = ((BulkReply) value).getRaw();
                byte[] bytes = hashConverter.valueReverseConvert(commandContext, key, raw);
                ((BulkReply) value).updateRaw(bytes);
            }
        }
    }

    private void updateHashValues(CommandContext commandContext, byte[] key, MultiBulkReply reply) {
        for (Reply reply1 : reply.getReplies()) {
            if (reply1 instanceof BulkReply) {
                byte[] raw = ((BulkReply) reply1).getRaw();
                byte[] bytes = hashConverter.valueReverseConvert(commandContext, key, raw);
                ((BulkReply) reply1).updateRaw(bytes);

            }
        }
    }

    private void updateHashFields(CommandContext commandContext, byte[] key, MultiBulkReply reply) {
        for (Reply reply1 : reply.getReplies()) {
            if (reply1 instanceof BulkReply) {
                byte[] raw = ((BulkReply) reply1).getRaw();
                byte[] bytes = hashConverter.fieldReverseConvert(commandContext, key, raw);
                ((BulkReply) reply1).updateRaw(bytes);
            }
        }
    }

    private void zsetConvertRequest(RedisCommand redisCommand, CommandContext commandContext, Command command) {
        if (zSetConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case ZADD:
                if (objects.length == 4) {
                    byte[] bytes = zSetConverter.valueConvert(commandContext, objects[1], objects[3]);
                    objects[3] = bytes;
                }
                if (objects.length >= 4) {
                    for (int i = 2; i < objects.length - 1; i++) {
                        byte[] object = objects[i];
                        String s = Utils.bytesToString(object);
                        if (s.equalsIgnoreCase("NX") || s.equalsIgnoreCase("XX")
                                || s.equalsIgnoreCase("GT") || s.equalsIgnoreCase("LT")
                                || s.equalsIgnoreCase("CH") || s.equalsIgnoreCase("INCR")) {
                            continue;
                        }
                        byte[] member = objects[i + 1];
                        byte[] bytes = zSetConverter.valueConvert(commandContext, objects[1], member);
                        objects[i + 1] = bytes;
                        i++;
                    }
                }
                break;
            case ZINCRBY:
                if (objects.length == 4) {
                    byte[] bytes = zSetConverter.valueConvert(commandContext, objects[1], objects[3]);
                    objects[3] = bytes;
                }
                break;
            case ZMSCORE:
            case ZSCORE:
            case ZRANK:
            case ZREM:
            case ZREVRANK:
                if (objects.length >= 3) {
                    for (int i = 2; i < objects.length; i++) {
                        byte[] bytes = zSetConverter.valueConvert(commandContext, objects[1], objects[i]);
                        objects[i] = bytes;
                    }
                }
                break;
        }
    }

    public void zsetConvertReply(RedisCommand redisCommand, CommandContext commandContext, Command command, Reply reply) {
        if (zSetConverter == null) return;
        byte[][] objects = command.getObjects();
        switch (redisCommand) {
            case BZPOPMAX:
            case BZPOPMIN:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies.length == 3) {
                        Reply reply1 = replies[0];
                        Reply reply2 = replies[1];
                        if (reply1 instanceof BulkReply && reply2 instanceof BulkReply) {
                            byte[] bytes = zSetConverter.valueReverseConvert(commandContext, ((BulkReply) reply1).getRaw(), ((BulkReply) reply2).getRaw());
                            ((BulkReply) reply2).updateRaw(bytes);
                        }
                    }
                }
                break;
            case ZPOPMIN:
            case ZPOPMAX:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies != null && replies.length >= 2) {
                        for (int i = 0; i < replies.length; i += 2) {
                            Reply reply1 = replies[i];
                            if (reply1 instanceof BulkReply) {
                                byte[] bytes = zSetConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply1).getRaw());
                                ((BulkReply) reply1).updateRaw(bytes);
                            }
                        }
                    }
                }
                break;
            case ZRANDMEMBER:
            case ZRANGE:
            case ZRANGEBYLEX:
            case ZRANGEBYSCORE:
            case ZREVRANGE:
            case ZREVRANGEBYLEX:
            case ZREVRANGEBYSCORE:
                if (reply instanceof BulkReply) {
                    byte[] bytes = zSetConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) reply).getRaw());
                    ((BulkReply) reply).updateRaw(bytes);
                } else if (reply instanceof MultiBulkReply) {
                    boolean withScores = withScores(objects);
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (withScores) {
                        updateZSetWithScores(commandContext, objects[1], (MultiBulkReply) reply);
                    } else {
                        if (replies != null) {
                            for (Reply member : replies) {
                                byte[] bytes = zSetConverter.valueReverseConvert(commandContext, objects[1], ((BulkReply) member).getRaw());
                                ((BulkReply) member).updateRaw(bytes);
                            }
                        }
                    }
                }
                break;
            case ZSCAN:
                if (reply instanceof MultiBulkReply) {
                    Reply[] replies = ((MultiBulkReply) reply).getReplies();
                    if (replies.length == 2) {
                        Reply reply1 = replies[1];
                        if (reply1 instanceof MultiBulkReply) {
                            updateZSetWithScores(commandContext, objects[1], (MultiBulkReply) reply1);
                        }
                    }
                }
                break;
        }
    }

    private void updateZSetWithScores(CommandContext commandContext, byte[] key, MultiBulkReply multiBulkReply) {
        Reply[] replies = multiBulkReply.getReplies();
        if (replies != null && replies.length % 2 == 0) {
            for (int i = 0; i < replies.length; i += 2) {
                Reply member = replies[i];
                byte[] bytes = zSetConverter.valueReverseConvert(commandContext, key, ((BulkReply) member).getRaw());
                ((BulkReply) member).updateRaw(bytes);
            }
        }
    }

    private boolean withScores(byte[][] objects) {
        for (int i = 2; i < objects.length; i++) {
            String s = Utils.bytesToString(objects[i]);
            if (s.equalsIgnoreCase(RedisKeyword.WITHSCORES.name())) {
                return true;
            }
        }
        return false;
    }


}
