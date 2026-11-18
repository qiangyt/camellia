package com.netease.nim.camellia.redis.proxy.luascript;

/**
 * 规则引擎内部拒绝（fail-closed）：改写/匹配过程中发现规则与实际命令不匹配（参数越界、
 * numkeys 不自洽、operations 声明 reject 等），由门禁统一转为「未注册」拒绝回复并留 ERROR 日志。
 * 这类拒绝不打到客户端细节（对外统一保守错误串），细节进日志供排查。
 */
public class LuaScriptRejectException extends RuntimeException {

    public LuaScriptRejectException(String message) {
        super(message);
    }

    public LuaScriptRejectException(String message, Throwable cause) {
        super(message, cause);
    }
}
