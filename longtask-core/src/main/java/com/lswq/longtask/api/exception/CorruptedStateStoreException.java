package com.lswq.longtask.api.exception;

/** 持久化检查点存在但无法安全反序列化时抛出，避免把损坏文件误判为新任务。 */
public class CorruptedStateStoreException extends RuntimeException {
    public CorruptedStateStoreException(String message, Throwable cause) {
        super(message, cause);
    }
}
