package com.lswq.longtask.api.exception;

/**
 * 流程 YAML 版本与持久化版本不兼容(Major 不同).
 */
public class IncompatibleGraphVersionException extends RuntimeException {

    private final String stored;
    private final String current;

    public IncompatibleGraphVersionException(String stored, String current) {
        super("Incompatible graph version: stored=" + stored + ", current=" + current);
        this.stored = stored;
        this.current = current;
    }

    public String stored() { return stored; }
    public String current() { return current; }
}