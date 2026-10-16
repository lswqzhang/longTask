package com.lswq.longtask.api.model;

/**
 * {@link TaskInstance} 错误表 ({@code nodeErrors}) 里的保留键约定.
 *
 * <p>这些键不是节点抛出的异常文本, 而是框架写入的状态标记, 因此与业务错误共用同一张表;
 * 任何以 {@code "__"} 开头的键都属于框架保留, 业务侧不得写入.</p>
 */
public final class ReservedKeys {

    /** 图级标记: 用户已请求取消, 值为 {@link #CANCELLED_BY_USER}. */
    public static final String CANCEL = "__cancel__";

    /** {@link #CANCEL} 的取值. */
    public static final String CANCELLED_BY_USER = "cancelled by user";

    /**
     * 节点级标记前缀: 该节点因上游失败(或整图取消)被兜底置为 SKIPPED, 从未真正执行,
     * 完整值为 {@code __skipped_by_failure__:<触发失败的节点 id, 逗号分隔>}.
     *
     * <p>与之相对, 条件边剪枝产生的 SKIPPED 不带此标记 —— resume 只复位带标记的节点,
     * 剪枝结果保持原样.</p>
     */
    public static final String SKIPPED_BY_FAILURE = "__skipped_by_failure__";

    private ReservedKeys() {
    }

    /** 构造 {@link #SKIPPED_BY_FAILURE} 标记值. */
    public static String skippedByFailure(String triggerNodeIds) {
        return SKIPPED_BY_FAILURE + ":" + triggerNodeIds;
    }

    /** 判断错误文本是否为 {@link #SKIPPED_BY_FAILURE} 标记. */
    public static boolean isSkippedByFailure(String error) {
        return error != null && error.startsWith(SKIPPED_BY_FAILURE);
    }
}
