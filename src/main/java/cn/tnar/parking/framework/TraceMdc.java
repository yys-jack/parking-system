package cn.tnar.parking.framework;

import org.slf4j.MDC;

import java.util.UUID;
import java.util.function.Function;
import reactor.util.context.ContextView;

/**
 * 请求级 traceId 工具
 *
 * <p>一笔消息横跨 EventLoop → databaseScheduler → EventLoop 三类线程，
 * MDC 基于 ThreadLocal，直接 put 会在 {@code subscribeOn} 切换线程时丢失。
 * 本类约定：traceId 以 Reactor Context 为载体穿透线程切换，
 * 在每个执行段入口用 {@link #applyMdc(ContextView)} / {@link #withTraceId(String, Runnable)}
 * 落回 MDC，段结束必须清理。</p>
 */
public final class TraceMdc {

    /** MDC 及 Reactor Context 中 traceId 的键名 */
    public static final String KEY = "traceId";

    private TraceMdc() {
    }

    /**
     * 生成新的 traceId：8 位小写十六进制（UUID 截断）
     */
    public static String newTraceId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    /**
     * 生成携带停车场编码与客户端消息 ID 的 traceId，
     * 格式 {@code <parkCode>-<消息ID>-<8位随机>}，如 {@code PARK001-100-a3f9c2e1}
     *
     * <p>parkCode 与消息 ID 均为排查时的已知信息：跨多停车场检索时可先按 parkCode 缩小范围，
     * 单停车场内再按客户端已知的消息 ID 定位；随机后缀保证同一停车场在幂等窗口外
     * 重用消息 ID 时 traceId 仍唯一。</p>
     */
    public static String newTraceId(String parkCode, long messageId) {
        String prefix = (parkCode == null || parkCode.isEmpty() ? "nopark" : parkCode) + "-" + messageId;
        return prefix + "-" + newTraceId();
    }

    /**
     * 将 Context 中的 traceId 写入当前线程 MDC；Context 无 traceId 时清除 MDC 残留
     *
     * @return Context 中实际生效的 traceId，无则为 null
     */
    public static String applyMdc(ContextView context) {
        String traceId = context.getOrDefault(KEY, null);
        if (traceId != null) {
            MDC.put(KEY, traceId);
        } else {
            MDC.remove(KEY);
        }
        return traceId;
    }

    /**
     * 在当前线程以指定 traceId 执行一段逻辑，结束（含异常）后清理 MDC
     */
    public static void withTraceId(String traceId, Runnable action) {
        MDC.put(KEY, traceId);
        try {
            action.run();
        } finally {
            MDC.remove(KEY);
        }
    }

    /**
     * 在当前线程以指定 traceId 执行一段有返回值的逻辑，结束（含异常）后清理 MDC
     */
    public static <T> T withTraceId(String traceId, java.util.function.Supplier<T> action) {
        MDC.put(KEY, traceId);
        try {
            return action.get();
        } finally {
            MDC.remove(KEY);
        }
    }
}
