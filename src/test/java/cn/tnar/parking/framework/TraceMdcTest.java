package cn.tnar.parking.framework;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TraceMdc 单元测试
 */
class TraceMdcTest {

    @AfterEach
    void cleanUp() {
        MDC.remove(TraceMdc.KEY);
    }

    @Test
    @DisplayName("newTraceId 返回 8 位小写十六进制")
    void newTraceId_format() {
        String traceId = TraceMdc.newTraceId();
        assertThat(traceId).hasSize(8).matches("[0-9a-f]{8}");
    }

    @Test
    @DisplayName("newTraceId 多次生成不重复")
    void newTraceId_unique() {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            seen.add(TraceMdc.newTraceId());
        }
        assertThat(seen).hasSize(1000);
    }

    @Test
    @DisplayName("newTraceId(parkCode, messageId) 生成 parkCode-消息ID-随机段 格式的 traceId")
    void newTraceId_withParkCodeAndMessageId() {
        String traceId = TraceMdc.newTraceId("PARK001", 100);
        assertThat(traceId).matches("PARK001-100-[0-9a-f]{8}");
    }

    @Test
    @DisplayName("parkCode 为 null 或空时使用 nopark 占位")
    void newTraceId_withNullParkCode() {
        assertThat(TraceMdc.newTraceId(null, 100)).matches("nopark-100-[0-9a-f]{8}");
        assertThat(TraceMdc.newTraceId("", 100)).matches("nopark-100-[0-9a-f]{8}");
    }

    @Test
    @DisplayName("同一 parkCode + 消息 ID 多次生成，随机段不重复")
    void newTraceId_withParkCodeAndMessageId_unique() {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            seen.add(TraceMdc.newTraceId("PARK001", 100));
        }
        assertThat(seen).hasSize(1000);
    }

    @Test
    @DisplayName("applyMdc 将 Context 中的 traceId 写入 MDC")
    void applyMdc_putsTraceId() {
        ContextView context = Context.of(TraceMdc.KEY, "abc12345");
        String applied = TraceMdc.applyMdc(context);
        assertThat(applied).isEqualTo("abc12345");
        assertThat(MDC.get(TraceMdc.KEY)).isEqualTo("abc12345");
    }

    @Test
    @DisplayName("applyMdc 在 Context 无 traceId 时清除 MDC 残留")
    void applyMdc_removesResidue() {
        MDC.put(TraceMdc.KEY, "stale-id");
        ContextView context = Context.empty();
        String applied = TraceMdc.applyMdc(context);
        assertThat(applied).isNull();
        assertThat(MDC.get(TraceMdc.KEY)).isNull();
    }

    @Test
    @DisplayName("withTraceId 执行结束后清理 MDC")
    void withTraceId_cleansUp() {
        TraceMdc.withTraceId("abc12345", () -> {
            assertThat(MDC.get(TraceMdc.KEY)).isEqualTo("abc12345");
        });
        assertThat(MDC.get(TraceMdc.KEY)).isNull();
    }

    @Test
    @DisplayName("withTraceId 在异常时同样清理 MDC 并透传异常")
    void withTraceId_cleansUpOnError() {
        assertThatThrownBy(() -> TraceMdc.withTraceId("abc12345", () -> {
            assertThat(MDC.get(TraceMdc.KEY)).isEqualTo("abc12345");
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(MDC.get(TraceMdc.KEY)).isNull();
    }

    @Test
    @DisplayName("withTraceId 带返回值版本返回结果并清理 MDC")
    void withTraceId_supplier() {
        String result = TraceMdc.withTraceId("abc12345", () -> {
            assertThat(MDC.get(TraceMdc.KEY)).isEqualTo("abc12345");
            return "ok";
        });
        assertThat(result).isEqualTo("ok");
        assertThat(MDC.get(TraceMdc.KEY)).isNull();
    }
}
