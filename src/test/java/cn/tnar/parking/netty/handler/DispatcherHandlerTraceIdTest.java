package cn.tnar.parking.netty.handler;

import cn.tnar.parking.aspect.MetricsAspect;
import cn.tnar.parking.config.SchedulerConfig;
import cn.tnar.parking.config.SchedulerProperties;
import cn.tnar.parking.framework.IdempotencyGuard;
import cn.tnar.parking.framework.TraceMdc;
import cn.tnar.parking.model.RespondProto;
import cn.tnar.parking.model.Transmission;
import cn.tnar.parking.netty.ChannelMaintainer;
import cn.tnar.parking.netty.handler.Handler;
import cn.tnar.parking.task.HandlerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.slf4j.MDC;
import reactor.core.publisher.Mono;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

/**
 * DispatcherHandler traceId 传播测试
 *
 * <p>验证：每笔消息生成唯一 traceId；traceId 覆盖 Handler 业务执行段与
 * 响应写回段（MDC）；处理完成后无残留。测试使用 immediate 调度器保证
 * EmbeddedChannel 场景下全链路同步执行。</p>
 */
class DispatcherHandlerTraceIdTest {

    private DispatcherHandler dispatcherHandler;
    private EmbeddedChannel channel;

    @Mock
    private HandlerRegistry handlerRegistry;

    @Mock
    private SchedulerConfig schedulerConfig;

    @Mock
    private SchedulerProperties schedulerProperties;

    private MetricsAspect metricsAspect;
    private AutoCloseable closeable;

    @BeforeEach
    void setUp() {
        closeable = MockitoAnnotations.openMocks(this);

        IdempotencyGuard idempotencyGuard = new IdempotencyGuard();
        metricsAspect = new MetricsAspect(new SimpleMeterRegistry());

        // immediate 调度器使全链路在测试线程同步执行，保证 EmbeddedChannel 断言时序；
        // databaseSchedulerProperties 必须打桩，否则构造函数拿到 null 调度器
        when(schedulerConfig.databaseSchedulerProperties()).thenReturn(schedulerProperties);
        when(schedulerConfig.databaseScheduler(schedulerProperties))
            .thenReturn(reactor.core.scheduler.Schedulers.immediate());

        dispatcherHandler = new DispatcherHandler(handlerRegistry, schedulerConfig, idempotencyGuard, metricsAspect);
        channel = new EmbeddedChannel(dispatcherHandler);
        channel.attr(ChannelMaintainer.PARK_CODE_ATTR).set("TEST-PARK-001");
    }

    @AfterEach
    void tearDown() throws Exception {
        channel.close();
        closeable.close();
        MDC.remove(TraceMdc.KEY);
    }

    /**
     * 在 handle 执行期间记录当前线程 MDC 中的 traceId
     */
    private Handler mdcCapturingHandler(AtomicReference<String> captured) {
        return new Handler() {
            @Override
            public Mono<cn.tnar.parking.model.Respond> handle(Transmission transmission, String parkCode) {
                return Mono.fromCallable(() -> {
                    captured.set(MDC.get(TraceMdc.KEY));
                    return RespondProto.success();
                });
            }

            @Override
            public Transmission.MessageType processedType() {
                return Transmission.MessageType.TYPE_SPACE;
            }
        };
    }

    private Transmission spaceMessage(int id) {
        return Transmission.newBuilder()
            .setID(id)
            .setType(Transmission.MessageType.TYPE_SPACE)
            .build();
    }

    @Test
    @DisplayName("Handler 业务执行段 MDC 携带 8 位十六进制 traceId")
    void handlerExecution_shouldSeeTraceIdInMdc() {
        AtomicReference<String> captured = new AtomicReference<>();
        when(handlerRegistry.getHandler(Transmission.MessageType.TYPE_SPACE))
            .thenReturn(mdcCapturingHandler(captured));

        channel.writeInbound(spaceMessage(100));
        Transmission response = channel.readOutbound();

        assertNotNull(response, "同步执行后应已产生响应");
        assertEquals(Transmission.MessageType.TYPE_RESPOND, response.getType());
        assertNotNull(captured.get(), "doHandle 执行期间 MDC 中应有 traceId");
        assertTrue(captured.get().matches("[0-9a-f]{8}"), "traceId 应为 8 位小写十六进制: " + captured.get());
    }

    @Test
    @DisplayName("两笔消息各自持有不同 traceId")
    void twoMessages_shouldHaveDifferentTraceIds() {
        Set<String> traceIds = new HashSet<>();
        AtomicReference<String> captured = new AtomicReference<>();
        when(handlerRegistry.getHandler(Transmission.MessageType.TYPE_SPACE))
            .thenReturn(new Handler() {
                @Override
                public Mono<cn.tnar.parking.model.Respond> handle(Transmission transmission, String parkCode) {
                    return Mono.fromCallable(() -> {
                        traceIds.add(MDC.get(TraceMdc.KEY));
                        return RespondProto.success();
                    });
                }

                @Override
                public Transmission.MessageType processedType() {
                    return Transmission.MessageType.TYPE_SPACE;
                }
            });

        channel.writeInbound(spaceMessage(100));
        channel.readOutbound();
        channel.writeInbound(spaceMessage(101));
        channel.readOutbound();

        assertEquals(2, traceIds.size(), "每笔消息应有独立 traceId");
    }

    @Test
    @DisplayName("响应写回段（outbound 管道）MDC 携带与业务段相同的 traceId")
    void writeBackSegment_shouldCarrySameTraceId() {
        AtomicReference<String> handlerTrace = new AtomicReference<>();
        AtomicReference<String> writeBackTrace = new AtomicReference<>();
        when(handlerRegistry.getHandler(Transmission.MessageType.TYPE_SPACE))
            .thenReturn(mdcCapturingHandler(handlerTrace));

        // 在 dispatcher 与管道尾部之间插入 outbound 探针，
        // 响应 writeAndFlush 时（写回段 withTraceId 作用域内）记录 MDC
        EmbeddedChannel probeChannel = new EmbeddedChannel(dispatcherHandler,
            new io.netty.channel.ChannelOutboundHandlerAdapter() {
                @Override
                public void write(io.netty.channel.ChannelHandlerContext ctx, Object msg,
                                  io.netty.channel.ChannelPromise promise) throws Exception {
                    writeBackTrace.set(MDC.get(TraceMdc.KEY));
                    super.write(ctx, msg, promise);
                }
            });
        probeChannel.attr(ChannelMaintainer.PARK_CODE_ATTR).set("TEST-PARK-001");

        try {
            probeChannel.writeInbound(spaceMessage(200));
            assertNotNull(probeChannel.readOutbound());

            assertNotNull(handlerTrace.get(), "业务段应有 traceId");
            assertNotNull(writeBackTrace.get(), "写回段应有 traceId");
            assertEquals(handlerTrace.get(), writeBackTrace.get(), "写回段与业务段 traceId 应一致");
        } finally {
            probeChannel.close();
        }
    }

    @Test
    @DisplayName("处理完成后当前线程 MDC 无 traceId 残留")
    void afterProcessing_shouldNotLeakTraceId() {
        AtomicReference<String> captured = new AtomicReference<>();
        when(handlerRegistry.getHandler(Transmission.MessageType.TYPE_SPACE))
            .thenReturn(mdcCapturingHandler(captured));

        channel.writeInbound(spaceMessage(100));
        channel.readOutbound();

        // 全链路同步执行完毕，入口段 try/finally、doFinally、withTraceId 均已清理
        assertNull(MDC.get(TraceMdc.KEY), "处理完成后 MDC 不应残留 traceId");
    }
}
