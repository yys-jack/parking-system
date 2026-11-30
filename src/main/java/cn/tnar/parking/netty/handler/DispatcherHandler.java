package cn.tnar.parking.netty.handler;

import cn.tnar.parking.aspect.MetricsAspect;
import cn.tnar.parking.config.SchedulerConfig;
import cn.tnar.parking.framework.IdempotencyGuard;
import cn.tnar.parking.framework.TraceMdc;
import cn.tnar.parking.model.Respond;
import cn.tnar.parking.model.RespondProto;
import cn.tnar.parking.model.Transmission;
import cn.tnar.parking.netty.ChannelMaintainer;
import cn.tnar.parking.task.HandlerRegistry;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;

/**
 * 消息分派处理器
 * 负责将消息分派给对应的 Handler 处理，并统一处理异常
 */
@Slf4j
@Component
@ChannelHandler.Sharable
public class DispatcherHandler extends SimpleChannelInboundHandler<Transmission> {

    private final HandlerRegistry handlerRegistry;
    private final Scheduler databaseScheduler;
    private final IdempotencyGuard idempotencyGuard;
    private final MetricsAspect metricsAspect;
    private static final int TIMEOUT_SECONDS = 10;

    public DispatcherHandler(
        HandlerRegistry handlerRegistry,
        SchedulerConfig schedulerConfig,
        IdempotencyGuard idempotencyGuard,
        MetricsAspect metricsAspect) {
        this.handlerRegistry = handlerRegistry;
        this.databaseScheduler = schedulerConfig.databaseScheduler(schedulerConfig.databaseSchedulerProperties());
        this.idempotencyGuard = idempotencyGuard;
        this.metricsAspect = metricsAspect;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Transmission msg) throws Exception {
        String parkCode = ctx.channel().attr(ChannelMaintainer.PARK_CODE_ATTR).get();
        // ========== 请求级 traceId：EventLoop 入口段，携带 parkCode + 客户端消息 ID ==========
        String traceId = TraceMdc.newTraceId(parkCode, msg.getID());
        MDC.put(TraceMdc.KEY, traceId);
        try {
            dispatchMessage(ctx, msg, parkCode, traceId);
        } finally {
            MDC.remove(TraceMdc.KEY);
        }
    }

    private void dispatchMessage(ChannelHandlerContext ctx, Transmission msg, String parkCode, String traceId) {
        log.debug("[MSG_IN] parkCode={}, type={}, id={}", parkCode, msg.getType(), msg.getID());

        // ========== 幂等性检查 ==========
        if (!idempotencyGuard.tryAcquire(ctx.channel(), parkCode, msg.getID())) {
            log.info("[DUPLICATE] parkCode={}, type={}, id={}", parkCode, msg.getType(), msg.getID());
            metricsAspect.recordDuplicate(msg.getType().name(), parkCode);
            // 直接返回 CODE_DUPLICATE，不调用下游 Handler
            Respond duplicateRespond = RespondProto.duplicate("重复的消息 ID");
            Transmission response = Transmission.newBuilder()
                .setID(msg.getID())
                .setType(Transmission.MessageType.TYPE_RESPOND)
                .setMessage(duplicateRespond.toByteString())
                .build();
            ctx.channel().writeAndFlush(response);
            return;
        }
        // ===============================

        if (!Transmission.MessageType.TYPE_RESPOND.equals(msg.getType())) {
            Handler handler = handlerRegistry.getHandler(msg.getType());
            log.debug("[DISPATCH] parkCode={}, type={}, handler={}", parkCode, msg.getType(),
                handler != null ? handler.getClass().getSimpleName() : "null");

            Mono<Respond> responseMono;
            if (handler == null) {
                log.warn("[WARN] 未找到处理器，parkCode={}, messageType={}", parkCode, msg.getType());
                responseMono = Mono.just(RespondProto.success());
            } else {
                responseMono = handler.handle(msg, parkCode);
            }

            log.debug("[SCHEDULER] 开始在 databaseScheduler 执行 doHandle, parkCode={}, type={}", parkCode, msg.getType());
            // traceId 穿透线程切换：Mono.defer 位于 subscribeOn 上游，其 lambda 被
            // subscribeOn 推迟到 databaseScheduler worker 线程执行，先落 MDC 再订阅上游，
            // 恰好覆盖 Handler 业务执行段（fromCallable 同步执行）；doFinally 在信号
            // 结束线程上清理；EventLoop 写回段由 subscribe 回调内 withTraceId 包裹
            Mono.defer(() -> {
                    MDC.put(TraceMdc.KEY, traceId);
                    return responseMono
                        .timeout(Duration.ofSeconds(TIMEOUT_SECONDS),
                            Mono.just(RespondProto.failure("处理超时")))
                        .doOnNext(r -> log.debug("[SCHEDULER] doHandle 执行完成，thread={}", Thread.currentThread().getName()));
                })
                .doFinally(sig -> MDC.remove(TraceMdc.KEY))
                .subscribeOn(databaseScheduler)
                .subscribe(
                    respond -> {
                        // 切换回 EventLoop 线程执行写操作，确保经过编码器
                        ctx.executor().execute(() -> TraceMdc.withTraceId(traceId, () -> {
                            if (ctx.channel().isActive()) {
                                // 使用 channel().writeAndFlush() 而不是 ctx.writeAndFlush()，
                                // 确保从管道头部开始传递，经过所有编码器
                                Transmission response = Transmission.newBuilder()
                                    .setID(msg.getID())
                                    .setType(Transmission.MessageType.TYPE_RESPOND)
                                    .setMessage(respond.toByteString())
                                    .build();
                                ctx.channel().writeAndFlush(response);
                                log.debug("[MSG_OUT] parkCode={}, type={}, id={}, code={}",
                                    parkCode, response.getType(), response.getID(), respond.getCode());
                            }
                        }));
                    },
                    error -> TraceMdc.withTraceId(traceId, () -> {
                        log.error("[ERROR] 处理消息失败，parkCode={}, type={}, id={}, error={}",
                            parkCode, msg.getType(), msg.getID(), error.getMessage());

                        Respond errorRespond = RespondProto.failure("系统异常");
                        Transmission errorResponse = Transmission.newBuilder()
                            .setID(msg.getID())
                            .setType(Transmission.MessageType.TYPE_RESPOND)
                            .setMessage(errorRespond.toByteString())
                            .build();

                        if (ctx.channel().isActive()) {
                            ctx.channel().writeAndFlush(errorResponse);
                            log.debug("[MSG_OUT] parkCode={}, type={}, id={}, code={} (error response)",
                                parkCode, errorResponse.getType(), errorResponse.getID(), errorRespond.getCode());
                        }
                    })
                );
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        // 清理幂等缓存，防止内存泄漏
        idempotencyGuard.cleanup(ctx.channel());
        ChannelMaintainer.remove(ctx.channel());
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent idleStateEvent = (IdleStateEvent) evt;
            log.debug("[IDLE] state={}", idleStateEvent.state());
            if (idleStateEvent.state() == IdleState.READER_IDLE) {
                log.warn("[IDLE] READER_IDLE, closing channel={}", ctx.channel());
                ctx.channel().close();
            }
        } else {
            super.userEventTriggered(ctx, evt);
        }
    }
}
