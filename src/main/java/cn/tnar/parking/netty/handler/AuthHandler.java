package cn.tnar.parking.netty.handler;

import cn.tnar.parking.aspect.MetricsAspect;
import cn.tnar.parking.framework.TraceMdc;
import cn.tnar.parking.model.Authenticate;
import cn.tnar.parking.model.Respond;
import cn.tnar.parking.model.RespondProto;
import cn.tnar.parking.model.Transmission;
import com.google.protobuf.InvalidProtocolBufferException;
import cn.tnar.parking.netty.ChannelMaintainer;
import cn.tnar.parking.repository.auth.AuthInfo;
import cn.tnar.parking.repository.auth.ReactiveAuthRepository;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * 认证处理器
 */
@Slf4j
@ChannelHandler.Sharable
@Component
public class AuthHandler extends SimpleChannelInboundHandler<Transmission> {

    private final ReactiveAuthRepository authRepository;
    private final MetricsAspect metricsAspect;

    public AuthHandler(ReactiveAuthRepository authRepository, MetricsAspect metricsAspect) {
        this.authRepository = authRepository;
        this.metricsAspect = metricsAspect;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Transmission msg) {
        Channel channel = ctx.channel();
        log.info("AuthHandler received message type: {}", msg.getType());

        if (msg.getType() != Transmission.MessageType.TYPE_AUTHENTICATE) {
            log.warn("Non-authenticate message received, closing connection");
            channel.close();
            return;
        }

        Authenticate authenticate;
        try {
            authenticate = Authenticate.parseFrom(msg.getMessage());
        } catch (InvalidProtocolBufferException e) {
            log.error("Failed to parse authenticate message", e);
            channel.close();
            return;
        }

        String secret = authenticate.getSecret();
        String serial = authenticate.getSerial();
        long authStart = System.nanoTime();

        // ========== 请求级 traceId：EventLoop 入口段，携带 serial + 客户端消息 ID ==========
        // 认证阶段尚无 parkCode（认证成功后才获得），以客户端 serial 为检索前缀
        String traceId = TraceMdc.newTraceId(serial, msg.getID());
        MDC.put(TraceMdc.KEY, traceId);
        try {
            // 优化：单次查询同时完成验证和获取 authInfo，避免 N+1 查询
            authRepository.findBySerial(serial)
                    .switchIfEmpty(Mono.error(new RuntimeException("serial not found")))
                    .flatMap(authInfo -> {
                        // 复用查询结果进行验证，避免第二次数据库查询
                        if (!authInfo.getSecret().equals(secret)) {
                            return Mono.error(new RuntimeException("invalid credentials"));
                        }
                        return Mono.just(authInfo);
                    })
                    .doOnNext(authInfo -> TraceMdc.withTraceId(traceId, () ->
                            completeAuthentication(ctx, msg, authInfo, authStart, serial)))
                    .onErrorResume(error -> {
                        TraceMdc.withTraceId(traceId, () ->
                                handleAuthError(ctx, error, authStart, serial));
                        return Mono.empty();
                    })
                    .doFinally(sig -> MDC.remove(TraceMdc.KEY))
                    .subscribe();
        } catch (RuntimeException e) {
            MDC.remove(TraceMdc.KEY);
            throw e;
        }
    }

    private void completeAuthentication(ChannelHandlerContext ctx, Transmission msg,
                                        AuthInfo authInfo, long authStart, String serial) {
        long duration = System.nanoTime() - authStart;
        double durationSeconds = duration / 1_000_000_000.0;

        String parkCode = authInfo.getParkCode();
        metricsAspect.recordAuthSuccess(parkCode, durationSeconds);
        ChannelMaintainer.add(parkCode, ctx.channel());
        ctx.channel().attr(ChannelMaintainer.PARK_CODE_ATTR).setIfAbsent(parkCode);

        Respond resp = RespondProto.success();
        Transmission ret = Transmission.newBuilder()
                .setType(Transmission.MessageType.TYPE_RESPOND)
                .setID(msg.getID())
                .setMessage(resp.toByteString())
                .build();

        ctx.channel().writeAndFlush(ret).addListener(future -> {
            if (future.isSuccess()) {
                log.info("parkCode: {} auth success", parkCode);
            } else {
                log.error("parkCode: {} auth success but response failed", parkCode);
            }
            removeAuthHandler(ctx.pipeline());
        });
    }

    private void handleAuthError(ChannelHandlerContext ctx, Throwable error,
                                 long authStart, String serial) {
        long duration = System.nanoTime() - authStart;
        double durationSeconds = duration / 1_000_000_000.0;
        String reason = error.getMessage() != null ? error.getMessage() : "unknown error";

        log.error("Authentication error: {}", error.getMessage());
        metricsAspect.recordAuthFailure(serial, "error: " + reason, durationSeconds);
        ctx.channel().close();
    }

    private void removeAuthHandler(ChannelPipeline pipeline) {
        if (pipeline.get(this.getClass()) != null) {
            pipeline.remove(this);
        }
        if (pipeline.get("auth-timeout") != null) {
            pipeline.remove("auth-timeout");
        }
        if (pipeline.get("auth-disconnect") != null) {
            pipeline.remove("auth-disconnect");
        }
        log.info("AuthHandler removed");
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        log.info("AuthHandler has been removed");
    }
}
