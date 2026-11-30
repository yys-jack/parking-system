# AGENTS.md — 停车场 Netty 通信框架

停车场 TCP 通信中间件：Java 21 + Spring Boot 3.2 + Netty + Protobuf，业务层为响应式（Project Reactor，Handler 返回 `Mono<Respond>`）。

> 本文件是项目的 Agent/开发快速参考（原 `CLAUDE.md` 已并入此文件）。

## 文档索引

| 场景 | 文档 | 场景 | 文档 |
|------|------|------|------|
| 添加 Handler | docs/DEVELOPMENT.md#4.1 | 数据库配置 | docs/DEVELOPMENT.md#2.1 |
| 消息类型 | docs/DEVELOPMENT.md#5.2 | Redis 配置 | docs/PRODUCTION_DEPLOYMENT.md#3 |
| 响应式编程 | docs/DEVELOPMENT.md#5.4 | 单元测试 | docs/TESTING.md#6.1 |
| Docker 部署 | docs/DOCKER_DEPLOYMENT.md | 监控 | docs/MONITORING.md |
| 故障排查 | docs/DEVELOPMENT.md#8 | 消息幂等性 | docs/DEVELOPMENT.md#5.7 |

完整文档：[DEVELOPMENT.md](docs/DEVELOPMENT.md) · [TESTING.md](docs/TESTING.md) · [DOCKER_DEPLOYMENT.md](docs/DOCKER_DEPLOYMENT.md) · [PRODUCTION_DEPLOYMENT.md](docs/PRODUCTION_DEPLOYMENT.md) · [MONITORING.md](docs/MONITORING.md) · [RESPONSIVE_ARCHITECTURE.md](docs/RESPONSIVE_ARCHITECTURE.md)。

## 快速开始

**环境**：JDK 21 | **启动**：`./gradlew bootRun`（默认 H2；MySQL 加 `--args='--spring.profiles.active=mysql'`） | **测试**：`./gradlew test`（~5 秒）

## 常用命令

```bash
./gradlew test                      # 快速测试（开发中随时跑）
./gradlew checkstyleMain test       # 代码风格 + 测试（提交前必须通过）
./scripts/test-all.sh               # 完整测试套件（~30s，提交前）
./scripts/docker-test.sh            # Docker 健康检查（~60s，部署前）
./gradlew generateProto             # 修改 src/main/proto/message.proto 后必须执行
./gradlew build / bootJar           # 构建
./gradlew runClient -PclientHost=localhost -PclientPort=8889 -PclientSerial=TEST-001 -PclientSecret=test-secret   # 测试客户端
./scripts/build-docker.sh && ./scripts/start.sh   # Docker 构建与启动；docker compose logs -f 看日志
```

报告：JaCoCo `build/reports/jacoco/test/html/index.html` · Checkstyle `build/reports/checkstyle/main.html` · 测试 `build/reports/tests/test/index.html`。

## 添加功能

1. 修改 `src/main/proto/message.proto` → `./gradlew generateProto`（生成代码在 `build/generated/source/proto/`，不要手改）
2. 实现 Handler（或 Repository）
3. 编写单元测试（覆盖率 ≥ 80%）
4. 更新文档

**添加 Handler**：继承 `framework/AbstractHandler` → 加 `@Component` → 实现 `processedType()`/`doHandle()` → 写测试。`task/HandlerRegistry` 自动注册，无需手动登记。

```java
@Slf4j
@Component
public class SpaceHandler extends AbstractHandler {
    public SpaceHandler(MetricsAspect metricsAspect) { super(metricsAspect); }
    @Override
    public Transmission.MessageType processedType() { return Transmission.MessageType.TYPE_SPACE; }
    @Override
    protected Respond doHandle(Transmission transmission, String parkCode) {
        log.info("接收车位上报，parkCode: {}", parkCode);
        return RespondProto.success();
    }
}
```

**响应式**：返回 `Mono<T>` | 空值 `Mono.empty()` | 阻塞操作加 `subscribeOn(Schedulers.boundedElastic())`（或 databaseScheduler，见下文线程规则）。

## 架构与分层规则

包根：`cn.tnar.parking`（`src/main/java/cn/tnar/parking/`）。

- **消息流水线**：`netty/ApiServer.java` → `AuthHandler`（认证，成功后自移除）→ `DispatcherHandler`（按消息类型分派 + `IdempotencyGuard` 幂等拦截）→ 业务 Handler。
- **线程规则（关键）**：Netty EventLoop 线程严禁阻塞。阻塞操作（JDBC、外部 API）必须 `subscribeOn(databaseScheduler)` 卸载到专用线程池（`config/SchedulerConfig`：database/external/cpu 三级隔离，可配超时）；响应写回必须回到 EventLoop（`ctx.executor().execute()`）。队列满时返回 `CODE_BUSY` 过载保护。
- **Repository 模式**：`repository/auth/` 接口 + in-memory / redis / jdbc 三实现，按 `auth.storage.type` 条件加载（`@ConditionalOnProperty`）。
- **幂等性**：同一 TCP 连接内按 `(parkCode, messageId)` 10 秒滑动窗口去重（`framework/IdempotencyGuard`），重复返回 `CODE_DUPLICATE`，每 1 秒清理过期记录。
- **请求级 traceId**：每笔消息在入口生成 `<parkCode>-<消息ID>-<8位随机>` 格式的 traceId（`framework/TraceMdc`；认证阶段尚无 parkCode，以 serial 作前缀），贯穿 MSG_IN → Handler 业务段（DB 线程池）→ MSG_OUT 日志。传播模式：`Mono.defer` 置于 `subscribeOn` 上游落 MDC（deferContextual/doOnSubscribe 均会在切线程时失效）；写回回调用 `withTraceId` 包裹。排查时按 parkCode + 客户端已知消息 ID 直接检索日志。

## 代码规范（checkstyle.xml 强制）

- **命名**：类名大驼峰（`CarInHandler`）| 方法小驼峰（`findBySerial()`）| 常量全大写（`CODE_SUCCESS`）。
- **红线**：行 ≤120 | 方法 ≤100 行 | 参数 ≤8 个 | 圈复杂度 ≤10 | 缩进 4 空格、禁 Tab、禁 star import。
- 每个 Handler/Repository 都要有对应单元测试（`src/test/java/cn/tnar/parking/` 镜像主包结构）。

## 提交前检查（测试必须通过）

```bash
git status && git diff
./scripts/test-all.sh          # 测试必须通过 ✅
./gradlew checkstyleMain test  # 代码风格 + 测试
git diff docs/ AGENTS.md       # 确认文档已更新
```

**Commit Message**：`feat:` 新功能 | `fix:` 修复 | `docs:` 文档 | `refactor:` 重构 | `test:` 测试 | `chore:` 构建。

**文档规范**：

| 修改内容 | 更新文档 |
|---------|---------|
| 业务代码/公共 API | JavaDoc + AGENTS.md |
| 功能模块/配置项 | DEVELOPMENT.md + PRODUCTION_DEPLOYMENT.md |

### Git Worktree

```bash
git worktree add ../parking-feature feature/xxx  # 创建工作树
cd ../parking-feature                            # 切换
git worktree remove feature/xxx                  # 完成后删除
```

## 环境注意事项（Gotchas）

- **JDK 21**：本机安装在 `/home/yy/java/dragonwell-21.0.10`。pre-commit hook 会自动 export `JAVA_HOME`；手动构建时若 java 版本不对，先 `export JAVA_HOME=/home/yy/java/dragonwell-21.0.10`。
- **Git dubious ownership**：仓库属主与当前用户不一致时，git 报 `detected dubious ownership`，用 `git config --global --add safe.directory /workspace/parking-system`（注意路径是容器内路径）解决。
- **pre-commit hook**（`scripts/hooks/`，`./scripts/install-hooks.sh` 安装）：提交前自动跑 `./gradlew test`，测试不过则提交被拒绝。
- Spring Boot 3.x：用 `jakarta.*` 而非 `javax.*`。

## 配置要点

- 端口：HTTP/Actuator 8080，Netty TCP 8889（认证超时 10s，心跳间隔 90s）。
- 数据库 profile：`h2`（默认，`application-h2.yml` + `schema.sql`）/ `mysql`（`application-mysql.yml` + `schema-mysql.sql`），两套 schema 都要维护。
- 认证条目在 `src/main/resources/auth.yml`（serial/parkCode/secret）；redis 模式下刷新缓存 API：`POST /api/auth/refresh` + `X-Admin-Token` 头。
