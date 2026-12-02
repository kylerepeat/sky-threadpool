# sky-threadpool

基于 Java 原生 `ThreadPoolExecutor` 二次开发的**可观测、急迫扩容（eager scaling）线程池** Maven 模块。

解决三个问题：

1. **原生线程池扩容太慢**：`ThreadPoolExecutor` 要等队列**满了**才把线程从 `corePoolSize` 扩到 `maximumPoolSize`。
   本模块改为：核心线程 → **只要还有提交需求就先扩线程直到 `maximumPoolSize`** → 顶到上限才进队列 → 队列真满才走拒绝策略。
   并发提交的竞态边界由专用拒绝处理器兜底，**不误拒、不丢任务**。
2. **SkyWalking 跨线程上下文自动透传**：提交 `Runnable` / `Callable` 时在线程池边界自动用官方
   `RunnableWrapper` / `CallableWrapper` 包装，业务代码不用到处手动包 Wrapper。
3. **队列内存与指标可观测**：实时统计队列任务估算内存字节数（入队累加、出队扣减、消费完归零），
   并把活跃线程数、当前线程数、队列长度、队列内存字节数注册为 SkyWalking Meter Gauge；
   同时提供快照查询与自定义 Sink / 周期上报。

## 坐标

```xml
<dependency>
    <groupId>com.orangemoon</groupId>
    <artifactId>sky-threadpool</artifactId>
    <version>1.0.0</version>
</dependency>
```

模块本身依赖 `org.apache.skywalking:apm-toolkit-trace:9.4.0` 与 `apm-toolkit-meter:9.4.0`
（均为轻量 toolkit，无传递依赖）。JDK 8+ 可编译运行。

## 快速开始

```java
// 就是你验收用的配置：core=2, max=5, 队列 100
ObservableThreadPoolExecutor pool = SkyPool.create(2, 5, 100);

// 一次丢 5 个耗时任务 -> 线程数直接涨到 5，而不是停在 2
for (int i = 0; i < 5; i++) {
    pool.execute(() -> doSomethingSlow());
}

// Callable 同样自动透传 SkyWalking 上下文
Future<String> future = pool.submit(() -> callRemote());

// 优雅关闭
pool.shutdown();
pool.awaitTermination(10, TimeUnit.SECONDS);
```

完整定制用 Builder：

```java
RecordingMetricsSink sink = new RecordingMetricsSink(); // 或自定义 MetricsSink
ObservableThreadPoolExecutor pool = SkyPool.builder()
        .name("order-pool")                 // 线程名前缀 / 指标 tag
        .corePoolSize(2)
        .maximumPoolSize(5)
        .queueCapacity(100)
        .keepAliveTime(60, TimeUnit.SECONDS)
        .rejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy()) // 最终拒绝策略
        .contextPropagator(SkyWalkingTaskContextPropagator.INSTANCE)    // 默认即是它
        .memoryEstimator(TaskMemoryEstimator.DEFAULT)                   // 反射估算 byte[] 等
        .addMetricsSink(new JdkLoggingMetricsSink())
        .bindSkyWalkingMetrics(true)                                    // 默认注册 4 个 Gauge
        .build();

// 周期把快照推给所有 Sink（可选）
try (MetricsReporter reporter = MetricsReporter.start(pool, Duration.ofSeconds(10))) {
    // ...
}
```

## 扩容行为说明

| 阶段 | 原生 ThreadPoolExecutor | 本模块 |
|---|---|---|
| 提交数 ≤ core | 建核心线程 | 相同 |
| core 已满、队列未满 | **入队**，线程数停在 core | **继续新建工作线程直到 max** |
| 线程数 = max、队列未满 | 入队 | 入队（并开始内存记账） |
| 队列满 | 建非核心线程到 max（若尚未到）→ 拒绝 | 线程早已到 max；直入队失败 → 走拒绝策略 |

实现要点：自定义 `MemoryAccountingQueue#offer` 在 `poolSize < maximumPoolSize` 时刻意返回 `false`
（不入队、不记账），迫使父类 `execute` 走 `addWorker(command, false)` 直接扩线程；
当并发下 `addWorker` 抢最后一个名额失败而进入拒绝流程时，`EagerExpansionRejectionHandler`
会先绕过急迫判定把任务直接塞进仍有容量的队列，失败才委托用户拒绝策略。

## 队列内存观测

```java
long bytes = pool.getQueueMemoryBytes();          // 队列中任务负载的估算字节数
PoolMetrics m = pool.snapshotMetrics();           // 一次性快照
pool.publishMetrics();                            // 采集并回调所有 MetricsSink

m.getActiveCount();           // 活跃线程数
m.getPoolSize();              // 当前线程数
m.getCorePoolSize(); / m.getMaximumPoolSize();
m.getQueueSize();             // 队列长度
m.getQueueRemainingCapacity();
m.getQueueMemoryBytes();      // 队列估算内存字节数
m.getCompletedTaskCount();
```

估算口径：

- 任务实现 `MemorySizeAware#estimatedMemoryBytes()` 时以任务自报值为准（最精确，推荐带大负载的任务实现它）；
- 否则默认 `ReflectiveTaskMemoryEstimator` 沿类继承链扫描任务直接持有的**基本类型数组**
  （`byte[]` 按 1 字节/元素，`long[]`/`double[]` 按 8 字节等），能直接识别任务字段或
  lambda 捕获的 `byte[]` 负载；也可用 `TaskMemoryEstimator.reflective(overheadBytes)` 加固定开销。
- 每个任务的估算值在包装时固定，入队累加、所有出队路径（`poll/take/remove/drainTo/clear`）
  按同一值扣减，因此计数器严格对称，任务消费完必然归零。

## SkyWalking

- **上下文透传**：默认传播器 `SkyWalkingTaskContextPropagator` 内部调用
  `RunnableWrapper.of` / `CallableWrapper.of`。生产环境启动应用时挂载 SkyWalking Agent：

  ```bash
  java -javaagent:/path/to/skywalking-agent.jar -Dskywalking.agent.service_name=order-service -jar your-app.jar
  ```

  Agent 会增强这些 Wrapper，自动完成 trace 上下文快照捕获、工作线程续接与清理，
  业务代码直接 `pool.execute(...)` / `pool.submit(...)` 即可，无需任何手动包装。
  未挂载 Agent 时 Wrapper 是薄委托，不影响任务执行。
  如需关闭或替换传播逻辑，实现 `TaskContextPropagator` 并通过 Builder 注入即可。

- **指标上报**：`SkyWalkingMetricsBinder.bind(pool, "your_prefix")`（Builder 默认自动绑定，
  前缀默认 `sky_threadpool`）注册四个 Gauge：

  | 指标名 | 含义 |
  |---|---|
  | `sky_threadpool_active_count` | 活跃线程数 |
  | `sky_threadpool_pool_size` | 当前线程数 |
  | `sky_threadpool_queue_size` | 队列长度 |
  | `sky_threadpool_queue_memory_bytes` | 队列估算内存字节数 |

  Gauge 通过 Supplier 实时读池；挂载 Agent 后由 meter toolkit 周期上报到 OAP。
  多池场景请用不同前缀或 `.tag("pool", name)` 区分（Builder 已自动带 `pool` tag）。

## 测试

```bash
mvn test
```

测试覆盖（JUnit 5）：

- `ExpansionPolicyTest`：core=2/max=5/queue=100 提交 5 个阻塞耗时任务，断言线程直接到 5、
  active=5、队列长度 0；以及“先扩到 max 再入队”（core=2/max=3 提交 4 任务 → 3 运行 + 1 排队）。
- `ConcurrencyBoundaryTest`：16 线程并发提交恰好 max+queue=105 个全阻塞任务，断言零误拒、
  队列恰好 100、释放后 105 个任务全部执行一次；队列真满时第 5 个任务抛
  `RejectedExecutionException`；3000 任务高 churn + CallerRunsPolicy 不丢任务。
- `QueueMemoryAccountingTest`：队列各移除路径记账对称；5 慢任务占满线程后提交
  4096+2048+1024 字节 `byte[]` 任务与 1234 字节自报任务，断言字节数涨到 9426，
  消费后回落 0；`submit(Runnable)` 路径同样验证。
- `ContextPropagationTest`：用录制式传播器在真实池线程上验证提交线程捕获、工作线程恢复、
  执行后 ThreadLocal 清理、线程复用无泄漏，覆盖 Runnable / `submit(Runnable)` / Callable。
- `SkyWalkingIntegrationTest`：断言默认传播器产出官方 `RunnableWrapper`/`CallableWrapper`
  且委托执行正确；池中队列元素的委托确为 SkyWalking Wrapper；Noop 传播器可用。
- `MetricsReportingTest`：快照 / Sink / SkyWalking Gauge 三者数值一致且随负载变化、归零；
  周期上报器多次回调；JDK 日志 Sink 正常。

> 测试中不依赖 SkyWalking Agent / OAP：toolkit 在无 Agent 时为薄委托，
> 因此 `mvn test` 可独立通过；真实 trace 续接与指标上报在挂载 Agent 的运行环境中生效。
