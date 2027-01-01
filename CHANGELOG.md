# Changelog — oekit/bootstrap

所有 notable 变更记录如下。格式参考 [Keep a Changelog](https://keepachangelog.com/)。

## [nacos/v0.3.30] — 2027-01-01

- 父模块地板随 bootstrap v0.9.7 同 train 升版（obs：v0.9.1 → v0.9.7；nacos：v0.9.2 → v0.9.7）；obs：传播器注释对齐 tracing v0.7.0 缺省组合（#385）与上游依赖升级（prometheus/client_golang v1.25.0、prometheus/common v0.74.0、grpc-gateway v2.35.0 等）；nacos：矩阵依赖地板对齐（registry/nacos v0.4.3、registry/nacosimpl v0.3.9、nns v0.19.2）；无 API 变更

## [obs/v0.2.30] — 2027-01-01

- 父模块地板随 bootstrap v0.9.7 同 train 升版（obs：v0.9.1 → v0.9.7；nacos：v0.9.2 → v0.9.7）；obs：传播器注释对齐 tracing v0.7.0 缺省组合（#385）与上游依赖升级（prometheus/client_golang v1.25.0、prometheus/common v0.74.0、grpc-gateway v2.35.0 等）；nacos：矩阵依赖地板对齐（registry/nacos v0.4.3、registry/nacosimpl v0.3.9、nns v0.19.2）；无 API 变更

## [v0.9.7] — 2027-01-01

- 矩阵依赖地板对齐：concurrency v0.55.5 → v0.55.8、core v0.25.5 → v0.25.6、logx v0.20.0 → v0.20.2、pkg v0.94.0 → v0.94.4；无 API 变更

## [v0.9.6] — 2026-12-29

- RunServerCore 在 OnReady 非空、探活未禁用而 Probe 为 nil 时构造期 fail-fast（#441）

关联问题单：bootstrap#441。

## [v0.9.5] — 2026-12-28

- fix: healthz.Handle 与 NewWorkerManager 对 nil ctx 兜底归一（#435）

关联问题单：bootstrap#435。

## [v0.9.4] — 2026-12-26

- WorkerManager.AddTicker/AddOnce 入口拒绝 nil fn 并返回哨兵 ErrNilTask，避免周期任务每 tick panic 被收编成 ERROR（#428）

关联问题单：bootstrap#428。

## [v0.9.3] — 2026-12-26

- RunServerCore 探活协程内联 recover+日志+RequestShutdown（#423）

关联问题单：bootstrap#423。

## [nacos/v0.3.29] — 2026-12-23

- fix(nacos): nns-client closer 提前注册到 PhaseFinal，Required 且关停竞态拒绝 TryGoBackground 时仍关闭 NNS 客户端

## [v0.9.2] — 2026-12-10

- ci(governance): matrix_tools_ref 对齐最新判据 + 启用 CodeQL 定时扫描（oekit/oekit#388）（#377）; docs(api-compat): 补单源口径书引用（#376）

## [obs/v0.2.29] — 2026-12-10

- ci(governance): matrix_tools_ref 对齐最新判据 + 启用 CodeQL 定时扫描（oekit/oekit#388）（#377）; docs(api-compat): 补单源口径书引用（#376）

## [nacos/v0.3.28] — 2026-12-08

- 依赖地板追平：github.com/oekit/nns v0.14.1 + github.com/oekit/nns/nacos v0.2.0 + github.com/oekit/pkg v0.73.0——修掉已发布产物地板过旧、与 nns v0.14.x 组合编译失败（nns v0.14.0 起 `ProviderFunc` 的 `sdkClosers` 升格 `[]func() error`，而 nns/nacos v0.1.0 仍是旧签名 `[]func()` ⇒ 下游 `go get` 该组合直接编译不过）（matrix-tools#406）

关联问题单：matrix-tools#406。

## [v0.9.1] — 2026-12-04

- refactor(healthz): 收割骨架收编单源 healthz.Harvest 泛型骨架 + ErrTotalTimeout 哨兵（#353，第七轮审计 Lane3 条目6——collectResults 50→31 行、helper 级 4 单测；hertz/health 消费接入随其下一版）

## [v0.9.0] — 2026-12-01

- feat(bootstrap): RunServerCore 单源骨架——hertz/kitex RunServer 外层编排 ~80 行逐字平行收编（2026-12-01 服务族审计条目 1，bootstrap#334，bootstrap#335）：GoBackground 包装/recover→RequestShutdown/禁用探活同步回调/探活三分叉（成功 return·ErrProbeAborted 记 Info 不关机·失败 Error+关机）/Run 失败→关机/探活超时归一（0→lifecycle.DefaultProbeTimeout 单源）六件事一份实现；领域缝三枚保序不硬焊（ProbeDisabledBeforeBackground 回调时机、ProbeDisabledMsg 文案、BeforeProbe/ExitBackground 领域接线）；hertz/kitex 消费随各自地板波迁移
- **BREAKING**（refactor）：`WorkerManager.Close` 签名从 `Close()` 改为 `Close(ctx context.Context) error`——对齐 org 生命周期硬规则「组件 Close 统一 `Close(ctx) error` 签名 + sync.Once 幂等」（matrix-tools code_pattern_gate B1，2026-11-28 治理波存量燃尽）。行为注记：关停语义不变（cancel + 无限期 wg.Wait）；入参 ctx 暂不参与有界化（任务关停信号是 manager 构造期自持的 context），有界等待仍走 `CloseTimeout(d)`；重复调用收编进 sync.Once（cancel/wg.Wait 本就幂等，可观察行为与此前一致），返回值恒 nil。迁移：调用点 `wm.Close()` → `wm.Close(context.Background())`（或传业务 ctx）。仓内调用点已同步（含测试）。

## [v0.8.0] — 2026-11-30

- refactor(app)!: App 第二资源表并入 lifecycle.Manager——治理审计 §三-D4（生命周期双注册表）。App 自带 closers/preClose 第二队列 + 私有执行引擎（−78 行）删除：AddResource/AddResourceTimeout → mgr.AddInPhase(PhaseClose)（LIFO 退卷窗）、AddPreCloseHook → mgr.AddInPhase(PhasePreClose)、ShutdownHookComponent.Late=true / nacos nns-client / obs tracing → PhaseFinal 显式归位——ordering 语义由 core v0.20.0 相位结构承载而非文档补丁。公开 API 签名零变化（导出面 apidiff 干净）；ordering 契约测试全过（钩子先于资源、资源 LIFO、双预算隔离、迟到任务、重入、Late=true、错误/panic 面），三个测试文件从「戳内部」重写为等价公开流。行为注记：晚到钩子由「跳过+ERROR」改为「相位已过尽快执行、绝不静默丢」。依赖 core 地板随迁 v0.20.0、pkg 地板随迁 v0.63.0。关联 PR：bootstrap#324。

同 train：嵌套 nacos/v0.3.27（newNNSClient 缝迁 nnsnacos.New——nns v0.12.0 消费方迁移，#325）、obs/v0.2.28（pkg 地板连带）。

关联问题单：bootstrap#324。

## [obs/v0.2.27] — 2026-11-29

- chore(test): 测试断言换 stdlib——摘除对 cloudwego/hertz 的 test-only 依赖（#312）——应用引导仓为一个 assert 助手背整套 HTTP 框架模块图（#37 重依赖纪律测试版）；go.mod 零 cloudwego，嵌套 nacos/obs go.sum 随模块图重 tidy。嵌套 nacos v0.3.26 含 nns v0.11.0 Close(ctx) 消费方迁移（接口/关停钩子/测试 fake，关停 error 上抛 lifecycle 不再吞）。同 train obs v0.2.27（地板连带）。

关联问题单：bootstrap#312。

## [nacos/v0.3.26] — 2026-11-29

- chore(test): 测试断言换 stdlib——摘除对 cloudwego/hertz 的 test-only 依赖（#312）——应用引导仓为一个 assert 助手背整套 HTTP 框架模块图（#37 重依赖纪律测试版）；go.mod 零 cloudwego，嵌套 nacos/obs go.sum 随模块图重 tidy。嵌套 nacos v0.3.26 含 nns v0.11.0 Close(ctx) 消费方迁移（接口/关停钩子/测试 fake，关停 error 上抛 lifecycle 不再吞）。同 train obs v0.2.27（地板连带）。

关联问题单：bootstrap#312。

## [v0.7.16] — 2026-11-29

- chore(test): 测试断言换 stdlib——摘除对 cloudwego/hertz 的 test-only 依赖（#312）——应用引导仓为一个 assert 助手背整套 HTTP 框架模块图（#37 重依赖纪律测试版）；go.mod 零 cloudwego，嵌套 nacos/obs go.sum 随模块图重 tidy。嵌套 nacos v0.3.26 含 nns v0.11.0 Close(ctx) 消费方迁移（接口/关停钩子/测试 fake，关停 error 上抛 lifecycle 不再吞）。同 train obs v0.2.27（地板连带）。

关联问题单：bootstrap#312。

## [v0.7.15] — 2026-11-23

- build: 依赖地板对齐（矩阵地板波次）——新地板：github.com/oekit/concurrency v0.40.0 github.com/oekit/core v0.18.0 github.com/oekit/logx v0.12.1 github.com/oekit/pkg v0.60.0 。零行为变化；已发布产物的 go.mod 地板此前滞后于矩阵登记版本，本版把新地板焊进已发布产物。

## [v0.7.14] — 2026-11-18

- panic 收编骨架 5 处迁 pkg/errors.RecoverTo 单源 defer 出口(#182 收尾);healthz DegradedError 收敛 pkg/errors.Degraded 单源(pkg v0.53.0);obs TracingComponent.Init 空/非空 Endpoint 两分支合并去重(#271)

关联问题单：bootstrap#271。

## [v0.7.13] — 2026-11-16

- refactor: fmt.Errorf → oekit/pkg/errors 三形态对位替换（#520 替换波）+ 依赖地板抬至最新已发布

## [nacos/v0.3.25] — 2026-11-15

- 排空预算独立（#253）：app-lifecycle:drain 注册 timeout 0→-1，排空预算只归 SetDrainTimeout 管辖，不再被 WithShutdownTimeout(10s) 封顶，Shutdown ctx 仍传播为中止信号
- healthz 超时竞态（#254）：结果与 deadline 同时就绪时先非阻塞排空结果通道再记 timeout，已完成的 check 不再被随机选中的 deadline 丢弃
- NNS 服务名回填与建连前校验（#255）：NNSComponent 实现 ServiceNameAware 空值回填；Addr 已配而 nacos.service_name 为空时 Required 返回 ErrServiceNameEmpty、软依赖 Warn 跳过（改动在嵌套 nacos 模块，随 train 同发）
- AddOnce panic 口径（#256）：与 AddTicker 同款内层 recover 单源 runTaskPanicContained，panic 日志带 task= 名，不再直落 async 全局 handler

关联问题单：bootstrap#253、bootstrap#254、bootstrap#255、bootstrap#256。

## [v0.7.12] — 2026-11-15

- 排空预算独立（#253）：app-lifecycle:drain 注册 timeout 0→-1，排空预算只归 SetDrainTimeout 管辖，不再被 WithShutdownTimeout(10s) 封顶，Shutdown ctx 仍传播为中止信号
- healthz 超时竞态（#254）：结果与 deadline 同时就绪时先非阻塞排空结果通道再记 timeout，已完成的 check 不再被随机选中的 deadline 丢弃
- NNS 服务名回填与建连前校验（#255）：NNSComponent 实现 ServiceNameAware 空值回填；Addr 已配而 nacos.service_name 为空时 Required 返回 ErrServiceNameEmpty、软依赖 Warn 跳过（改动在嵌套 nacos 模块，随 train 同发）
- AddOnce panic 口径（#256）：与 AddTicker 同款内层 recover 单源 runTaskPanicContained，panic 日志带 task= 名，不再直落 async 全局 handler

关联问题单：bootstrap#253、bootstrap#254、bootstrap#255、bootstrap#256。

## [v0.7.11] — 2026-11-13

- 关停/healthz 批：doc.go/README lifecycle 引用修正（#184）、WithReadyFatal godoc 与实现对齐（#185）、关停期注册语义统一（#186）、ResetForTest 内收（#187）、logx.ErrKey 收口（#188）、Run 裸 panic 修复（#201）、ReadyFatal 组件字段逃生（#202）、零值语义（#203）、告警语义（#205）、配置面收口（#206）、WorkerManager.Wait 永不返回（#210）、NNS 测试相位轮询（#220）

关联问题单：bootstrap#184、bootstrap#185、bootstrap#186、bootstrap#187、bootstrap#188、bootstrap#201、bootstrap#202、bootstrap#203、bootstrap#205、bootstrap#206、bootstrap#210、bootstrap#220。

## [v0.7.10] — 2026-11-13

- fix(lifecycle): 恢复 GoBackground void 签名满足 lifecycle.App 接口——v0.7.9 的 #186 签名回归导致 kitex/hertz RunServer 编译断裂；error 语义保留为新增 TryGoBackground（nacos 延迟注册与测试迁移）。

## [v0.7.9] — 2026-11-13

- 5 单修复：beforeServe panic 隔离（#201）、ReadyFatalOverride 三态（#202）、WithReadyTimeout(0) 归一（#203）、drain 超时告警 running 计数（#205）、WithShutdownTimeout(0) 归一（#206）；地板对齐 pkg v0.47.0/core v0.15.1。

## [obs/v0.2.26] — 2026-11-12

- Go 1.26 现代化：healthz.go sort.Slice→slices.SortFunc、计数循环→range N；全模块依赖地板对齐 concurrency v0.34.1。纯等价重构+地板追平，行为零变更。

## [nacos/v0.3.24] — 2026-11-12

- Go 1.26 现代化：healthz.go sort.Slice→slices.SortFunc、计数循环→range N；全模块依赖地板对齐 concurrency v0.34.1。纯等价重构+地板追平，行为零变更。

## [v0.7.8] — 2026-11-12

- Go 1.26 现代化：healthz.go sort.Slice→slices.SortFunc、计数循环→range N；全模块依赖地板对齐 concurrency v0.34.1。纯等价重构+地板追平，行为零变更。

## [obs/v0.2.25] — 2026-11-12

- 全仓 issue 清零（#177-#183）：drainClosers 收敛 closer 执行引擎（#177）、runCloserWithBudget 与 core/lifecycle 对齐性钉住（#178）、waitWithTimeout 单源「wg.Wait 带超时放弃」（#179）、nacos Init 拆函数拆文件（#180）、mergeTeardownErrs 收敛关停错误并入（#181）、panic→error 四出口收编 pkg/errors.Recovered（#182）、WorkerManager.Wait 并发注册竞态修复（#183）；Go 地板 1.26.0 + pkg v0.45.0/logx v0.10.0/metrics v0.3.0/registry v0.5.15/registry/nacos v0.1.14/registry/nacosimpl v0.2.0 地板对齐

关联问题单：bootstrap#177、bootstrap#178、bootstrap#179、bootstrap#180、bootstrap#181、bootstrap#182、bootstrap#183。

## [nacos/v0.3.23] — 2026-11-12

- 全仓 issue 清零（#177-#183）：drainClosers 收敛 closer 执行引擎（#177）、runCloserWithBudget 与 core/lifecycle 对齐性钉住（#178）、waitWithTimeout 单源「wg.Wait 带超时放弃」（#179）、nacos Init 拆函数拆文件（#180）、mergeTeardownErrs 收敛关停错误并入（#181）、panic→error 四出口收编 pkg/errors.Recovered（#182）、WorkerManager.Wait 并发注册竞态修复（#183）；Go 地板 1.26.0 + pkg v0.45.0/logx v0.10.0/metrics v0.3.0/registry v0.5.15/registry/nacos v0.1.14/registry/nacosimpl v0.2.0 地板对齐

关联问题单：bootstrap#177、bootstrap#178、bootstrap#179、bootstrap#180、bootstrap#181、bootstrap#182、bootstrap#183。

## [v0.7.7] — 2026-11-12

- 全仓 issue 清零（#177-#183）：drainClosers 收敛 closer 执行引擎（#177）、runCloserWithBudget 与 core/lifecycle 对齐性钉住（#178）、waitWithTimeout 单源「wg.Wait 带超时放弃」（#179）、nacos Init 拆函数拆文件（#180）、mergeTeardownErrs 收敛关停错误并入（#181）、panic→error 四出口收编 pkg/errors.Recovered（#182）、WorkerManager.Wait 并发注册竞态修复（#183）；Go 地板 1.26.0 + pkg v0.45.0/logx v0.10.0/metrics v0.3.0/registry v0.5.15/registry/nacos v0.1.14/registry/nacosimpl v0.2.0 地板对齐

关联问题单：bootstrap#177、bootstrap#178、bootstrap#179、bootstrap#180、bootstrap#181、bootstrap#182、bootstrap#183。

## [v0.7.6] — 2026-11-11

- - fix: WithShutdownHook 关闭钩子改为前置窗口——drain 之后、AddResource 资源关闭之前执行（flush/WAL 摘要/许可证类钩子的依赖资源仍在位），不再静默排到 app-lifecycle:wait 之后；ShutdownHookComponent 新增 Late 字段显式选择旧晚窗位置（#168）
- - fix: 启动失败回滚（组件 Init 失败 / beforeServe 失败）的回滚期关停错误并入 Run 返回值（"; rollback: " 附加，errors.Join 保持 errors.Is 可分流），不再只进日志（#169）

## [v0.7.5] — 2026-11-11

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.7.4] — 2026-11-10

- - build: 依赖地板对齐（第二轮发版后 floor sync，无代码变更）

## [obs/v0.2.24] — 2026-11-10

- - build: 嵌套自依赖对齐——bootstrap v0.7.3（floor sync，无代码变更）

## [nacos/v0.3.22] — 2026-11-10

- - build: 嵌套自依赖对齐——bootstrap v0.7.3（floor sync，无代码变更）

## [obs/v0.2.23] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [nacos/v0.3.21] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.7.3] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.7.2] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.7.1] — 2026-11-10

- - fix: Run 关停后 userFn 晚到错误改为带界等待补收（2s grace），不再静默丢弃；界外如实声明（#141）

关联问题单：bootstrap#141。

## [v0.7.0] — 2026-11-09

- fix(app): closer panic 隔离——坏 Close 不再中断逆序停机链（#132）
- fix(bootstrapper): AddComponent 就地回填 ServiceNameAware（#131）
- feat(app): App.Fail 显式失败出口——ReadyFatal/Required 注册失败真正中止 Run（#133）
- fix(app): SetWaitTimeout(0)/AddResourceTimeout 与 shutdown 预算解耦（#134 #135）
- feat(nacos): Register 取消 best-effort 反注册 + PhaseAbandoned 阶段（#136）

关联问题单：bootstrap#131、bootstrap#132、bootstrap#133、bootstrap#134、bootstrap#135、bootstrap#136。

## [nacos/v0.3.20] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [obs/v0.2.22] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [v0.6.16] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [obs/v0.2.21] — 2026-11-07

- build: 父模块地板对齐（嵌套 go.mod 的父仓 require 跟随最新，audit 门禁项）

## [nacos/v0.3.19] — 2026-11-07

- build: 父模块地板对齐（嵌套 go.mod 的父仓 require 跟随最新，audit 门禁项）

## [obs/v0.2.20] — 2026-11-07

- fix(worker): AddTicker 改完成驱动节拍 + CloseTimeout——慢任务不再背靠背补跑，Close 可超时放弃等待（#98）
- fix(worker): AddTicker 入口校验 interval>0（ErrInvalidInterval）——零/负值不再使周期任务 panic 后静默死亡（#101）
- fix(worker): AddTicker/AddOnce 在 Close 后返回错误（ErrManagerClosed）——静默吞注册关闭（#103）
- fix(app): closeAll 改「锁内拷贝、锁外执行」——closer 内回调 AddResource/SetWaitTimeout 不再死锁（#102）
- fix(app): close 阶段收敛循环——关停竞态窗口注册的 closer 也被执行，closeAll 期间 AddResource 反注册不再漏调（#99）
- fix(app): GoBackground 的 wg.Add 与 shutdown 期 wg.Wait 同锁全序化——WaitGroup 规则违例窗口关闭（#104）
- feat(app): AddResourceTimeout——逐资源关停预算（预算隔离 + 父 ctx 取消传播），Manager 用户不再手写适配层（#75）
- test(nacos): NNSComponent.ReadyTimeout 字段优先级回归——组件字段压过进程级全局（#100）
- feat(healthz): Degraded(err) 三态语义对齐 hertz/health——软依赖降级不触发 503、Result.Degraded 字段；与 hertz/health 的规范与差异文档化（oekit#140）
- fix(nacos): Required=true 注册失败 RequestShutdown——强依赖 fail-fast 贯穿注册面（nns#77）
- fix(obs): 空 Endpoint 也装本地 provider+全局传播器——obs.WithTracing 与直接 tracing.Init 语义对齐（tracing#60）

关联问题单：bootstrap#75、bootstrap#98、bootstrap#99、bootstrap#100、bootstrap#101、bootstrap#102、bootstrap#103、bootstrap#104。

## [nacos/v0.3.18] — 2026-11-07

- fix(worker): AddTicker 改完成驱动节拍 + CloseTimeout——慢任务不再背靠背补跑，Close 可超时放弃等待（#98）
- fix(worker): AddTicker 入口校验 interval>0（ErrInvalidInterval）——零/负值不再使周期任务 panic 后静默死亡（#101）
- fix(worker): AddTicker/AddOnce 在 Close 后返回错误（ErrManagerClosed）——静默吞注册关闭（#103）
- fix(app): closeAll 改「锁内拷贝、锁外执行」——closer 内回调 AddResource/SetWaitTimeout 不再死锁（#102）
- fix(app): close 阶段收敛循环——关停竞态窗口注册的 closer 也被执行，closeAll 期间 AddResource 反注册不再漏调（#99）
- fix(app): GoBackground 的 wg.Add 与 shutdown 期 wg.Wait 同锁全序化——WaitGroup 规则违例窗口关闭（#104）
- feat(app): AddResourceTimeout——逐资源关停预算（预算隔离 + 父 ctx 取消传播），Manager 用户不再手写适配层（#75）
- test(nacos): NNSComponent.ReadyTimeout 字段优先级回归——组件字段压过进程级全局（#100）
- feat(healthz): Degraded(err) 三态语义对齐 hertz/health——软依赖降级不触发 503、Result.Degraded 字段；与 hertz/health 的规范与差异文档化（oekit#140）
- fix(nacos): Required=true 注册失败 RequestShutdown——强依赖 fail-fast 贯穿注册面（nns#77）
- fix(obs): 空 Endpoint 也装本地 provider+全局传播器——obs.WithTracing 与直接 tracing.Init 语义对齐（tracing#60）

关联问题单：bootstrap#75、bootstrap#98、bootstrap#99、bootstrap#100、bootstrap#101、bootstrap#102、bootstrap#103、bootstrap#104。

## [v0.6.15] — 2026-11-07

- **BREAKING** fix(app): 关停错误上抛——资源关闭失败时退出码不再为 0（[#80](https://github.com/oekit/bootstrap/issues/80)）——`closeAll` 对 closer 错误只 `logger.Error` 后继续，错误进不了 lifecycle.Manager 的 shutdownErrs；`Run` 只返回 runErr——资源关闭失败（DB flush 未落盘、连接未优雅断开）时**进程退出码仍为 0**，滚动发版门禁 / K8s preStop 对账把「带着未落盘数据退出」判成成功，数据丢失在部署链路上不可见。修法：closeAll 聚合错误（带资源名，errors.Is 可辨）→ app-lifecycle:close job 返回→ shutdownErrs → Run 末尾上抛（runErr 优先，关停错误 join 附加）。**升级可见**：依赖『rr==nil 即干净关停」的消费方（如欠面把 AddResource 错误当告警的场景）退出码会变——这正是本修复的目的；需旧行为请在 closer 内部自行容错（原记于未发布的 v0.6.10 段，实随 v0.6.15 发出）
- docs(nacos): `WithReadyTimeout` 作用域按实现修正为进程级全局（[#76](https://github.com/oekit/bootstrap/issues/76)）——doc 曾宣称「须在 WithNNS 之前应用、仅作用于同一 Bootstrapper」，实现是包级 atomic（顺序无关、后写覆盖先写），同文件两处注释互相矛盾。按真实行为修正（进程全局、任何 Bootstrapper 的 NNS 组件 Init 时读取）；多 Bootstrapper 场景需 per-作用域时用组件字段 NNSComponent.ReadyTimeout。行为零改变，只修文档（与 #74 的 WithReadyFatal 全局选项同一款式）

- fix(worker): AddTicker 改完成驱动节拍 + CloseTimeout——慢任务不再背靠背补跑，Close 可超时放弃等待（#98）
- fix(worker): AddTicker 入口校验 interval>0（ErrInvalidInterval）——零/负值不再使周期任务 panic 后静默死亡（#101）
- fix(worker): AddTicker/AddOnce 在 Close 后返回错误（ErrManagerClosed）——静默吞注册关闭（#103）
- fix(app): closeAll 改「锁内拷贝、锁外执行」——closer 内回调 AddResource/SetWaitTimeout 不再死锁（#102）
- fix(app): close 阶段收敛循环——关停竞态窗口注册的 closer 也被执行，closeAll 期间 AddResource 反注册不再漏调（#99）
- fix(app): GoBackground 的 wg.Add 与 shutdown 期 wg.Wait 同锁全序化——WaitGroup 规则违例窗口关闭（#104）
- feat(app): AddResourceTimeout——逐资源关停预算（预算隔离 + 父 ctx 取消传播），Manager 用户不再手写适配层（#75）
- test(nacos): NNSComponent.ReadyTimeout 字段优先级回归——组件字段压过进程级全局（#100）
- feat(healthz): Degraded(err) 三态语义对齐 hertz/health——软依赖降级不触发 503、Result.Degraded 字段；与 hertz/health 的规范与差异文档化（oekit#140）
- fix(nacos): Required=true 注册失败 RequestShutdown——强依赖 fail-fast 贯穿注册面（nns#77）
- fix(obs): 空 Endpoint 也装本地 provider+全局传播器——obs.WithTracing 与直接 tracing.Init 语义对齐（tracing#60）

关联问题单：bootstrap#75、bootstrap#76、bootstrap#80、bootstrap#98、bootstrap#99、bootstrap#100、bootstrap#101、bootstrap#102、bootstrap#103、bootstrap#104。

## [obs/v0.2.19] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·终圈）

## [nacos/v0.3.17] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·终圈）

## [v0.6.14] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·终圈）

## [obs/v0.2.18] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·收敛圈）

## [nacos/v0.3.16] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·收敛圈）

## [v0.6.13] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置·收敛圈）

## [obs/v0.2.17] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置）

## [nacos/v0.3.15] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置）

## [v0.6.12] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置）

## [v0.6.11] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置）

## [obs/v0.2.16] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacos/v0.3.14] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [obs/v0.2.15] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [nacos/v0.3.13] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.6.9] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [obs/v0.2.14] — 2026-11-03

- build: 把父仓 bootstrap v0.6.8 与 logx v0.8.2、registry v0.5.3、registry/nacos v0.1.3、registry/nacosimpl v0.1.4 的地板带进已发布产物（bootstrap/nacos、bootstrap/obs 原快照嵌的是更旧的父仓与跨仓地板，消费方拿不到最新内容）（bootstrap#70）

关联问题单：bootstrap#70。

## [nacos/v0.3.10] — 2026-11-03

- build: 把父仓 bootstrap v0.6.8 与 logx v0.8.2、registry v0.5.3、registry/nacos v0.1.3、registry/nacosimpl v0.1.4 的地板带进已发布产物（bootstrap/nacos、bootstrap/obs 原快照嵌的是更旧的父仓与跨仓地板，消费方拿不到最新内容）（bootstrap#70）

关联问题单：bootstrap#70。

## [obs/v0.2.13] — 2026-11-02

- 抬嵌套模块地板 github.com/oekit/registry/nacosimpl v0.1.0 → v0.1.1（oekit/oekit#104）

## [nacos/v0.3.9] — 2026-11-02

- 抬嵌套模块地板 github.com/oekit/registry/nacosimpl v0.1.0 → v0.1.1（oekit/oekit#104）

## [v0.6.8] — 2026-11-02

- 抬嵌套模块地板 github.com/oekit/registry/nacosimpl v0.1.0 → v0.1.1（oekit/oekit#104）

## [obs/v0.2.12] — 2026-11-01

- build: 矩阵内依赖地板 `nns` v0.5.4 → v0.5.5（嵌套模块 nacos 跟随；本版不含 API 变更）

## [nacos/v0.3.8] — 2026-11-01

- build: 矩阵内依赖地板 `nns` v0.5.4 → v0.5.5（嵌套模块 nacos 跟随；本版不含 API 变更）

## [v0.6.7] — 2026-11-01

- build: 矩阵内依赖地板 `nns` v0.5.4 → v0.5.5（嵌套模块 nacos 跟随；本版不含 API 变更）

## [obs/v0.2.11] — 2026-10-30

- build: 矩阵内依赖地板 `tracing` v0.3.1 → v0.3.2（嵌套模块 obs 跟随；本版不含 API 变更）

## [v0.6.6] — 2026-10-30

- build: 矩阵内依赖地板 `tracing` v0.3.1 → v0.3.2（嵌套模块 obs 跟随；本版不含 API 变更）

## [nacos/v0.3.7] — 2026-10-24

- build: 父模块依赖地板 v0.6.4 → v0.6.5（跟随 bootstrap v0.6.5；父模块地板不得落后最新 tag）

## [obs/v0.2.10] — 2026-10-24

- build: 父模块依赖地板 v0.6.4 → v0.6.5（跟随 bootstrap v0.6.5；父模块地板不得落后最新 tag）

## [nacos/v0.3.6] — 2026-10-24

- feat(nacos): 就绪门漏接的可观测性——看门狗超时打 ERROR 点明「服务不会注册到注册中心」（WithReadyTimeout 可调）+ NNSComponent.RegistrationState() 暴露注册阶段（#33）

## [v0.6.5] — 2026-10-24

- feat(nacos): 就绪门漏接的可观测性——看门狗超时打 ERROR 点明「服务不会注册到注册中心」（WithReadyTimeout 可调）+ NNSComponent.RegistrationState() 暴露注册阶段（#33）

## [nacos/v0.3.5] — 2026-10-20

- build: 父模块依赖地板 v0.6.3 → v0.6.4（跟随 bootstrap v0.6.4；父模块地板不得落后最新 tag）

## [obs/v0.2.9] — 2026-10-20

- build: 父模块依赖地板 v0.6.3 → v0.6.4（跟随 bootstrap v0.6.4；父模块地板不得落后最新 tag）

## [nacos/v0.3.4] — 2026-10-20

- Go 最低版本地板 1.25.0 → 1.24.0（#33）：12 个 indirect pin 同步降级到 nns/registry 已在用的 ≤1.24 组合（otel v1.41.0、grpc v1.80.0、client_golang v1.23.2、x/crypto v0.48.0 等）；实测 tidy 保持 1.24.0（未被依赖顶回），真实 go1.24.0 工具链下 build+vet+test 全绿

## [v0.6.4] — 2026-10-20

- Go 最低版本地板 1.25.0 → 1.24.0（#33）：12 个 indirect pin 同步降级到 nns/registry 已在用的 ≤1.24 组合（otel v1.41.0、grpc v1.80.0、client_golang v1.23.2、x/crypto v0.48.0 等）；实测 tidy 保持 1.24.0（未被依赖顶回），真实 go1.24.0 工具链下 build+vet+test 全绿

## [obs/v0.2.8] — 2026-10-19

- build: 跟随 bootstrap v0.6.3 发版（父模块地板 v0.6.2 → v0.6.3）

## [nacos/v0.3.3] — 2026-10-19

- build: 跟随 bootstrap v0.6.3 发版（父模块地板 v0.6.2 → v0.6.3）

## [v0.6.3] — 2026-10-19

- build: 矩阵内依赖地板对齐（align_floors 不动点）：concurrency v0.5.4 → v0.17.0、logx v0.6.0 → v0.7.0

## [v0.6.2] — 2026-10-18

- docs(healthz): 包文档示例签名修正——Handle(ctx) 传参 + c.Data 直写（[#4](https://github.com/oekit/bootstrap/issues/4)：RequestContext 恰好实现 context.Context 传 c 能编译但超时语义错；c.JSON 会双重编码 body）

## [v0.6.1] — 2026-10-18

- fix(deps): logx 地板 v0.5.0 → v0.6.0（零代码改动）；嵌套 nacos/obs 同步

## [nacos/v0.3.2] — 2026-10-18

- chore(deps): 父模块地板 bootstrap v0.6.1 → v0.6.2（audit 嵌套地板门禁首发抓漏，matrix-tools#6）

## [obs/v0.2.7] — 2026-10-18

- chore(deps): 父模块地板 bootstrap v0.6.1 → v0.6.2（audit 嵌套地板门禁首发抓漏，matrix-tools#6）

## [nacos/v0.3.1] — 2026-10-18

- chore(deps): 全部 oekit 依赖地板对齐最新

## [obs/v0.2.6] — 2026-10-18

- chore(deps): 全部 oekit 依赖地板对齐最新

## [nacos/v0.3.0] — 2026-10-17

- **feat!**：`WithNNS` 注册延迟到 `App.Ready()` 之后——修复「注册先于 server 监听、反注册后于 server 关闭」双序错误，关停序 nns-deregister → server.Shutdown 对齐 kratos Stop

## [v0.6.0] — 2026-10-17

### Added
- `App.Ready()` / `App.ReadyChan()` / `App.IsReady()` 就绪门：配合 bootstrap/nacos v0.3.0 延迟注册，
  服务须在 server 就绪后调用 `app.Ready()` 才会进入注册中心（推荐经 hertz/kitex `RunServer`
  的 `WithOnReady` 触发）。幂等、并发安全

## [v0.5.4] — 2026-10-17

- **feat(bootstrapper)**：`WithBeforeServe(fn func() error)`——组件初始化后、
  userFn 前的启动钩子（失败中止启动）。覆盖零断点重启的 listener fd 收养 /
  pid 文件交接等「必须在引擎 serve 之前」的场景
  （[#3](https://github.com/oekit/bootstrap/issues/3)）

## [obs/v0.2.5] — 2026-10-17

- bootstrap v0.5.3 地板跟随

## [nacos/v0.2.5] — 2026-10-17

- bootstrap v0.5.3、nns v0.3.5 地板跟随

## [obs/v0.2.4] — 2026-10-17

- concurrency 地板 v0.5.4

## [nacos/v0.2.4] — 2026-10-17

- concurrency 地板 v0.5.4

## [v0.5.3] — 2026-10-17

- concurrency 地板 v0.5.2 → v0.5.4；嵌套 nacos/obs 同步

## [obs/v0.2.3] — 2026-10-17

- fix(deps): core 转直接依赖（obs.go 迁移 core/lifecycle 后的 tidy 归位，CI tidy 门禁）；bootstrap 地板 v0.5.2

## [nacos/v0.2.3] — 2026-10-17

- fix(deps): bootstrap 地板 v0.5.1 → v0.5.2（lifecycle 迁移版）

## [nacos/v0.2.2] — 2026-10-17

- fix(lifecycle): nns.go 迁移 logx/shutdown → core/lifecycle

## [v0.5.2] — 2026-10-17

- fix(lifecycle): 迁移 logx/shutdown（v0.5.0 起废弃）→ core/lifecycle.Manager——类型别名等价，仅 import 与构造符号替换；嵌套 nacos/obs 同步迁移；修复 CI staticcheck SA1019；go.mod 新增 core 直接依赖

## [obs/v0.2.1] — 2026-10-17

- fix(deps): 嵌套模块地板全量对齐最新——bootstrap v0.5.1、logx v0.5.0、metrics v0.1.6、tracing v0.2.1；go 维持 1.26.0（tracing/OTel 生态传导）

## [nacos/v0.2.1] — 2026-10-17

- fix(deps): 嵌套模块地板全量对齐最新——bootstrap v0.5.1、core v0.6.0、logx v0.5.0、nns v0.3.4、registry v0.3.1；go 维持 1.25.0（nacos-sdk 图要求）

## [v0.5.1] — 2026-10-17

- fix(deps): 内部依赖地板 concurrency v0.1.5 → v0.5.2、logx v0.1.9 → v0.5.0；go 最低版本降至 1.24.0（自然落点）

## [v0.5.0] — 2026-10-17

仓库结构重置后的首个版本（历史与旧版本号 v0.1.0–v0.4.2 已清空重做，从 v0.5.0 起算）。

### 目录结构

```
github.com/oekit/bootstrap                # package bootstrap（模块根）
├── healthz/                              # package healthz — 健康检查
├── nacos/                                # 嵌套 module github.com/oekit/bootstrap/nacos
└── obs/                                  # 嵌套 module github.com/oekit/bootstrap/obs
```

- **核心包提升到模块根**：import 从 `github.com/oekit/bootstrap/bootstrap`
  改为 `github.com/oekit/bootstrap`（包名仍为 `bootstrap`）
- **healthz 路径同步**：`github.com/oekit/bootstrap/bootstrap/healthz`
  → `github.com/oekit/bootstrap/healthz`
- 嵌套 module `nacos` / `obs` 依赖改为 `require github.com/oekit/bootstrap v0.5.0`
  + `replace => ../`（仓内联编；对外发布忽略 replace）

### 能力面（结构重置保留）

- `bootstrap.New(opts...)` / `Run(userFn)` — 应用骨架（App ctx + AddResource + GoBackground）
- `NewApp(mgr)` — attach 模式（不接管信号/server，与宿主协作）（#1）
- `ServiceNameAware` / `AddComponent` — 组件动态注入
- `healthz` — 多 check 并发探测、总超时、panic 隔离
- `nacos.WithNNS` / `obs.WithMetrics` — 嵌套 module 函数选项

### 迁移（从旧路径）

| 旧 | 新 |
|---|---|
| `github.com/oekit/bootstrap/bootstrap` | `github.com/oekit/bootstrap` |
| `github.com/oekit/bootstrap/bootstrap/healthz` | `github.com/oekit/bootstrap/healthz` |
