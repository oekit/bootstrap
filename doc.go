// Package bootstrap 提供 oekit 微服务的启动编排——纯编排壳，零重依赖。
//
// 职责：App 生命周期（ctx/资源注册/后台任务）、组件化 Bootstrapper、
// 信号监听与优雅关闭、WorkerManager。
//
// # 组件化接入
//
// 重量级能力以嵌套 module 形式提供，经 BootstrapperOption 函数注入：
//
//	import (
//	    "github.com/oekit/bootstrap"
//	    "github.com/oekit/bootstrap/nacos" // Nacos/NNS 注册（按需）
//	    "github.com/oekit/bootstrap/obs"   // Prometheus/OTel（按需）
//	)
//
//	b, _ := bootstrap.New(
//	    bootstrap.WithServiceName("my-service"),
//	    nacos.WithNNS(cfg.Nacos, cfg.Port, cfg.DepServices),
//	    obs.WithMetrics(),
//	    obs.WithTracing(tracing.Config{Endpoint: "otel:4317"}),
//	)
//	_ = b.Run(userFn)
//
// 第三方集成实现 Component 接口后经 WithComponent 注入即可。
//
// # 多 Server 场景
//
// 启动多个 server，通过 AddResource 注册关闭函数（逆序执行）：
//
//	app.AddResource("hertz", func(ctx context.Context) error { return h.Shutdown(ctx) })
//
// # BeforeServe（引擎启动前）
//
// WithBeforeServe(fn) 在组件初始化后、userFn 之前执行；失败中止启动。
// 用于 listener fd 收养、pid 交接等「必须在 serve 前」的动作。bootstrap
// 不接管 listener——自备时用 server.WithListener(ln) 即可。
//
// # attach 模式（NewApp）
//
// bootstrap.NewApp(mgr *lifecycle.Manager)（github.com/oekit/core/lifecycle）
// 是 **attach 模式**入口：只把生命周期编排（cancel/drain/wait 编排 job）挂到
// 调用方的
// lifecycle.Manager 上，**不接管信号与
// server**——不调用 signal.Notify、不调用 h.Spin，SIGINT/SIGTERM 与服务
// 启停由宿主负责。适合宿主已有 Spin/OnShutdown 生命周期（如 hertz），
// 只想补上「ctx 取消 + 资源关闭 + 后台任务 drain」的场景：
//
//	teardown := lifecycle.New(30 * time.Second)
//	app := bootstrap.NewApp(teardown)
//	app.GoBackground("outbox", outbox.Run)
//	app.AddResource("redis", func(ctx context.Context) error { return rdb.Close() })
//	h.OnShutdown = append(h.OnShutdown, func(ctx context.Context) {
//	    teardown.Shutdown(ctx)
//	})
//	h.Spin()
//
// 关停窗口语义（治理审计 2026-11-28 §三-D4：资源表已并入 lifecycle.Manager，
// 顺序由 Manager 的阶段结构保证，不再靠注册时序的文档约定）：NewApp 向 mgr
// 注册 app-lifecycle:{cancel,drain,wait} 编排 job（cancel/drain 落
// PhaseDefault 普通任务窗、wait 落 PhaseWait 后台排空窗）；应用自身的资源
// 与钩子不经编排 job，以阶段任务入队——AddPreCloseHook 落 PhasePreClose
// 钩子窗、AddResource/AddResourceTimeout 落 PhaseClose 资源关闭窗（注册
// 逆序释放）、GoBackground 的 goroutine 在 PhaseWait 窗被等待退出。Manager
// 按 Phase 序执行：Default → PreClose → Close → Wait → Final，完整关停序为：
//
//	cancel/drain 等普通任务 → 前置钩子 → 资源逆序关闭 → 后台排空 → 收尾窗
//
// caller 自己 mgr.Add 的任务落 PhaseDefault 普通任务窗：NewApp 之前 Add 的
// 排在 cancel 之前，之后 Add 的排在 drain 之后、前置钩子之前。需要更晚窗口
// （资源关闭中/全部关闭之后）的任务显式用 mgr.AddInPhase（Lifecycle 的
// PhaseClose/PhaseWait/PhaseFinal），ShutdownHookComponent 的 Late=true 即
// 落 PhaseFinal。
//
// 生命周期: Stable
package bootstrap
