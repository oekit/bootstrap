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
package bootstrap
