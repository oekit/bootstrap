# Changelog — oekit/bootstrap

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。


## [Unreleased]

- docs: **attach 模式**文档化（[#1](https://github.com/oekit/bootstrap/issues/1)）——
  `bootstrap.NewApp(mgr *shutdown.Manager)` 只做生命周期编排、不接管信号与
  server（不调用 signal.Notify / h.Spin），与宿主 `h.Spin()` + `OnShutdown`
  协作的示例套路；补全四阶段 `app-lifecycle:{cancel,drain,close,wait}` 相对
  调用方 `mgr.Add` 的顺序语义（注册顺序 = 执行顺序，NewApp 之前/之后 Add
  分别排在四阶段前/后；AddResource 在 close 阶段逆序，GoBackground 在 wait
  阶段被等待）。见 README「attach 模式」、doc.go 与 NewApp godoc

## [v0.4.2] — 2026-10-16

- docs: 修正健康检查示例幽灵 API——`healthz.RegisterHealthRoutes`/`healthz.WithHealthCheck`
  自拆分起从未在本仓存在（RegisterHealthRoutes 是 [hertz](https://github.com/oekit/hertz)
  health 子包的 API）；示例改为真实用法 `RegisterCheck` + `Handle`

## [v0.4.0] — 2026-10-15

- **breaking**：删除兼容入口 `Run(Config, fn)` 与 `Config`——统一 `New(opts...).Run(userFn)`
- `logger` 变量迁至 bootstrapper.go（bootstrap.go 删除）
## [v0.3.0] — 2026-10-15

- **breaking**：NNS/Nacos、Prometheus/OTel 组件迁至嵌套 module
  [bootstrap/nacos](https://github.com/oekit/bootstrap/nacos)（nacos/v0.1.0）与
  [bootstrap/obs](https://github.com/oekit/bootstrap/obs)（obs/v0.1.0）；
  根包以 `bootstrap.New` + `nacos.WithNNS(...)` / `obs.WithMetrics()` 函数选项注入
- 根包 go.mod require 由 60+ 模块（nacos-sdk/阿里云 SDK/prometheus/otel/zap）缩至 3 条
- 新增 `ServiceNameAware` 接口（serviceName 统一回填）与 `AddComponent` 动态注入
- `Run` 兼容入口的 Config 收敛为 ServiceName/ShutdownTimeout

## [v0.2.4] — 2026-10-15

- v0.2.4

## [v0.2.3] — 2026-10-15

- v0.2.3

## [v0.2.2] — 2026-10-15

- v0.2.2

## [v0.2.1] — 2026-10-15

- v0.2.1

## [v0.2.0] — 2026-10-15

- v0.2.0

## [v0.1.0] — 2026-10-15

- v0.1.0
