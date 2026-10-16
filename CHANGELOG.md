# Changelog — oekit/bootstrap

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。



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
