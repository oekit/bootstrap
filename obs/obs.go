// Package obs 提供 bootstrap 的可观测性接入组件（独立嵌套 module）。
//
// 以 BootstrapperOption 函数的形式注入 Prometheus 指标（oekit/metrics）
// 与 OpenTelemetry 追踪（oekit/tracing），使根包 github.com/oekit/bootstrap
// 保持零 prometheus/otel 依赖。
//
// # 用法
//
//	b, _ := bootstrap.New(
//	    bootstrap.WithServiceName("my-service"),
//	    obs.WithMetrics(),
//	    obs.WithTracing(tracing.Config{Endpoint: "otel:4317"}),
//	)
//	err := b.Run(userFn)
//
// 生命周期: Experimental
package obs

import (
	"context"

	"github.com/oekit/bootstrap"
	"github.com/oekit/core/lifecycle"
	"github.com/oekit/logx"
	"github.com/oekit/metrics"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/tracing"
)

var logger = logx.Delegating("bootstrap-obs")

// MetricsComponent Prometheus 指标注册组件。
type MetricsComponent struct {
	// ServiceName 用于 Prometheus 指标中的 service 标签。
	// 由 bootstrap.New 在应用完全部选项后经 ServiceNameAware 接口统一回填。
	ServiceName string
}

// Name 返回组件名称。
func (c *MetricsComponent) Name() string { return "metrics" }

// SetServiceName 实现 bootstrap.ServiceNameAware，由 New 统一回填。
func (c *MetricsComponent) SetServiceName(name string) { c.ServiceName = name }

// Init 注册 Prometheus 指标。
func (c *MetricsComponent) Init(_ context.Context, _ *bootstrap.App, _ *lifecycle.Manager) error {
	metrics.Init(c.ServiceName)
	logger.Info("metrics initialized")
	return nil
}

// TracingComponent OpenTelemetry 追踪初始化组件。
type TracingComponent struct {
	Config tracing.Config
}

// Name 返回组件名称。
func (c *TracingComponent) Name() string { return "tracing" }

// SetServiceName 实现 bootstrap.ServiceNameAware，由 New 统一回填（#131 同款）。
//
// tracing v0.4.6 起 ServiceName **必填**（tracing#168：空串会以最后一个
// detector 身份压过 OTEL_RESOURCE_ATTRIBUTES，Init 直接报错）——本组件必须
// 接住 bootstrap.WithServiceName 的回填，否则「只配一次服务名」的宿主应用
// 会在追踪初始化时 fail-loud 而 MetricsComponent 却正常，两组件口径劈叉。
func (c *TracingComponent) SetServiceName(name string) { c.Config.ServiceName = name }

// Init 初始化 OpenTelemetry 追踪，并注册 shutdown 钩子。
//
// 空 Endpoint 的语义与直接调用 tracing.Init 对齐（tracing#60）：不创建
// OTLP 导出器、不发起网络连接，但安装本地 TracerProvider 与全局传播器
// （缺省 B3 + W3C TraceContext + Baggage）。此前空 Endpoint 直接
// return nil——trace 上下文传播器都不安装，跨服务 trace 断链且完全静默。
//
// ⚠️ OpenTracing 互操作项自 tracing v0.7.0 起**不再进入缺省传播组合**
// （上游 propagators/ot 已终版弃用，见 tracing#266）——与 OpenTracing 格式
// 上游对接的服务须显式置 Config.OpenTracing=true 恢复该传播项，否则
// ot-tracer-* 头不再被解析，跨服务 span 关联**静默**断链（无报错）。
func (c *TracingComponent) Init(_ context.Context, _ *bootstrap.App, mgr *lifecycle.Manager) error {
	// 空/非空 Endpoint 共用同一条初始化路径：tracing.Init(c.Config) 对两态
	// 语义一致（#271）——endpoint 的处理在 tracing.Init 内部（空端点复用其
	// 本地 provider 语义，tracing#60），此处只需按是否配置了导出端点打
	// 不同级别的日志：空端点 WARN 点明未启用导出，非空端点 INFO 带上端点。
	provider, err := tracing.Init(c.Config)
	if err != nil {
		return pkgerrors.Wrapf(err, "tracing init")
	}
	// exporter shutdown 显式落 PhaseFinal 收尾窗（全部资源关闭与后台排空
	// 之后——最终 flush 必须看到全部 span 落幕）。资源表并入 Manager 后
	// （治理审计 §三-D4）不再经普通 mgr.Add 依赖注册时序的隐式排位：
	// NewApp 之后的 plain Add 落 PhaseDefault（drain 之后、资源关闭之前），
	// exporter 提前 shutdown 会丢尾部遥测。
	mgr.AddInPhase(lifecycle.PhaseFinal, "tracing", func(ctx context.Context) error {
		return provider.Shutdown(ctx)
	}, 0)
	if c.Config.Endpoint == "" {
		// 复用 tracing.Init 的本地 provider 语义（tracing#60）：装传播器，
		// 不建导出器。留空端点通常是「本地开发/暂无 collector」，传播链
		// 不应随之断掉；打 WARN 点明未启用导出。
		logger.Warn("tracing endpoint empty — installed local provider + propagator only (no OTLP export); " +
			"set Endpoint to enable export")
		return nil
	}
	logger.Info("tracing initialized", "endpoint", c.Config.Endpoint)
	return nil
}

// WithMetrics 添加 Prometheus 指标注册组件。
// serviceName 由 bootstrap.New 经 ServiceNameAware 统一回填，与
// WithServiceName 的调用顺序无关。
func WithMetrics() bootstrap.BootstrapperOption {
	return func(b *bootstrap.Bootstrapper) {
		b.AddComponent(&MetricsComponent{})
	}
}

// WithTracing 添加 OpenTelemetry 追踪组件。
func WithTracing(cfg tracing.Config) bootstrap.BootstrapperOption {
	return func(b *bootstrap.Bootstrapper) {
		b.AddComponent(&TracingComponent{Config: cfg})
	}
}
