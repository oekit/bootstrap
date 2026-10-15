// Package bootstrap 定义组件化启动编排。
//
// 本文件提供组件化 API，替代旧的硬编码 Run(Config, userFn)。
// 组件化 API 让 metrics、tracing、NNS 等启动步骤可插拔、可替换、可测试。
//
// 旧 API Run(Config, userFn) 保留为兼容入口，内部委托至组件化实现。
package bootstrap

import (
	"context"
	"fmt"

	"github.com/oekit/core/version"
	"github.com/oekit/logx/shutdown"
	"github.com/oekit/metrics"
	"github.com/oekit/nns/nns"
	"github.com/oekit/registry/nacos"
	"github.com/oekit/registry/registry"
	"github.com/oekit/tracing"
)

// Component 是可插拔的启动组件接口。
// 每个组件负责一项启动任务（如指标注册、追踪初始化、NNS 注册等），
// 并可通过 mgr 注册关闭钩子。
type Component interface {
	// Name 返回组件标识，用于日志。
	Name() string
	// Init 执行组件初始化，可通过 app 和 mgr 注册资源和关闭钩子。
	Init(ctx context.Context, app *App, mgr *shutdown.Manager) error
}

// MetricsComponent Prometheus 指标注册组件。
// serviceName 由 Bootstrapper.New 在应用选项解析后统一填充，
// 组件自身不感知 Bootstrapper 内部结构。
type MetricsComponent struct {
	// ServiceName 用于 Prometheus 指标中的 service 标签。
	ServiceName string
}

// Name 返回组件名称。
func (c *MetricsComponent) Name() string { return "metrics" }

// Init 注册 Prometheus 指标。
func (c *MetricsComponent) Init(_ context.Context, _ *App, _ *shutdown.Manager) error {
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

// Init 初始化 OpenTelemetry 追踪，并注册 shutdown 钩子。
func (c *TracingComponent) Init(_ context.Context, _ *App, mgr *shutdown.Manager) error {
	if c.Config.Endpoint == "" {
		return nil
	}

	provider, err := tracing.Init(c.Config)
	if err != nil {
		return fmt.Errorf("tracing init: %w", err)
	}
	mgr.Add("tracing", func(ctx context.Context) error {
		return provider.Shutdown(ctx)
	}, 0)
	logger.Info("tracing initialized", "endpoint", c.Config.Endpoint)
	return nil
}

// NNSComponent NNS 服务治理组件，负责 NNS 客户端初始化和服务注册。
type NNSComponent struct {
	NacosCfg    nacos.Bootstrap
	Port        int
	DepServices []string
	NSNOpts     []nns.NNSOption
	// Required 为 true 时，NNS 初始化失败将返回错误（fail-fast），
	// 触发 Bootstrapper 的回滚与启动失败；为 false（默认）时仅告警并
	// 继续启动（服务对 NNS 为软依赖）。
	Required bool
}

// Name 返回组件名称。
func (c *NNSComponent) Name() string { return "nns" }

// Init 初始化 NNS 客户端并注册服务实例。
func (c *NNSComponent) Init(ctx context.Context, _ *App, mgr *shutdown.Manager) error {
	if c.NacosCfg.Addr == "" {
		logger.Info("nacos addr empty, skipping NNS init")
		return nil
	}

	nnsc := nns.New(c.NacosCfg, c.NSNOpts...)

	if err := nnsc.Init(ctx, c.NacosCfg.ServiceName, c.DepServices); err != nil {
		// 释放已创建的 naming/config 客户端（各带后台 goroutine），
		// 避免 init 失败路径泄漏资源
		nnsc.Close()
		if c.Required {
			return fmt.Errorf("nns init (required): %w", err)
		}
		logger.Warn("NNS init failed, continuing without NNS", "err", err)
		return nil
	}
	logger.Info("NNS initialized", "service", c.NacosCfg.ServiceName)

	if c.Port > 0 {
		if err := nnsc.Register(ctx, c.Port, registry.WithMetadata(version.Metadata())); err != nil {
			logger.Error("NNS register failed — service will NOT be discoverable", "err", err)
			// nns-client closer 要等注册成功后才注册，回滚（mgr.Shutdown）覆盖不到；
			// 显式关闭释放 naming/config 客户端（对称 init 失败路径）
			nnsc.Close()
			return fmt.Errorf("nns register: %w", err)
		}
		mgr.Add("nns-deregister", func(ctx context.Context) error {
			return nnsc.Deregister(ctx, c.Port)
		}, 0)
		logger.Info("registered", "service", c.NacosCfg.ServiceName, "port", c.Port)
	}

	mgr.Add("nns-client", func(_ context.Context) error {
		nnsc.Close()
		return nil
	}, 0)

	return nil
}

// ShutdownHookComponent 通用关闭钩子组件，用于注册自定义资源释放逻辑。
type ShutdownHookComponent struct {
	ComponentName string
	Hook          func(ctx context.Context) error
}

// Name 返回组件名称。
func (c *ShutdownHookComponent) Name() string {
	if c.ComponentName == "" {
		return "shutdown-hook"
	}
	return c.ComponentName
}

// Init 将关闭钩子注册到 shutdown.Manager。
func (c *ShutdownHookComponent) Init(_ context.Context, _ *App, mgr *shutdown.Manager) error {
	mgr.Add(c.Name(), c.Hook, 0)
	return nil
}
