package bootstrap

import (
	"time"

	"github.com/oekit/logx"
	nacospkg "github.com/oekit/registry/nacos"
	"github.com/oekit/tracing"
)

// Config 是启动编排的配置。
type Config struct {
	// ServiceName 服务名称，用于 metrics 标签和 Nacos 注册。
	ServiceName string

	// Port 服务端口，用于 Nacos 实例注册。
	Port int

	// Nacos Nacos 连接配置。
	// 如果为空，跳过 Nacos 相关功能。
	Nacos nacospkg.Bootstrap

	// DepServices 依赖的服务名称列表（Nacos DataId）。
	// 非空时自动初始化 NNS 客户端。
	DepServices []string

	// Tracing OpenTelemetry 配置。为 nil 时跳过追踪初始化。
	Tracing *tracing.Config

	// ShutdownTimeout 优雅关闭总超时，默认 10 秒。
	ShutdownTimeout time.Duration
}

var logger = logx.Delegating("bootstrap")

// Run 启动服务，阻塞直到收到关闭信号或 userFn 返回。
//
// 这是兼容入口，内部委托至组件化 Bootstrapper。
// 推荐新代码直接使用 New(opts...).Run(userFn) 以获得更灵活的组件组合能力。
//
// 执行顺序：
//  1. Prometheus 指标注册
//  2. OpenTelemetry 追踪初始化（可选）
//  3. NNS 初始化 + 服务注册（当 DepServices 或 Nacos.ServiceName 非空时）
//  4. 创建 App，调用 userFn(app) 启动用户服务
//  5. 监听 SIGINT/SIGTERM 信号
//  6. 优雅关闭
func Run(cfg Config, userFn func(*App) error) error {
	opts := []BootstrapperOption{
		WithServiceName(cfg.ServiceName),
		WithMetrics(),
	}
	// 仅显式配置时才覆盖；零值直传会把 New 的 10s 默认清成 0，
	// shutdown 侧 WithTimeout(0) 即刻取消——优雅停机被静默禁用。
	if cfg.ShutdownTimeout > 0 {
		opts = append(opts, WithShutdownTimeout(cfg.ShutdownTimeout))
	}

	if cfg.Tracing != nil {
		opts = append(opts, WithTracing(*cfg.Tracing))
	}

	if len(cfg.DepServices) > 0 || cfg.Nacos.ServiceName != "" {
		opts = append(opts, WithNNS(cfg.Nacos, cfg.Port, cfg.DepServices))
	}

	b, err := New(opts...)
	if err != nil {
		return err
	}
	return b.Run(userFn)
}
