package bootstrap

import (
	"time"

	"github.com/oekit/logx"
)

// Config 是启动编排的配置（兼容入口）。
//
// 重量级能力（Nacos/NNS 注册、Prometheus/OTel）已迁至嵌套 module，
// 请改用组件化 API：bootstrap.New + bootstrap/nacos、bootstrap/obs 的
// WithXxx 选项注入。
type Config struct {
	// ServiceName 服务名称，用于 metrics 标签和组件回填。
	ServiceName string

	// ShutdownTimeout 优雅关闭总超时，默认 10 秒。
	ShutdownTimeout time.Duration
}

var logger = logx.Delegating("bootstrap")

// Run 启动服务，阻塞直到收到关闭信号或 userFn 返回。
//
// 这是兼容入口，内部委托至组件化 Bootstrapper。
// 推荐新代码直接使用 New(opts...).Run(userFn) 以获得更灵活的组件组合能力；
// Nacos/NNS 与可观测性组件分别来自：
//
//	github.com/oekit/bootstrap/nacos  （nacos.WithNNS / WithRequiredNNS）
//	github.com/oekit/bootstrap/obs    （obs.WithMetrics / WithTracing）
//
// 执行顺序：
//  1. 创建 App，调用 userFn(app) 启动用户服务
//  2. 监听 SIGINT/SIGTERM 信号
//  3. 优雅关闭
func Run(cfg Config, userFn func(*App) error) error {
	opts := []BootstrapperOption{
		WithServiceName(cfg.ServiceName),
	}
	// 仅显式配置时才覆盖；零值直传会把 New 的 10s 默认清成 0，
	// shutdown 侧 WithTimeout(0) 即刻取消——优雅停机被静默禁用。
	if cfg.ShutdownTimeout > 0 {
		opts = append(opts, WithShutdownTimeout(cfg.ShutdownTimeout))
	}

	b, err := New(opts...)
	if err != nil {
		return err
	}
	return b.Run(userFn)
}
