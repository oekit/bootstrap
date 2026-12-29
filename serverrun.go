package bootstrap

import (
	"context"
	"errors"
	"runtime/debug"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/core/lifecycle"
	"github.com/oekit/logx"
)

// ServerRunSpec 描述一个「RunServer 型」transport 服务的启动编排输入。
//
// 字段语义以 hertz.RunServer / kitex.RunServer 的既有契约为准（两仓 2026-12-01
// 服务族审计条目 1，oekit/bootstrap#334：~80 行逐字平行的外层编排收编为单源
// 骨架）；领域皮（探活目标解析、就绪门来源、AddResource 关闭回调、hertz 的
// 双路关闭容忍判定、kitex 的 Stop 看门狗）留在各仓，经 Probe / BeforeProbe /
// ExitBackground 三个缝接线。
type ServerRunSpec struct {
	// Component 是日志文案的组件前缀（"hertz" / "kitex"）：骨架的四条编排骨架
	// 日志按「<Component> server start panicked, requesting shutdown」等模板拼装，
	// 与收编前两侧的文案逐字一致。
	Component string

	// Name 是服务名：日志 kv 的 "name" 值与 GoBackground 任务名（Name+"-run"）。
	Name string

	// Log 是宿主侧 logger（hertz 的 bootstrapLog / kitex 的 srvLog，Delegating
	// 组件名由宿主自持）。骨架不自带 logger——编排日志落在宿主组件名下，与
	// 收编前各仓日志的 component 字段一致。
	Log logx.Logger

	// Run 是阻塞运行 server 的函数（h.Run() / svr.Run()）：返回 error 或 panic
	// 均按启动失败处置（Error 日志 + app.RequestShutdown()），避免进程无服务地
	// "假活"。
	Run func() error

	// OnReady 是就绪回调（可 nil）：探活通过后由领域探活体（Probe）自己回调
	// （ctx 口径由各仓 probeAndReady 决定——两侧均为 app 根 ctx）；禁用探活时
	// 由骨架在 Run 前同步回调（ctx = app 根 ctx）。nil 时探活面整体不存在
	// （不探活、不同步回调），与两侧「无 WithOnReady 即无探活」一致。
	OnReady func(ctx context.Context)

	// ProbeDisabled 报告探活被显式禁用（WithReadyProbeTimeout 传负数的落点，
	// #129/#146）：彻底禁用——零探活协程、零 dial，OnReady 改在 Run 前同步回调；
	// 探活失败触发关机的路径整个不存在。
	ProbeDisabled bool

	// ProbeTimeout 是探活总超时原始值：0/缺省经骨架归一为
	// lifecycle.DefaultProbeTimeout（5s，#129 口径单源，原 hertz 侧
	// probeTimeoutOrDefault 与 kitex 侧 ReadyProbe 自归一双份退役）；负数不会
	// 走到归一（宿主把它映射为 ProbeDisabled），不存在「负数悄悄换默认值继续探」
	// 的回退。
	ProbeTimeout time.Duration

	// ProbeDisabledMsg 是禁用探活分支的 Info 日志文案（两侧文案不可归并：
	// hertz "hertz ready probe disabled, invoking onReady synchronously before
	// run" / kitex "kitex ready (probe disabled, firing before Run)"），仅
	// OnReady != nil && ProbeDisabled 时使用。
	ProbeDisabledMsg string

	// ProbeDisabledBeforeBackground 选定禁用探活分支的同步回调时机（两侧既有
	// 契约/测试钉位不同，骨架保序不归并）：
	//   - true（hertz 契约，#129/#132）：GoBackground 注册**之前**在 RunServer
	//     调用方 goroutine 同步回调——onReady 的 panic 直达调用方；
	//   - false（kitex 契约）：后台 goroutine 内、Run 之前同步回调——panic 由
	//     骨架的 recover 收编 → RequestShutdown。
	ProbeDisabledBeforeBackground bool

	// Probe 是领域探活体（两侧 probeAndReady 的收窄签名）：在骨架派生的探活
	// goroutine 内执行，入参 ctx 派生自 app 根 ctx（app 关停即取消），入参
	// probeTimeout 是骨架归一后的总超时。返回值三分叉由骨架处置：nil 直接
	// return；errors.Is(err, lifecycle.ErrProbeAborted) 记 Info 不关机（#48
	// 正常关停是预期路径）；其他 error 记 Error 并 RequestShutdown（启动失败）。
	// panic 与 Run 同等处置（#423）：内联 recover → Error 日志（含 panic 值与栈）
	// + RequestShutdown，避免探活 panic 后进程继续对外服务而就绪门永不建立。
	// OnReady != nil 且未禁用探活时必填——缺失在 RunServerCore 入口 fail-fast
	// panic（#441），不静默跳过探活面。
	Probe func(ctx context.Context, probeTimeout time.Duration) error

	// BeforeProbe 在探活协程 spawn 之前、同一后台 goroutine 内调用（可 nil）：
	// 领域侧的启动前置接线（kitex 的端口归属预检 + RegisterStartHook 就绪门
	// 注册）。返回 false = 放弃本次启动（探活与 Run 都不执行）——调用方须已
	// 自行记日志并 RequestShutdown（kitex 预检失败的处置原样留仓内）。
	BeforeProbe func(ctx context.Context) bool

	// ExitBackground 在后台 goroutine 退出收尾的**最后一环**调用（可 nil）：
	// 骨架把它 defer 在 recover 处理之前注册（LIFO 最后执行），供领域侧释放
	// 必须在关停请求发出之后才收尾的信号（kitex runDone 的 close 时序——探活
	// 协程的 Exited 退出复核门在 recover→RequestShutdown 之后才就绪，与收编前
	// 逐字一致）。
	ExitBackground func()
}

// RunServerCore 是 hertz.RunServer / kitex.RunServer 外层编排的单源骨架
// （2026-12-01 服务族审计条目 1，oekit/bootstrap#334）：把两仓逐字平行的
// ~80 行——GoBackground 包装、panic recover→关机、禁用探活→Run 前同步
// OnReady、async.GoSafe 探活三分叉、Run 失败→关机、探活超时归一——收编为
// 一份实现；core#208 已下沉 dial 循环/哨兵/panic 收编到 lifecycle.ReadyProbe，
// 本函数补齐其外层编排面的单源。
//
// 编排时序（与收编前两侧逐字一致）：
//
//  1. ProbeDisabledBeforeBackground 且 OnReady != nil 且 ProbeDisabled：
//     在调用方 goroutine 同步回调 OnReady（先于 GoBackground 注册）；
//  2. app.GoBackground(Name+"-run", ...) 启动后台 goroutine：
//     a. ExitBackground 以「先注册、最后执行」的 LIFO 位次 defer（有配置时）；
//     b. recover defer：panic → Error 日志（含 panic 值与栈）→ RequestShutdown；
//     c. !ProbeDisabledBeforeBackground 的禁用探活分支：Info 日志 + 同步回调
//     OnReady（ctx = app 根 ctx）——panic 由 b 的 recover 收编；
//     d. 探活面（OnReady != nil && !ProbeDisabled；Probe == nil 已在入口
//     fail-fast，此处恒非 nil）：
//     BeforeProbe（有配置时）返回 false 即中止（探活与 Run 都不执行）；
//     否则派生 probeCtx（app 根 ctx 的子 ctx，退出即取消）并 async.GoSafe
//     起探活协程——探活必须与 server 启动并发（hertz #43 / kitex #38：
//     监听端口在 Run 内部才绑定，串行先探活必然 connection refused ⇒ 探活
//     必超时 ⇒ server 根本不会启动）。探活协程按 Probe 返回值三分叉：
//     nil → return；ErrProbeAborted → Info（正常关停，不请求关机，#48）；
//     其他 → Error + RequestShutdown（启动失败）；探活 panic 内联 recover →
//     Error 日志 + RequestShutdown（与 Run panic 同一「启动失败处置」纪律，
//     #423）；
//     e. Run() 返回非 nil error → Error 日志 + RequestShutdown。
//
// ctx 口径：OnReady（禁用分支）与 probeCtx 都派生自 app.Context()——回调与
// 探活的生命周期跟随 app 而非探活协程，与收编前两侧一致。
//
// 构造期 fail-fast（仓红线）：Run / Log 为 nil 直接 panic；OnReady != nil 且
// !ProbeDisabled 而 Probe == nil 同样 panic（#441：配置缺失不再静默跳过探活与
// 就绪回调）——这是骨架直接消费方的编程错误；hertz/kitex 的 RunServer 恒传
// h.Run/svr.Run 与自持 logger、配了 OnReady 必有探活体，公开 API 面不受影响。
func RunServerCore(app lifecycle.App, spec ServerRunSpec) {
	if spec.Run == nil {
		panic("bootstrap: ServerRunSpec.Run is required")
	}
	if spec.Log == nil {
		panic("bootstrap: ServerRunSpec.Log is required")
	}
	// 探活配置完整性 fail-fast（#441）：OnReady 非空且未显式禁用探活时 Probe 必填
	// （见 Probe 字段 godoc）——缺失属骨架直接消费方的编程错误，与 Run / Log nil
	// 同等在入口 panic。否则禁用分支与探活分支都不命中，整条探活面与 OnReady 被
	// 静默跳过、server 照常对外服务（就绪门永不建立、零信号，即「假活」）。
	if spec.OnReady != nil && !spec.ProbeDisabled && spec.Probe == nil {
		panic("bootstrap: ServerRunSpec.Probe is required when OnReady is set and probe is not disabled")
	}

	// 禁用探活 → Run 前同步回调 OnReady（hertz 契约位：GoBackground 注册前，
	// 调用方 goroutine；onReady panic 直达 RunServer 调用方，#129/#132）。
	if spec.OnReady != nil && spec.ProbeDisabled && spec.ProbeDisabledBeforeBackground {
		spec.Log.Info(spec.ProbeDisabledMsg, "name", spec.Name)
		spec.OnReady(app.Context())
	}

	app.GoBackground(spec.Name+"-run", func(_ context.Context) {
		// 领域退出收尾（kitex runDone）：先注册 ⇒ LIFO 最后执行——recover 的
		// RequestShutdown 发出之后才 close，探活协程的 Exited 退出复核门在
		// 关停请求之后才就绪（与收编前 kitex `defer close(runDone)` 的位次
		// 逐字一致）。
		if spec.ExitBackground != nil {
			defer spec.ExitBackground()
		}
		defer func() {
			if r := recover(); r != nil {
				spec.Log.Error(spec.Component+" server start panicked, requesting shutdown",
					"name", spec.Name, "panic", r, "stack", string(debug.Stack()))
				app.RequestShutdown()
			}
		}()

		// 禁用探活 → Run 前同步回调 OnReady（kitex 契约位：后台 goroutine 内、
		// Run 之前；panic 由上面的 recover 收编 → RequestShutdown）。
		if spec.OnReady != nil && spec.ProbeDisabled && !spec.ProbeDisabledBeforeBackground {
			spec.Log.Info(spec.ProbeDisabledMsg, "name", spec.Name)
			spec.OnReady(app.Context())
		}

		if spec.OnReady != nil && !spec.ProbeDisabled && spec.Probe != nil {
			if spec.BeforeProbe != nil && !spec.BeforeProbe(app.Context()) {
				return
			}
			// 探活必须与 server 启动**并发**（hertz #43 / kitex #38）：监听
			// 端口在 Run 内部才绑定，先探活后启动必然 connection refused ⇒
			// 探活必超时 ⇒ server 根本不会启动。探活协程只负责「探活 + 领域
			// 回调 + 探活失败则按启动失败关机」的三分叉处置，Run 仍在本
			// goroutine 内跑（其 panic 由上面的 recover 兜住）。
			probeCtx, cancelProbe := context.WithCancel(app.Context())
			defer cancelProbe()
			async.GoSafe(func() {
				// 探活 panic 与 Run panic 同等处置（#423）：不落 async.GoSafe
				// 的全局出口，而是带 name/stack 记 Error 并请求关机——否则
				// 进程继续对外服务而就绪门永不建立，正是 Run 分支注释点名要
				// 避免的「假活」。
				defer func() {
					if r := recover(); r != nil {
						spec.Log.Error(spec.Component+" ready probe panicked, requesting shutdown",
							"name", spec.Name, "panic", r, "stack", string(debug.Stack()))
						app.RequestShutdown()
					}
				}()
				err := spec.Probe(probeCtx, spec.probeTimeoutOrDefault())
				if err == nil {
					return
				}
				if errors.Is(err, lifecycle.ErrProbeAborted) {
					// 正常关停打断探活（#48）：预期路径，不是探活失败。只记
					// 一条 Info，不请求关机——进程正在关停，RequestShutdown
					// 此刻是多余动作（把关停误报成启动失败 ⇒ 值班误判 + 假告警）。
					spec.Log.Info(spec.Component+" ready probe aborted by shutdown", "name", spec.Name)
					return
				}
				spec.Log.Error(spec.Component+" ready probe failed, requesting shutdown",
					"name", spec.Name, logx.ErrKey, err)
				app.RequestShutdown()
			})
		}

		if err := spec.Run(); err != nil {
			spec.Log.Error(spec.Component+" server stopped with error, requesting shutdown",
				"name", spec.Name, logx.ErrKey, err)
			app.RequestShutdown()
		}
	})
}

// probeTimeoutOrDefault 归一探活总超时（骨架单源，替代 hertz 侧同名方法与
// kitex 侧依赖 ReadyProbe 自归一的两份平行）：0/缺省 = lifecycle.DefaultProbeTimeout
// （5s，#129）。负数不会走到这里——宿主把 WithReadyProbeTimeout(负数) 映射为
// ProbeDisabled，禁用时骨架不启动探活（#146），不存在「负数悄悄换默认值继续探」
// 的回退。归一结果经 Probe 回调入参下发，两侧领域探活体不再各持一份归一。
func (s ServerRunSpec) probeTimeoutOrDefault() time.Duration {
	if s.ProbeTimeout > 0 {
		return s.ProbeTimeout
	}
	return lifecycle.DefaultProbeTimeout
}
