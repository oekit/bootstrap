package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/core/lifecycle"
	"github.com/oekit/logx"
)

// App 是应用生命周期管理器，统一管理资源注册、后台任务和优雅关闭。
//
// 用法：
//
//	app := bootstrap.NewApp(shutdownMgr)
//	app.AddResource("db", db.Close)
//	app.GoBackground("poller", func(ctx context.Context) { ... })
//	// shutdown 时自动按注册逆序关闭所有资源和等待后台任务退出
//
// 资源注册表已并入 lifecycle.Manager（治理审计 2026-11-28 §三-D4）：本类型
// 不再自持第二份资源表——AddResource/AddResourceTimeout/AddPreCloseHook
// 经 lifecycle.Manager.AddInPhase 注册（资源落 PhaseClose 逆序窗、钩子落
// PhasePreClose 窗），关停顺序由 Manager 的阶段结构保证，不再靠两份队列间
// 的文档约定。
type App struct {
	mu  sync.Mutex
	mgr *lifecycle.Manager
	wg  sync.WaitGroup
	// bgRunning 是 GoBackground 的在册 goroutine 计数（#205）：WaitGroup 无
	// counter，drain 超时告警要兑现 SetWaitTimeout godoc 承诺的「警告仍在
	// 运行的 goroutine 数量」必须自持计数——锁内与 wg.Add 同窗口加、
	// goroutine 退出时先减再 wg.Done（告警读到的即「fn 仍在跑」的净数）。
	//
	// 为什么不用 Manager 的 Acquire/Release 引用计数替代（治理审计 §三-D4
	// 评估结论）：二者语义真的不同——refCount 面向**短生命周期请求**
	// （Acquire/Release 配对，drain 在 drain 阶段、受 SetDrainTimeout 管辖），
	// bgRunning 面向**长生命周期后台任务**（ctx 取消驱动退出，排空在
	// PhaseWait 窗、受 SetWaitTimeout 管辖，且超时是「放弃并警告泄漏规模」
	// 而非「等完」）。计数对象、窗口、超时旋钮、放弃语义四项全不同，合并
	// 会让两个旋钮互相污染（SetDrainTimeout 影响后台排空），故保留独立计数。
	bgRunning   atomic.Int64
	cancel      context.CancelFunc
	ctx         context.Context
	waitTimeout time.Duration // GoBackground goroutine drain timeout

	// closing 在 app-lifecycle:cancel 阶段（先于 a.cancel）置位（#104）：
	// 此后 GoBackground 拒绝新注册。由此保证 wg.Add（正 delta）要么发生在
	// wait 阶段 timedWait 的 wg.Wait 启动之前、要么根本不发生——消除
	// 「counter 为零时 Wait 运行中发起正 delta Add」这一 sync.WaitGroup
	// 规则未定义行为的窗口。
	closing bool

	readyOnce sync.Once
	ready     chan struct{} // NewApp 初始化；Ready 时 close 广播
	readyFlag atomic.Bool

	// fail-fast 错误面（#133）：Fail 记录首个致命错误并触发关停；错误经
	// Bootstrapper.Run 的返回值上抛（退出码非 0）。fatalCh 容量 1，Fail
	// 永不阻塞（userFn 不监听 ctx 的裸 Spin 形态也能解除 Run 的 select）。
	fatalMu  sync.Mutex
	fatalErr error      // 首次 Fail 的错误；nil = 未记录（Fail(nil) 仅关停）
	fatalCh  chan error // Run 的唤醒出口；容量 1，首次非 nil 错误投递
}

// defaultWaitTimeout is the default drain timeout for GoBackground goroutines.
const defaultWaitTimeout = 30 * time.Second

// ErrAppClosed 在 App 关停序列启动（app-lifecycle:cancel 阶段置 closing，
// #104）之后调用 GoBackground 时返回（#186）：注册被显式拒绝、fn 不执行。
//
// 关停期注册的统一纪律（#186 建立时的三类 API 分叉，经资源表并入 Manager
// 后收敛为两类——「入队但注定不执行」面不复存在）：
//
//   - 「注册即被拒」面（动作注定不发生、不留任何状态）：返回包装本哨兵的
//     错误并打 Warn 日志——GoBackground（本错误），对齐 WorkerManager 的
//     ErrManagerClosed（AddTicker/AddOnce 同款 Warn + 哨兵错误）；拒绝的
//     结构性理由保留（#104）：关停窗口内的 wg.Add（正 delta）与 timedWait
//     的 wg.Wait 并发是 sync.WaitGroup 规则的未定义形态；
//   - 「照常入队」面（资源 closer / 前置钩子）：经 Manager.AddInPhase 入队
//     后由 Manager 的收敛语义兜底——关停进行中注册的任务不被静默漏调
//     （core#116 口径），所属阶段未轮到按位次补齐、已过阶段尽早补跑，
//     结果进日志与 mgr.Errors()。不再存在「照常入队但注定不执行 + 打
//     ERROR」的旧 #99/#186 面；
//   - errors.Is(err, ErrAppClosed) 可判定 GoBackground 的拒绝。
var ErrAppClosed = errors.New("bootstrap: app is shutting down")

// NewApp 创建应用生命周期管理器，挂到调用方传入的 lifecycle.Manager 上（attach 模式）。
//
// 契约：NewApp 只做生命周期编排，**不接管信号与 server**——不调用
// signal.Notify、不调用 h.Spin/RunServer；SIGINT/SIGTERM 与服务启停
// 一律由宿主（如 hertz.Server + OnShutdown）负责，宿主停机回调里再调
// mgr.Shutdown 即可。
//
// 关停窗口语义（治理审计 §三-D4：顺序由结构保证，不再靠文档约定）：NewApp
// 向 mgr 注册 app-lifecycle:{cancel,drain,wait} 三个编排 job——cancel/drain
// 落 PhaseDefault（普通任务窗，与调用方自己 mgr.Add 的任务一起按注册序执行，
// 先于一切显式阶段任务），wait 落 PhaseWait（后台排空窗）。应用自身的资源
// 与钩子不经编排 job，直接以阶段任务入队：AddPreCloseHook 落
// lifecycle.PhasePreClose（资源关闭前的钩子窗，#168），AddResource/
// AddResourceTimeout 落 lifecycle.PhaseClose（资源关闭窗，注册逆序释放）。
// Manager 按阶段序执行：Default → PreClose → Close → Wait → Final，因此
// 完整关停序为：
//
//	cancel/drain 等普通任务 → 前置钩子 → 资源逆序关闭 → 后台排空 → 收尾窗
//
// 调用方在 NewApp **之前** mgr.Add 的任务先于 cancel 执行（同窗注册序靠前）；
// 在 NewApp **之后** mgr.Add 的任务落在 drain 之后、前置钩子之前（仍
// PhaseDefault，注册序靠后）。需要「资源关闭中/之后」窗口的任务显式用
// mgr.AddInPhase（如 ShutdownHookComponent 的 Late=true 落 PhaseFinal），
// 不再依赖注册时序的隐式排位。
func NewApp(mgr *lifecycle.Manager) *App {
	ctx, cancel := context.WithCancel(context.Background())
	a := &App{
		mgr:         mgr,
		cancel:      cancel,
		ctx:         ctx,
		waitTimeout: defaultWaitTimeout,
		ready:       make(chan struct{}),
		fatalCh:     make(chan error, 1),
	}

	// 编排 job 独立注册：cancel/drain 每个 job 独立超时、独立日志；资源与
	// 钩子不经编排 job（各自以阶段任务入队，见类型文档）。
	mgr.Add("app-lifecycle:cancel", func(_ context.Context) error {
		// 先关闸（closing）再 cancel（#104）：观察到 ctx.Done 的任意代码
		// 路径里，GoBackground 的注册闸必已关闭。
		a.mu.Lock()
		a.closing = true
		a.mu.Unlock()
		a.cancel()
		return nil
	}, 0)
	// drain job 不设预算（timeout < 0，Manager 的「显式无超时」语义）：
	// 排空时长只由 SetDrainTimeout 管辖（#253）——若用 Manager 默认预算
	// （timeout=0 ⇒ WithShutdownTimeout，默认 10s），SetDrainTimeout(30s)
	// 承诺的独立排空预算会被静默砍到 10s：在飞请求 10s 未排完就被切断，
	// 日志还是 "context cancelled, requests still pending" 而非
	// "timeout waiting for requests"，排障误判成调用方取消；反向
	// WithShutdownTimeout(60s) 时缺省排空又会拖过文档的 30s。
	// wait job 已因完全相同的问题改 -1（#134，见下方注释），drain 是漏改
	// 的那一个（#253）。ctx 仍作为显式中止信号传播（调用方 Shutdown(ctx)
	// 取消时放弃等待）。
	mgr.Add("app-lifecycle:drain", func(ctx context.Context) error {
		mgr.Drain(ctx)
		return nil
	}, -1)
	// wait job 不设预算（timeout < 0，Manager 的「显式无超时」语义）：
	// drain 时长只由 SetWaitTimeout 管辖（#134）——若用 Manager 默认预算
	// （timeout=0 ⇒ WithShutdownTimeout，默认 10s），SetWaitTimeout(0) 的
	// 「无限等待」乃至默认 30s drain 都会被静默砍到 10s，且无任何报错。
	// ctx 仍作为显式中止信号传播（调用方 Shutdown(ctx) 取消时放弃等待）。
	mgr.AddInPhase(lifecycle.PhaseWait, "app-lifecycle:wait", func(ctx context.Context) error {
		a.timedWait(ctx)
		return nil
	}, -1)

	return a
}

// Context 返回应用的根 context，可传递给后台任务。
func (a *App) Context() context.Context {
	return a.ctx
}

// Ready 标记应用就绪（server 已监听、健康检查通过）。幂等，并发安全。
// 延迟注册型组件（如 bootstrap/nacos 的 NNS 组件）在收到就绪信号后
// 才执行注册——服务须在 server 就绪后调用本方法，否则不会进入注册中心。
func (a *App) Ready() {
	a.readyOnce.Do(func() {
		a.readyFlag.Store(true)
		close(a.ready)
	})
}

// ReadyChan 返回就绪信号；未 Ready 时阻塞，已 Ready 立即返回。
func (a *App) ReadyChan() <-chan struct{} { return a.ready }

// IsReady 报告当前就绪状态。
func (a *App) IsReady() bool { return a.readyFlag.Load() }

// AddResource 注册需要在关闭时释放的资源。
// name 用于日志标识，closer 是关闭函数。
//
// closer 以阶段任务入队（lifecycle.PhaseClose）：资源关闭窗内按**注册逆序**
// 执行（后注册的资源先释放，顺序由 Manager 的阶段结构保证，见 App 类型
// 文档），无独立超时预算（受 Manager 默认预算约束，Bootstrapper 下即
// WithShutdownTimeout）。需要逐资源预算隔离（防止单个资源卡死吃光后续
// 清理预算）时用 AddResourceTimeout（#75）。
//
// 关停边界（Manager 收敛语义，core#116 口径）：关闭序列进行中注册的
// closer 不会被静默漏调——PhaseClose 窗未轮到时按位次在本窗补齐（晚注册
// 者逆序位次最新，紧随当前任务执行），窗已过时尽早补跑，结果进日志与
// mgr.Errors()（经 Run 上抛，#80 链路）。
func (a *App) AddResource(name string, closer func(context.Context) error) {
	a.AddResourceTimeout(name, 0, closer)
}

// AddResourceTimeout 注册需要在关闭时释放的资源，并为其设置独立的关闭
// 超时预算 timeout（#75）。资源表并入 lifecycle.Manager 后（治理审计
// 2026-11-28 §三-D4），逐资源预算隔离即 Manager 的原生 per-job 预算，
// 不再有 App 侧适配层（#178 指认的「Manager 增加逆序/分组执行选项」落地）。
//
// 预算语义（对齐 Manager 的 per-job 超时）：
//   - 逐资源完全独立：每个预算化资源是 Manager 的一个独立任务，前序资源
//     的耗时/超预算不会挤占本资源的预算。典型场景（octopus 停机编排）：
//     outbox 排空 20s / otel 摘除 10s / nns 注销 10s 三阶段独立预算——
//     共享预算时 outbox 卡住会吃光 nns 注销的预算，产生「已注册但永不
//     反注册」的幽灵实例。
//   - 预算自持（#135，与 Manager 原生任务的刻意分歧保留）：timeout > 0 时
//     预算从 Background 自派生（detachedBudgetCloser），调用方 Shutdown
//     ctx 的取消不截断本资源；timeout <= 0 时不单独限时，受 Manager 默认
//     预算约束（Bootstrapper 下即 WithShutdownTimeout，默认 10s），与
//     Manager 原生任务同口径（含父 ctx 取消传播）。资源关闭窗的总时长
//     上界 = 各资源预算之和（逐资源隔离的既定语义）。
//   - 超时是协作式的：到点时 closer 收到已取消的 ctx，错误经 Manager
//     记账（mgr.Errors()）并经 Bootstrapper.Run 上抛（#80）；不感知 ctx
//     的 closer 无法被强杀，仍会阻塞资源关闭窗。
//
// 关停边界：同 AddResource（Manager 收敛语义，core#116 口径）。
func (a *App) AddResourceTimeout(name string, timeout time.Duration, closer func(context.Context) error) {
	if timeout > 0 {
		// #135：预算自持。Manager 任务本身不设预算（-1），预算由包装器从
		// Background 自派生——Manager 原生任务的父 ctx 取消传播（AfterFunc）
		// 因此对本资源不生效，保留独立预算「不被调用方取消截断」的既定
		// 契约（钉子：TestApp_AddResourceTimeout_AlignsDetachedBudget）。
		a.mgr.AddInPhase(lifecycle.PhaseClose, name, detachedBudgetCloser(timeout, closer), -1)
		return
	}
	a.mgr.AddInPhase(lifecycle.PhaseClose, name, closer, 0)
}

// detachedBudgetCloser 包装预算化 closer（#135 预算自持）：丢弃 Manager
// 传入的 job ctx（其取消源是调用方 Shutdown ctx 与 Manager 级预算），从
// Background 自派生独立预算——关闭窗内其它资源的耗时/超预算与调用方取消
// 都不得截断本资源。panic 隔离与错误记账仍由 Manager 的 per-job 机制承担
// （对齐 core/lifecycle.Manager.runCloser 的隔离粒度，#178）。
func detachedBudgetCloser(timeout time.Duration, closer func(context.Context) error) func(context.Context) error {
	return func(_ context.Context) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return closer(ctx)
	}
}

// AddPreCloseHook 注册「资源关闭之前」执行的关闭钩子（#168）。
//
// 执行窗口：lifecycle.PhasePreClose 阶段任务（Manager 阶段结构保证）——
// drain（进行中请求排空）之后、PhaseClose 资源逆序关闭之前。面向 flush
// 指标/写 WAL 摘要/释放许可证这类「依赖资源必须仍在位」的收尾逻辑。
//
// 语义：按注册顺序执行；panic 隔离与错误记账由 Manager 的 per-job 机制
// 承担（错误进 mgr.Errors()，经 Bootstrapper.Run 上抛，#80 链路）。受
// Manager 默认预算约束（Bootstrapper 下即 WithShutdownTimeout）——需要
// 逐钩子预算时用 AddResourceTimeout 并自己编排。
//
// GoBackground 后台任务的排空在 PhaseWait 窗（其后）——钩子执行时后台
// 任务可能仍在收尾，钩子里访问「后台任务共写的共享状态」需自行同步。
//
// 关停边界（Manager 收敛语义，core#116 口径）：关停进行中注册的钩子不被
// 静默漏调——PhasePreClose 窗未轮到时按位次补齐；窗已过（资源关闭已开始）
// 则尽早补跑。注意补跑时依赖资源可能已部分关闭，flush 类钩子应在启动期
// 注册，运行期注册是兜底而非契约。
func (a *App) AddPreCloseHook(name string, hook func(ctx context.Context) error) {
	a.mgr.AddInPhase(lifecycle.PhasePreClose, name, hook, 0)
}

// GoBackground 启动一个带 panic recovery 的后台 goroutine。
// 关闭时通过 ctx 取消信号通知退出，并等待所有后台任务完成。
//
// 关停序列启动（app-lifecycle:cancel 阶段，#104）之后再调用：注册被拒、fn
// 不执行，打 Warn 日志（拒绝同时消除 sync.WaitGroup 规则的未定义形态——
// 关停窗口内的正 delta Add 与 timedWait 的 Wait 并发）。需要感知拒绝结果的
// 调用方用 [App.TryGoBackground]（#186）；本方法保持 void 是为了持续满足
// [lifecycle.App] 接口契约（transport 适配层 RunServer 的最小生命周期面）。
func (a *App) GoBackground(name string, fn func(ctx context.Context)) {
	_ = a.TryGoBackground(name, fn)
}

// TryGoBackground 是 [App.GoBackground] 的可感知变体（#186）：关停窗口内的
// 注册被拒时返回包装 [ErrAppClosed] 的错误（fn 不执行、打 Warn 日志），
// 成功注册返回 nil。对齐 WorkerManager.AddTicker/AddOnce 的 ErrManagerClosed
// 同款处置，统一纪律见 ErrAppClosed。
func (a *App) TryGoBackground(name string, fn func(ctx context.Context)) error {
	a.mu.Lock()
	if a.closing {
		a.mu.Unlock()
		logger.Warn("app shutting down, background task rejected", "task", name)
		return fmt.Errorf("%w: background task %q registration dropped", ErrAppClosed, name)
	}
	// wg.Add 在锁内、closing 检查之后：与 timedWait 的 wg.Wait 之间由
	// closing 置位（同锁、且发生在 cancel 阶段）全序化——Wait 启动后
	// 不再可能出现正 delta Add（#104）。
	a.wg.Add(1)
	a.bgRunning.Add(1)
	a.mu.Unlock()
	async.GoSafe(func() {
		defer a.wg.Done() // LIFO：先减计数再 Done——告警侧读到的恒为「fn 仍在跑」
		defer a.bgRunning.Add(-1)
		fn(a.ctx)
	})
	return nil
}

// RequestShutdown 请求应用进入关闭流程：取消根 context，解除 userFn 中
// `<-app.Context().Done()` 的阻塞，使其返回并触发 lifecycle.Manager 的优雅
// 关闭序列。幂等；在关闭序列中再次调用是安全的（cancel 本身幂等）。
// 典型用途见 lifecycle.App.RequestShutdown。
//
// 注意：纯取消语义不携带失败原因——userFn 不监听 ctx（裸 h.Spin()）时 Run
// 永不返回，userFn 监听 ctx 且返回 nil 时 Run 返回 nil（退出码 0）。需要
// 「中止且退出码非 0」的 fail-fast 语义用 Fail（#133）。
func (a *App) RequestShutdown() {
	a.cancel()
}

// Fail 报告致命错误并触发关停（#133）：fail-fast 原语——等价
// RequestShutdown 的关停触发，但错误经 Bootstrapper.Run 的返回值上抛
// （进程退出码非 0），且 Run 阻塞在等待信号/userFn 返回时被立即解除，
// userFn 无需监听 ctx（裸 h.Spin() 形态）即可被中止。
//
// 适用：启动期发现「服务不可用」必须早死（如延迟注册失败且 Required、
// 就绪门超时且 ReadyFatal）——仅 RequestShutdown 的取消语义表达不了失败，
// 部署门禁 / systemd Restart=on-failure / 对账链路会把启动失败当「成功」。
//
// 语义：
//   - err == nil：仅触发关停（等同 RequestShutdown），不上抛错误；
//   - 首个非 nil 错误生效（幂等，后续调用不覆盖；并发安全）；
//   - userFn 已返回后调用同样生效：错误并入 Run 的返回值（runErr 优先，
//     fatal 以「; fatal: 」附加，与 #80 的关停错误同级）。
//
// Run 返回后 Fail 不再有任何效果（进程退出在即，错误已并入返回值）。
func (a *App) Fail(err error) {
	a.fatalMu.Lock()
	if a.fatalErr == nil {
		a.fatalErr = err
	}
	deliver := a.fatalErr
	a.fatalMu.Unlock()

	if deliver != nil {
		select {
		case a.fatalCh <- deliver:
		default: // 已投递过（幂等）：错误由 Run 的 fatalError 读回
		}
	}
	a.cancel()
}

// fatalError 返回已记录的 fatal 错误（无则 nil）。供 Run 在任意关停出口
// 合并检查——userFn 因 ctx 取消返回 nil 的形态也要带上 fatal 错误。
func (a *App) fatalError() error {
	a.fatalMu.Lock()
	defer a.fatalMu.Unlock()
	return a.fatalErr
}

// SetWaitTimeout 设置 GoBackground goroutine 的 drain 超时。
// 超时后 wg.Wait 被跳过，日志警告仍在运行的 goroutine 数量。
// 默认 30s；传 0 禁用超时（无限等待，仅在确信所有 goroutine 会自行退出时使用）。
//
// drain 时长独立于 WithShutdownTimeout（#134）：wait job 在 lifecycle.Manager
// 上不设预算，「0 = 无限等待」与默认 30s 都不会被 Manager 的默认 job 预算
// （Bootstrapper 下即 WithShutdownTimeout）静默截断。中止源只有两个：本
// 超时到点，与调用方显式取消 Shutdown 的 ctx。
func (a *App) SetWaitTimeout(d time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.waitTimeout = d
}

// timedWait 等待所有 GoBackground goroutine 退出，超时或 context 取消则跳过并警告。
// 「wg.Wait 带超时放弃」的实现单源于 waitWithTimeout（#179）；「0 = 无限等待
// 但仍监听 Shutdown ctx 取消」与「超时放弃」两分支的日志口径保留在本方法
// （与 WorkerManager.CloseTimeout 的 ERROR 口径各自独立）。
func (a *App) timedWait(ctx context.Context) {
	a.mu.Lock()
	timeout := a.waitTimeout
	a.mu.Unlock()

	switch waitWithTimeout(&a.wg, ctx.Done(), timeout) {
	case waitDrained:
	case waitTimedOut:
		// running 兑现 SetWaitTimeout godoc 的承诺（#205）：关停是排障黄金
		// 现场，这行告警是「有 goroutine 没退出、进程正在放弃 drain」的唯一定位
		// 信号——只有 timeout 拿不到泄漏规模（到底卡了 1 个还是 50 个）。
		logger.Warn("GoBackground goroutine drain timeout, proceeding with shutdown",
			"timeout", timeout.String(), "running", a.bgRunning.Load())
	case waitAborted:
		// 无限等待（SetWaitTimeout(0)，#134）或超时窗口内被显式中止：本 ctx
		// 只会因调用方显式取消 Shutdown 的 ctx 而 Done（Bootstrapper.Run 传
		// Background，永不取消）——按「显式放弃等待」处理。
		logger.Warn("shutdown context cancelled, skipping goroutine drain",
			logx.ErrKey, ctx.Err())
	}
}

// closeAll / runPreCloseHooks / takeCloser / takePreClose / drainClosers /
// runCloserWithBudget 已随资源表并入 lifecycle.Manager 删除（治理审计
// 2026-11-28 §三-D4）：资源与钩子以阶段任务入队（PhaseClose 逆序窗 /
// PhasePreClose 钩子窗），执行引擎（逆序取向、收敛补齐、逐任务 panic 隔离、
// per-job 预算、错误进 shutdownErrs）单源于 core/lifecycle.Manager——
// 本仓不再保留平行实现。预算自持的刻意分歧（#135）由 detachedBudgetCloser
// 承载；对齐性钉子见 app_align_test.go。
