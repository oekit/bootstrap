package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/contextx"
)

// ErrManagerClosed 在 WorkerManager 已 Close 后注册任务（AddTicker/AddOnce）
// 时返回（#103）：任务不会执行，注册被显式拒绝并打 Warn 日志留痕——
// 此前是无返回值的静默丢弃，组件 Init 撞上关停竞态窗口时任务永不执行
// 且排障无任何线索。
var ErrManagerClosed = errors.New("worker: manager closed")

// ErrInvalidInterval 在 AddTicker 的 interval <= 0 时返回（#101）：
// 注册被拒绝（fail-fast）。time.NewTimer/NewTicker 对非正 interval panic，
// 且 panic 发生在内层 recover（只包住 fn）之外，被 GoSafe 出口 recover
// 兜住后表现为：wg 计数平衡、调用方无报错、任务从未运行且无日志。
var ErrInvalidInterval = errors.New("worker: ticker interval must be > 0")

// ErrNilTask 在 AddTicker/AddOnce 的 fn == nil 时返回（#428）：
// nil 回调是装配期编程错误，入口即 fail-fast 拒绝注册——此前照常
// wg.Add(1) 并起 goroutine，每个 tick 对 nil 函数值调用 panic 被收编成
// 一条 ERROR（AddTicker 每轮重复炸）或只打一条 panic 日志后什么也不做
// （AddOnce），调用方却拿到 nil error 以为注册成功。
var ErrNilTask = errors.New("worker: nil task function")

// WorkerManager 管理一组周期性后台任务。
//
// 用法：
//
//	wm := bootstrap.NewWorkerManager(ctx)
//	wm.AddTicker("timeout-checker", 60*time.Second, func(ctx context.Context) {
//	    buildSvc.CheckBuildTimeout(ctx)
//	    deploySvc.CheckDeployTimeout(ctx)
//	})
//	wm.AddTicker("metrics-reporter", 30*time.Second, func(ctx context.Context) {
//	    common.ReportQueueMetrics(ctx)
//	})
//	// ctx 取消时所有 worker 自动退出
type WorkerManager struct {
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
}

// NewWorkerManager 创建后台任务管理器。
// ctx 取消或 Close() 调用时所有任务自动退出。
func NewWorkerManager(ctx context.Context) *WorkerManager {
	// nil ctx 兜底归一（bootstrap#451）：构造期 context.WithCancel(ctx) 传 nil
	// 直接 panic「cannot create context from nil parent」，导出入口不应因
	// nil ctx 崩溃——与仓内同族入口口径一致，nil 归一为 Background。
	ctx = contextx.OrBackground(ctx)
	ctx, cancel := context.WithCancel(ctx)
	return &WorkerManager{ctx: ctx, cancel: cancel}
}

// AddTicker 注册一个周期性任务，按 interval 间隔执行 fn。
// ctx 取消时自动退出。返回 error（#101/#103）：注册被拒时可感知，库侧同步打日志留痕。
//
// 语义：
//   - interval 必须为正：非正值直接拒绝注册并返回 ErrInvalidInterval（#101）。
//   - fn 必须非 nil：nil 回调在入口拒绝并返回 ErrNilTask（#428），
//     不增加 wg 计数、不启动 goroutine。
//   - 间隔是**完成驱动**的（#98）：下一轮在上一轮 fn 返回后再等 interval。
//     fn 耗时超过 interval 时堆积的滴答被丢弃，不会背靠背补跑（旧实现的
//     ticker 通道缓冲 1，fn 返回时压着一枚堆积滴答，会立即再执行一轮——
//     24h 间隔的 gc 类慢任务撞上一次超时运行，结束后立刻又跑一轮）。
//   - 已 Close 后注册被拒绝并返回 ErrManagerClosed（#103）。
//   - fn panic 被就地收编为带 task 字段的 ERROR 日志，后续 tick 继续执行
//     （与 AddOnce 同口径，单源 runTaskPanicContained，#256）。
func (w *WorkerManager) AddTicker(name string, interval time.Duration, fn func(ctx context.Context)) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		logger.Warn("worker manager closed, ticker registration dropped", "task", name)
		return fmt.Errorf("%w: ticker %q registration dropped", ErrManagerClosed, name)
	}
	if interval <= 0 {
		logger.Error("worker ticker registration rejected: interval must be > 0",
			"task", name, "interval", interval.String())
		return fmt.Errorf("%w: ticker %q got %s", ErrInvalidInterval, name, interval)
	}
	if fn == nil {
		logger.Error("worker ticker registration rejected: nil fn", "task", name)
		return fmt.Errorf("%w: ticker %q got nil fn", ErrNilTask, name)
	}

	w.wg.Add(1)
	async.GoSafe(func() {
		defer w.wg.Done()
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-w.ctx.Done():
				return
			case <-timer.C:
				// panic 就地收编（单源 runTaskPanicContained，#256）：
				// GoSafe 的 recover 在 goroutine 出口，裸调 fn 一次 panic
				// 就永久打死这个周期任务。收编必须留痕，否则任务每轮失败却
				// 无任何可观测信号。
				runTaskPanicContained(name, func() { fn(w.ctx) })
				// 完成驱动节拍（#98）：fn 返回后重新起表，把「间隔」语义
				// 从「滴答节拍」改为「上次完成至今」。此时 timer 已触发且
				// 通道已排空，Reset 语义安全；慢任务堆积的滴答直接丢弃。
				timer.Reset(interval)
			}
		}
	})
	return nil
}

// AddOnce 注册一个一次性任务，在后台执行。
// 已 Close 后注册被拒绝并返回 ErrManagerClosed、打 Warn 日志（#103）——
// 不再静默吞掉。
// fn == nil 在入口拒绝并返回 ErrNilTask（#428），不增加 wg 计数、不启动
// goroutine——此前注册返回成功，任务只打一条 panic 日志后什么也不做。
// fn panic 被就地收编为带 task 字段的 ERROR 日志（与 AddTicker 同口径，
// 单源 runTaskPanicContained，#256）——此前 panic 直落 async.GoSafe 出口的
// 全局 handler，日志不带任务标识，同一 WorkerManager 两个注册入口的留痕
// 口径分裂，排障无法回答「是哪个 once 任务炸的」。
func (w *WorkerManager) AddOnce(name string, fn func(ctx context.Context)) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		logger.Warn("worker manager closed, once task registration dropped", "task", name)
		return fmt.Errorf("%w: once task %q registration dropped", ErrManagerClosed, name)
	}
	if fn == nil {
		logger.Error("worker once task registration rejected: nil fn", "task", name)
		return fmt.Errorf("%w: once task %q got nil fn", ErrNilTask, name)
	}

	w.wg.Add(1)
	async.GoSafe(func() {
		defer w.wg.Done()
		runTaskPanicContained(name, func() { fn(w.ctx) })
	})
	return nil
}

// runTaskPanicContained 执行 fn 并就地收编 panic：打带 task 字段的 ERROR
// 日志（消息与字段口径 AddTicker/AddOnce 单源，#256——此前两处各写一份
// recover 骨架的演化起点是 AddTicker 独有、AddOnce 缺失，口径分裂）。
//
// 为什么必须内层收编而不交给 async.GoSafe 出口：GoSafe 的 recover 汇报到
// **全局** PanicHandler（缺省 stdlib log，本仓未注入 SetPanicHandler），
// 既换了日志出口、也不带任务名；且 AddTicker 场景裸调 fn 一次 panic 会
// 永久打死周期任务，收编后循环才能继续（#98 的可观测性要求）。
// panic 值原样透出（"panic" 字段），栈取 recover 点的 debug.Stack()。
func runTaskPanicContained(name string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("background task panicked",
				"task", name,
				"panic", r,
				"stack", string(debug.Stack()))
		}
	}()
	fn()
}

// Close 取消 context、阻止新任务注册并**无限期**等待所有已启动的任务退出。
// 多次调用是安全的。fn 不感知 ctx（内嵌网络 IO/LLM 调用未传 ctx）时本方法
// 会永久阻塞——需要停机兜底请改用 CloseTimeout（#98）。
//
// 签名即仓规「Close(ctx) error」单入口（2026-11-28 治理波 B1 契约燃尽）：
//   - **ctx 暂不参与有界化**：任务的关停信号是 manager 构造期自持的
//     WithCancel context（任务经 AddTicker/AddOnce 拿到的是它，不是本方法
//     入参）；入参 ctx 预留给「任务透传外部 ctx」的未来形态。有界等待用
//     CloseTimeout(d)，与本方法混用安全（d <= 0 等同无限等待）。
//   - **错误恒 nil**：本方法的等待口径没有失败态（超时放弃属 CloseTimeout，
//     其结果走 ERROR 日志留痕而非 error 返回）。
//   - **幂等**：sync.Once，重复调用只有第一次真正执行——cancel 与 wg.Wait
//     本就幂等，可观察行为与此前完全一致（与 CloseTimeout/Wait/WaitTimeout
//     混用亦然，关闸语义同源于 markClosed）。
func (w *WorkerManager) Close(_ context.Context) error {
	w.closeOnce.Do(func() {
		w.markClosed()
		w.cancel()
		w.wg.Wait()
	})
	return nil
}

// CloseTimeout 是带超时的 Close（#98）：最多等待 d，超时后放弃等待仍在
// 运行的任务、打 ERROR 日志留痕并返回——停机序列不再被不感知 ctx 的 fn
// 无限期挂死（调用方此前没有任何超时兜底可加，wg.Wait 裸暴露）。
// 被放弃的任务随进程退出回收；「wg.Wait 带超时放弃」的实现与权衡注释
// 单源于 waitWithTimeout（#179，与 App.timedWait 共用）。
// d <= 0 等同 Close（无限等待）。多次调用是安全的（与 Close 混用亦然）。
func (w *WorkerManager) CloseTimeout(d time.Duration) {
	w.markClosed()
	w.cancel()
	if waitWithTimeout(&w.wg, nil, d) == waitTimedOut {
		logger.Error("worker manager close timeout, abandoning still-running tasks",
			"timeout", d.String())
	}
}

// markClosed 置位 closed，阻止后续注册（与 AddTicker/AddOnce 的检查互斥）。
func (w *WorkerManager) markClosed() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
}

// Wait 等待所有任务退出（#183）。
//
// 并发纪律：Wait 先关闭注册闸（markClosed）再等存量任务跑完——语义 =
// 拒绝新注册并等存量。此前裸 wg.Wait() 不关闸：另一 goroutine 并发
// AddTicker/AddOnce 时，「计数为 0 且 Wait 进行中发起正 delta Add」属于
// sync.WaitGroup 规则的未定义行为（runtime 以「sync: WaitGroup misuse:
// Add called concurrently with Wait」panic 拒绝）——App 侧 #104 修过同款
// 问题，本方法是被 #183 点名的漏网旁路。「Wait 期间继续注册」的形态
// 与 WaitGroup 铁律（Wait 后不得再 Add）冲突，不提供。多次调用安全。
//
// ⚠️ 本方法**不取消 context**（与 Close 的本质差异）：AddTicker 的任务
// goroutine 唯一退出路径是 ctx 取消，因此只要注册过任何周期任务，本方法
// 永不返回（#210，已实测钉住）——「等待所有任务退出」只在仅注册过有限
// 任务（AddOnce）时成立。需要「取消任务 + 等待」的完整关停用
// Close/CloseTimeout；需要「不取消、等存量自然结束」的有界等待用
// WaitTimeout（#210）。
func (w *WorkerManager) Wait() {
	w.markClosed()
	w.wg.Wait()
}

// WaitTimeout 是带超时的 Wait（#210）：先关闸（同 Wait，#183 并发纪律），
// 最多等待 d——到点存量任务仍未全部退出则打 ERROR 留痕并返回 false。
// 给「不取消任务、等存量自然结束」的调用方一个有界出口：Wait 对周期任务
// 永不返回（AddTicker 的 goroutine 唯一退出路径是 ctx 取消，而 Wait 不取消
// context），裸死等与 #98 修掉的 Close 死等同款故障类。注意超时放弃的只是
// 等待者，任务未被取消、照常运行——实际停止任务仍需 Close/CloseTimeout。
// 返回 true = 存量任务已全部退出；false = 超时放弃、仍有任务在跑。
// d <= 0 等同 Wait（无限等待）。多次调用安全（与 Close/CloseTimeout 混用
// 亦然）。「wg.Wait 带超时放弃」的实现与权衡注释单源于 waitWithTimeout
// （#179，与 App.timedWait / CloseTimeout 共用）。
func (w *WorkerManager) WaitTimeout(d time.Duration) bool {
	w.markClosed()
	if waitWithTimeout(&w.wg, nil, d) == waitTimedOut {
		logger.Error("worker manager wait timeout, tasks still running",
			"timeout", d.String())
		return false
	}
	return true
}
