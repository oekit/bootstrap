package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/core/lifecycle"
	"github.com/oekit/logx"
)

// fakeRunApp 是 lifecycle.App 的最小测试实现（RunServerCore 骨架单测专用）：
// 记录 GoBackground 任务名、注册顺序与 RequestShutdown 次数；GoBackground
// 注册后即在独立 goroutine 内执行 fn（与 bootstrap.App 的真实形态一致）。
type fakeRunApp struct {
	ctx          context.Context
	cancel       context.CancelFunc
	shutdowns    atomic.Int64
	bgRegistered chan struct{}
	mu           sync.Mutex
	order        []string
	bgName       string
}

func newFakeRunApp() *fakeRunApp {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeRunApp{ctx: ctx, cancel: cancel, bgRegistered: make(chan struct{})}
}

func (f *fakeRunApp) Context() context.Context { return f.ctx }

func (f *fakeRunApp) AddResource(string, func(context.Context) error) {}

func (f *fakeRunApp) AddResourceTimeout(string, time.Duration, func(context.Context) error) {}

func (f *fakeRunApp) GoBackground(name string, fn func(ctx context.Context)) {
	f.mu.Lock()
	f.bgName = name
	f.order = append(f.order, "goBackground")
	f.mu.Unlock()
	close(f.bgRegistered)
	async.GoSafe(func() { fn(f.ctx) })
}

func (f *fakeRunApp) RequestShutdown() {
	f.mu.Lock()
	f.order = append(f.order, "shutdown")
	f.mu.Unlock()
	f.shutdowns.Add(1)
}

func (f *fakeRunApp) log(ev string) {
	f.mu.Lock()
	f.order = append(f.order, ev)
	f.mu.Unlock()
}

func (f *fakeRunApp) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.order...)
}

func (f *fakeRunApp) backgroundName() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bgName
}

// captureHandler 收集 slog 记录，用于断言骨架日志的级别与文案键。
type srCaptureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *srCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *srCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *srCaptureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *srCaptureHandler) WithGroup(string) slog.Handler      { return h }

func (h *srCaptureHandler) find(level slog.Level, substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level == level && strings.Contains(r.Message, substr) {
			return true
		}
	}
	return false
}

// installSrunCaptureLogger 装一个把日志收进 srCaptureHandler 的全局默认
// logger，用完自动还原；级别显式钉死保证断言可复现（Delegating logger 经
// SetDefault 换代后自动跟随新实现）。
func installSrunCaptureLogger(t *testing.T) *srCaptureHandler {
	t.Helper()
	prev := logx.Default()
	cap := &srCaptureHandler{}
	logx.SetDefault(logx.NewSlogLogger("bootstrap-test",
		logx.WithHandler(cap),
		logx.WithLevel(logx.LevelDebug)))
	t.Cleanup(func() { logx.SetDefault(prev) })
	return cap
}

// waitForCondition 轮询 cond 直到成立或预算耗尽（骨架编排跨多个 goroutine，
// 断言面需要等异步路径收敛）。
func waitForCondition(t *testing.T, budget time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

// baseSpec 返回最小合法 spec：Component/Name 固定 "srv"（日志文案键断言的
// 模板前缀），Run 阻塞在 release 上（fork 类用例由此保证编排体不提前退出）。
type srFixture struct {
	app        *fakeRunApp
	cap        *srCaptureHandler
	release    chan struct{}
	runCalled  chan struct{}
	probeCalls atomic.Int64
	probeGot   chan srProbeCall
	readyCalls atomic.Int64
	readyLog   chan struct{}
}

type srProbeCall struct {
	ctx     context.Context
	timeout time.Duration
}

func newSrunFixture(t *testing.T) *srFixture {
	t.Helper()
	f := &srFixture{
		app:       newFakeRunApp(),
		cap:       installSrunCaptureLogger(t),
		release:   make(chan struct{}),
		runCalled: make(chan struct{}),
		probeGot:  make(chan srProbeCall, 4),
		readyLog:  make(chan struct{}, 4),
	}
	t.Cleanup(f.app.cancel)
	return f
}

func (f *srFixture) spec(mutate func(*ServerRunSpec)) ServerRunSpec {
	spec := ServerRunSpec{
		Component: "srv",
		Name:      "svc",
		Log:       logx.Delegating("bootstrap-serverrun-test"),
		Run: func() error {
			f.app.log("run")
			select {
			case <-f.runCalled:
			default:
				close(f.runCalled)
			}
			<-f.release
			return nil
		},
		OnReady: func(ctx context.Context) {
			f.readyCalls.Add(1)
			f.app.log("onReady")
			f.readyLog <- struct{}{}
		},
		Probe: func(ctx context.Context, probeTimeout time.Duration) error {
			f.probeCalls.Add(1)
			f.probeGot <- srProbeCall{ctx: ctx, timeout: probeTimeout}
			<-f.release
			return nil
		},
	}
	if mutate != nil {
		mutate(&spec)
	}
	return spec
}

// TestRunServerCore_BackgroundTaskName 钉住任务命名：GoBackground 的任务名
// 是 Name+"-run"（与收编前 hertz/kitex 两侧一致）。
func TestRunServerCore_BackgroundTaskName(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) { s.Run = func() error { return nil } })
	RunServerCore(f.app, spec)

	<-f.app.bgRegistered
	if got := f.app.backgroundName(); got != "svc-run" {
		t.Fatalf("background task name = %q, want %q", got, "svc-run")
	}
}

// TestRunServerCore_RunSuccessNoShutdown 钉住成功路径：Run 返回 nil 不触发
// 关机、不产生任何 ERROR。
func TestRunServerCore_RunSuccessNoShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.Run = func() error { f.app.log("run"); close(f.runCalled); return nil }
		s.OnReady = nil
		s.Probe = nil
	})
	RunServerCore(f.app, spec)

	<-f.runCalled
	if got := f.app.shutdowns.Load(); got != 0 {
		t.Fatalf("successful Run must not request shutdown, got %d", got)
	}
	if f.cap.find(slog.LevelError, "server") {
		t.Fatal("successful Run must not log ERROR")
	}
}

// TestRunServerCore_RunErrorRequestsShutdown 钉住 Run 失败分支：Error 日志
// （文案键 "<Component> server stopped with error, requesting shutdown"）+
// RequestShutdown（避免进程无服务地"假活"）。
func TestRunServerCore_RunErrorRequestsShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.OnReady = nil
		s.Probe = nil
		s.Run = func() error { close(f.runCalled); return context.DeadlineExceeded }
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "Run error path did not converge", func() bool {
		return f.app.shutdowns.Load() > 0
	})
	if !f.cap.find(slog.LevelError, "srv server stopped with error, requesting shutdown") {
		t.Fatal("missing ERROR record with the canonical run-error message")
	}
}

// TestRunServerCore_RunPanicRequestsShutdown 钉住 recover 分支：Run panic 被
// 收编为 Error 日志（文案键 "<Component> server start panicked, requesting
// shutdown"）+ RequestShutdown，goroutine 不带着 panic 炸掉进程。
func TestRunServerCore_RunPanicRequestsShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.OnReady = nil
		s.Probe = nil
		s.Run = func() error { close(f.runCalled); panic("simulated netpoll listen panic") }
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "panic path did not request shutdown", func() bool {
		return f.app.shutdowns.Load() > 0
	})
	if !f.cap.find(slog.LevelError, "srv server start panicked, requesting shutdown") {
		t.Fatal("missing ERROR record with the canonical panic message")
	}
}

// TestRunServerCore_ProbeSuccessNoShutdown 钉住探活三分叉的成功叉：Probe 返回
// nil 直接 return——无日志、无关机；归一后的超时原样下发给领域探活体。
func TestRunServerCore_ProbeSuccessNoShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) { s.ProbeTimeout = 3 * time.Second })
	RunServerCore(f.app, spec)

	select {
	case call := <-f.probeGot:
		if call.timeout != 3*time.Second {
			t.Fatalf("probe timeout = %v, want configured 3s", call.timeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("probe goroutine never ran")
	}
	// Run 在探活协程 spawn 后照常执行（并发编排）。
	<-f.runCalled
	close(f.release)
	waitForCondition(t, 2*time.Second, "probe success path did not converge", func() bool {
		return f.probeCalls.Load() == 1 && f.app.shutdowns.Load() == 0
	})
	if f.cap.find(slog.LevelError, "ready probe") {
		t.Fatal("probe success must not log ERROR")
	}
}

// TestRunServerCore_ProbeAbortedInfoNoShutdown 钉住探活三分叉的关停叉（#48）：
// Probe 返回 lifecycle.ErrProbeAborted ⇒ 只记一条 Info（文案键 "<Component>
// ready probe aborted by shutdown"），**不**请求关机——正常关停是预期路径。
func TestRunServerCore_ProbeAbortedInfoNoShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.Probe = func(ctx context.Context, probeTimeout time.Duration) error {
			f.probeCalls.Add(1)
			return lifecycle.ErrProbeAborted
		}
	})
	RunServerCore(f.app, spec)

	<-f.runCalled
	waitForCondition(t, 2*time.Second, "abort Info log never appeared", func() bool {
		return f.cap.find(slog.LevelInfo, "srv ready probe aborted by shutdown")
	})
	waitForCondition(t, 2*time.Second, "abort path did not converge", func() bool {
		return f.probeCalls.Load() == 1
	})
	time.Sleep(100 * time.Millisecond) // 越过三分叉处置窗口，确认零关机请求
	if got := f.app.shutdowns.Load(); got != 0 {
		t.Fatalf("aborted probe must NOT request shutdown (预期路径), got %d", got)
	}
	if f.cap.find(slog.LevelError, "ready probe") {
		t.Fatal("aborted probe must not log ERROR ready probe")
	}
	close(f.release)
}

// TestRunServerCore_ProbeFailureRequestsShutdown 钉住探活三分叉的失败叉：
// 普通 error（探活超时/复核失败）⇒ Error 日志（文案键 "<Component> ready probe
// failed, requesting shutdown"）+ RequestShutdown（按启动失败处置）。
func TestRunServerCore_ProbeFailureRequestsShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.Probe = func(ctx context.Context, probeTimeout time.Duration) error {
			f.probeCalls.Add(1)
			return context.DeadlineExceeded
		}
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "probe failure path did not request shutdown", func() bool {
		return f.app.shutdowns.Load() > 0
	})
	if !f.cap.find(slog.LevelError, "srv ready probe failed, requesting shutdown") {
		t.Fatal("missing ERROR record with the canonical probe-failure message")
	}
	// Run 不受探活失败影响，照常执行（server 启动与关停请求并发，与收编前一致）。
	<-f.runCalled
	close(f.release)
}

// TestRunServerCore_ProbePanicRequestsShutdown 钉住探活 panic 分支（#423）：
// Probe panic 被内联 recover 收编为 Error 日志（文案键 "<Component> ready
// probe panicked, requesting shutdown"，带 name/panic/stack）+ RequestShutdown，
// 与 Run panic 同等按启动失败处置，不落 async.GoSafe 全局出口。
func TestRunServerCore_ProbePanicRequestsShutdown(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.Probe = func(ctx context.Context, probeTimeout time.Duration) error {
			f.probeCalls.Add(1)
			panic("simulated ready probe panic")
		}
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "probe panic path did not request shutdown", func() bool {
		return f.app.shutdowns.Load() > 0
	})
	if !f.cap.find(slog.LevelError, "srv ready probe panicked, requesting shutdown") {
		t.Fatal("missing ERROR record with the canonical probe-panic message")
	}
	<-f.runCalled
	close(f.release)
}

// TestRunServerCore_ProbeTimeoutNormalized 钉住超时归一单源（骨架替代 hertz
// probeTimeoutOrDefault / kitex ReadyProbe 自归一两份平行）：0/缺省下发
// lifecycle.DefaultProbeTimeout（5s）；负值不会走到探活面（宿主映射为
// ProbeDisabled），见 ProbeDisabled 用例。
func TestRunServerCore_ProbeTimeoutNormalized(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) { s.ProbeTimeout = 0 })
	RunServerCore(f.app, spec)

	select {
	case call := <-f.probeGot:
		if call.timeout != lifecycle.DefaultProbeTimeout {
			t.Fatalf("normalized probe timeout = %v, want DefaultProbeTimeout %v", call.timeout, lifecycle.DefaultProbeTimeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("probe goroutine never ran")
	}
	close(f.release)
}

// TestRunServerCore_NoOnReady_NoProbe 钉住默认形态：OnReady 为 nil 时探活面
// 整体不存在（不 spawn 探活协程、不同步回调），与两侧「无 WithOnReady 即无
// 探活」一致。
func TestRunServerCore_NoOnReady_NoProbe(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) { s.OnReady = nil })
	RunServerCore(f.app, spec)

	<-f.runCalled
	close(f.release)
	waitForCondition(t, 200*time.Millisecond, "idle converge", func() bool { return true })
	if got := f.probeCalls.Load(); got != 0 {
		t.Fatalf("probe must not run without OnReady, got %d calls", got)
	}
	if got := f.readyCalls.Load(); got != 0 {
		t.Fatalf("onReady must not be called without OnReady, got %d", got)
	}
	if got := f.app.shutdowns.Load(); got != 0 {
		t.Fatalf("no OnReady must not request shutdown, got %d", got)
	}
}

// TestRunServerCore_ProbeDisabled_BeforeBackgroundSyncOnReady 钉住 hertz 契约
// 位（#129/#132）：禁用探活时 OnReady 在 GoBackground 注册**之前**于调用方
// goroutine 同步执行（RunServerCore 返回时已完成），且探活协程零启动——
// 即使探活目标可建连也不碰（#146「零 dial」语义由领域探活体承接，骨架钉
// 「零 spawn」）。
func TestRunServerCore_ProbeDisabled_BeforeBackgroundSyncOnReady(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.ProbeDisabled = true
		s.ProbeTimeout = -time.Second
		s.ProbeDisabledMsg = "srv ready probe disabled, invoking onReady synchronously before run"
		s.ProbeDisabledBeforeBackground = true
	})
	RunServerCore(f.app, spec)

	// 同步语义：RunServerCore 返回时 onReady 已执行且恰好一次，先于 GoBackground。
	if got := f.readyCalls.Load(); got != 1 {
		t.Fatalf("onReady called %d times synchronously, want 1", got)
	}
	order := f.app.snapshot()
	if len(order) < 2 || order[0] != "onReady" || order[1] != "goBackground" {
		t.Fatalf("order prefix = %v, want [onReady goBackground ...]", order)
	}
	if !f.cap.find(slog.LevelInfo, "srv ready probe disabled, invoking onReady synchronously before run") {
		t.Fatal("missing INFO record with the disabled-probe message")
	}

	// Run 正常启动（后台 goroutine），禁用探活零 spawn、零关机请求。
	<-f.runCalled
	close(f.release)
	time.Sleep(100 * time.Millisecond)
	if got := f.probeCalls.Load(); got != 0 {
		t.Fatalf("disabled probe must not spawn probe goroutine, got %d calls", got)
	}
	if got := f.app.shutdowns.Load(); got != 0 {
		t.Fatalf("disabled probe must not request shutdown, got %d", got)
	}
}

// TestRunServerCore_ProbeDisabled_InGoroutineSyncOnReady 钉住 kitex 契约位：
// 禁用探活时 OnReady 在后台 goroutine 内、Run 之前同步执行（order =
// [goBackground, onReady, run]），panic 由骨架 recover 收编。
func TestRunServerCore_ProbeDisabled_InGoroutineSyncOnReady(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.ProbeDisabled = true
		s.ProbeTimeout = -time.Second
		s.ProbeDisabledMsg = "srv ready (probe disabled, firing before Run)"
	})
	RunServerCore(f.app, spec)

	<-f.readyLog
	waitForCondition(t, 2*time.Second, "Run never observed onReady completion", func() bool {
		order := f.app.snapshot()
		return len(order) >= 3 && order[0] == "goBackground" && order[1] == "onReady" && order[2] == "run"
	})
	if got := f.readyCalls.Load(); got != 1 {
		t.Fatalf("onReady called %d times, want 1", got)
	}
	if !f.cap.find(slog.LevelInfo, "srv ready (probe disabled, firing before Run)") {
		t.Fatal("missing INFO record with the disabled-probe message")
	}
	close(f.release)
	time.Sleep(100 * time.Millisecond)
	if got := f.probeCalls.Load(); got != 0 {
		t.Fatalf("disabled probe must not spawn probe goroutine, got %d calls", got)
	}
	if got := f.app.shutdowns.Load(); got != 0 {
		t.Fatalf("disabled probe must not request shutdown, got %d", got)
	}
}

// TestRunServerCore_ProbeDisabled_OnReadyPanicRecovered 钉住 kitex 契约位的
// panic 语义：goroutine 内同步 onReady panic 由骨架 recover 收编 → Error 日志
// + RequestShutdown；panic 展开使 Run 不再执行（与收编前两侧一致）。
func TestRunServerCore_ProbeDisabled_OnReadyPanicRecovered(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.ProbeDisabled = true
		s.ProbeDisabledMsg = "srv ready (probe disabled, firing before Run)"
		s.OnReady = func(ctx context.Context) { f.readyCalls.Add(1); panic("registration backend exploded") }
		s.Run = func() error {
			f.app.log("run")
			close(f.runCalled)
			return nil
		}
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "onReady panic path did not request shutdown", func() bool {
		return f.app.shutdowns.Load() > 0
	})
	if !f.cap.find(slog.LevelError, "srv server start panicked, requesting shutdown") {
		t.Fatal("onReady panic must take the recover path (ERROR + shutdown)")
	}
	time.Sleep(100 * time.Millisecond)
	select {
	case <-f.runCalled:
		t.Fatal("Run must not execute after synchronous onReady panic unwound the goroutine")
	default:
	}
	close(f.release)
}

// TestRunServerCore_BeforeProbeAbort_SkipsProbeAndRun 钉住 BeforeProbe 缝的
// 中止语义（kitex 端口归属预检）：返回 false ⇒ 探活与 Run 都不执行——
// 调用方须已自行记日志并 RequestShutdown。
func TestRunServerCore_BeforeProbeAbort_SkipsProbeAndRun(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.BeforeProbe = func(ctx context.Context) bool {
			f.app.log("beforeProbe")
			f.app.RequestShutdown()
			return false
		}
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "beforeProbe abort path did not converge", func() bool {
		order := f.app.snapshot()
		return len(order) >= 2 && order[0] == "goBackground" && order[1] == "beforeProbe"
	})
	time.Sleep(100 * time.Millisecond)
	if got := f.probeCalls.Load(); got != 0 {
		t.Fatalf("aborted startup must not spawn probe goroutine, got %d calls", got)
	}
	select {
	case <-f.runCalled:
		t.Fatal("Run must not execute after BeforeProbe abort")
	default:
	}
}

// TestRunServerCore_ProbeCtxDerivedFromAppCtx 钉住 ctx 传递：探活体收到的
// ctx 派生自 app 根 ctx——app 关停即取消（与收编前 probeCtx 口径一致）。
func TestRunServerCore_ProbeCtxDerivedFromAppCtx(t *testing.T) {
	f := newSrunFixture(t)
	var probeCtx context.Context
	spec := f.spec(func(s *ServerRunSpec) {
		s.Probe = func(ctx context.Context, probeTimeout time.Duration) error {
			f.probeCalls.Add(1)
			probeCtx = ctx
			f.probeGot <- srProbeCall{ctx: ctx, timeout: probeTimeout}
			<-f.release
			return nil
		}
	})
	RunServerCore(f.app, spec)

	select {
	case <-f.probeGot:
	case <-time.After(2 * time.Second):
		t.Fatal("probe goroutine never ran")
	}

	f.app.cancel() // app 根 ctx 取消 ⇒ probeCtx 必须随之取消
	select {
	case <-probeCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("probe ctx must be derived from app root ctx (cancelled with it)")
	}
	close(f.release)
}

// TestRunServerCore_ExitBackgroundRunsAfterRecover 钉住 ExitBackground 的
// LIFO 位次（kitex runDone close 时序）：它在 recover 处理（含
// RequestShutdown）**之后**执行——探活协程的 Exited 门在关停请求之后才就绪。
func TestRunServerCore_ExitBackgroundRunsAfterRecover(t *testing.T) {
	f := newSrunFixture(t)
	spec := f.spec(func(s *ServerRunSpec) {
		s.OnReady = nil
		s.Probe = nil
		s.Run = func() error { close(f.runCalled); panic("simulated listen panic") }
		s.ExitBackground = func() { f.app.log("exitBackground") }
	})
	RunServerCore(f.app, spec)

	waitForCondition(t, 2*time.Second, "panic path did not converge", func() bool {
		order := f.app.snapshot()
		return len(order) >= 3 && order[1] == "shutdown" && order[2] == "exitBackground"
	})
}

// TestRunServerCore_SpecMatrix_FailFastAndBranching 表驱动钉住 OnReady 空/非空 ×
// ProbeDisabled true/false × Probe nil/非 nil 全 8 组合（#441）：
//   - OnReady != nil 且探活未禁用而 Probe == nil 是配置缺失，入口 fail-fast
//     panic（与 Run / Log nil 同一构造期纪律）——不再静默跳过整条探活面与
//     OnReady（旧实现会照常 Run、零探活、零回调、无关机，正是「假活」）；
//   - OnReady == nil 时探活面整体不存在：Probe 有无、探活禁否都不 spawn、不回调；
//   - ProbeDisabled 时 OnReady 由骨架同步回调（不走 Probe），Probe 有无均不 spawn；
//   - OnReady != nil 且探活未禁用且 Probe != nil 时探活协程 spawn 且 Run 照常。
func TestRunServerCore_SpecMatrix_FailFastAndBranching(t *testing.T) {
	type want struct {
		panicSubstr string // 非空 ⇒ 入口 fail-fast panic 且 panic 值含该子串
		probeCalls  int64  // 探活协程调用次数
		readyCalls  int64  // OnReady 调用次数
		runCalled   bool   // Run 是否执行（非 fail-fast 组合恒 true）
	}
	cases := []struct {
		name          string
		hasOnReady    bool
		probeDisabled bool
		hasProbe      bool
		want          want
	}{
		{
			name: "no OnReady / probe enabled / nil Probe -> idle",
			want: want{runCalled: true},
		},
		{
			name:     "no OnReady / probe enabled / non-nil Probe -> probe surface absent",
			hasProbe: true,
			want:     want{runCalled: true},
		},
		{
			name:          "no OnReady / probe disabled / nil Probe -> idle",
			probeDisabled: true,
			want:          want{runCalled: true},
		},
		{
			name:          "no OnReady / probe disabled / non-nil Probe -> probe ignored",
			probeDisabled: true,
			hasProbe:      true,
			want:          want{runCalled: true},
		},
		{
			name:          "OnReady / probe enabled / nil Probe -> fail-fast panic",
			hasOnReady:    true,
			probeDisabled: false,
			hasProbe:      false,
			want:          want{panicSubstr: "bootstrap: ServerRunSpec.Probe is required"},
		},
		{
			name:       "OnReady / probe enabled / non-nil Probe -> probe spawns and calls OnReady",
			hasOnReady: true,
			hasProbe:   true,
			want:       want{probeCalls: 1, readyCalls: 1, runCalled: true},
		},
		{
			name:          "OnReady / probe disabled / nil Probe -> sync OnReady, no probe",
			hasOnReady:    true,
			probeDisabled: true,
			want:          want{readyCalls: 1, runCalled: true},
		},
		{
			name:          "OnReady / probe disabled / non-nil Probe -> sync OnReady, probe ignored",
			hasOnReady:    true,
			probeDisabled: true,
			hasProbe:      true,
			want:          want{readyCalls: 1, runCalled: true},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			f := newSrunFixture(t)
			released := false
			release := func() {
				if !released {
					released = true
					close(f.release)
				}
			}
			defer release()

			var onReady func(context.Context)
			if tc.hasOnReady {
				onReady = func(ctx context.Context) {
					f.readyCalls.Add(1)
					f.app.log("onReady")
				}
			}
			spec := f.spec(func(s *ServerRunSpec) {
				s.OnReady = onReady
				s.ProbeDisabled = tc.probeDisabled
				if tc.probeDisabled {
					s.ProbeDisabledMsg = "srv ready (probe disabled, firing before Run)"
					s.ProbeDisabledBeforeBackground = false
				}
				if tc.hasProbe {
					s.Probe = func(ctx context.Context, probeTimeout time.Duration) error {
						f.probeCalls.Add(1)
						if onReady != nil {
							onReady(ctx)
						}
						return nil
					}
				} else {
					s.Probe = nil
				}
				s.Run = func() error {
					f.app.log("run")
					select {
					case <-f.runCalled:
					default:
						close(f.runCalled)
					}
					<-f.release
					return nil
				}
			})

			var recovered any
			func() {
				defer func() { recovered = recover() }()
				RunServerCore(f.app, spec)
			}()

			if tc.want.panicSubstr != "" {
				if recovered == nil {
					t.Fatalf("OnReady set with probe enabled but Probe nil must fail fast at construction; got no panic")
				}
				if got := fmt.Sprint(recovered); !strings.Contains(got, tc.want.panicSubstr) {
					t.Fatalf("fail-fast panic = %q, want substring %q", got, tc.want.panicSubstr)
				}
				time.Sleep(100 * time.Millisecond)
				select {
				case <-f.runCalled:
					t.Fatal("Run must not execute after fail-fast panic")
				default:
				}
				if got := f.probeCalls.Load(); got != 0 {
					t.Fatalf("probe called %d times after fail-fast, want 0", got)
				}
				if got := f.app.shutdowns.Load(); got != 0 {
					t.Fatalf("fail-fast at entry must not request shutdown, got %d", got)
				}
				return
			}
			if recovered != nil {
				t.Fatalf("unexpected panic from RunServerCore: %v", recovered)
			}

			<-f.runCalled
			release()
			waitForCondition(t, 2*time.Second, "matrix case did not converge", func() bool {
				return f.probeCalls.Load() == tc.want.probeCalls && f.readyCalls.Load() == tc.want.readyCalls
			})
			time.Sleep(100 * time.Millisecond)
			if got := f.probeCalls.Load(); got != tc.want.probeCalls {
				t.Fatalf("probe calls = %d, want %d", got, tc.want.probeCalls)
			}
			if got := f.readyCalls.Load(); got != tc.want.readyCalls {
				t.Fatalf("OnReady calls = %d, want %d", got, tc.want.readyCalls)
			}
			if got := f.app.shutdowns.Load(); got != 0 {
				t.Fatalf("matrix case must not request shutdown, got %d", got)
			}
		})
	}
}

// TestRunServerCore_NilSpecFieldsPanics 钉住构造期 fail-fast（仓红线）：Run /
// Log 为 nil 是骨架直接消费方的编程错误，入口即 panic。
func TestRunServerCore_NilSpecFieldsPanics(t *testing.T) {
	cases := []struct {
		name string
		spec func() ServerRunSpec
	}{
		{"nil Run", func() ServerRunSpec {
			return ServerRunSpec{Component: "srv", Name: "svc", Log: logx.Delegating("t")}
		}},
		{"nil Log", func() ServerRunSpec {
			return ServerRunSpec{Component: "srv", Name: "svc", Run: func() error { return nil }}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("invalid spec must fail fast at construction")
				}
			}()
			RunServerCore(newFakeRunApp(), tc.spec())
		})
	}
}
