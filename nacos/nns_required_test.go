package nacos

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/bootstrap"
	"github.com/oekit/core/lifecycle"
	"github.com/oekit/nns"
	registry "github.com/oekit/registry"
	nacospkg "github.com/oekit/registry/nacos"
)

// registerFailingClient 包装 fakeNNSClient，让 Register 恒失败并记录尝试次数
// （nns#77 的注册失败场景）。
type registerFailingClient struct {
	fakeNNSClient
	regErr     error
	registered atomic.Int32
}

func (f *registerFailingClient) Register(_ context.Context, _ int, _ ...registry.RegisterOptionFunc) error {
	f.registered.Add(1)
	return f.regErr
}

// withFailingRegisterNNS 安装「Init 成功、Register 失败」的 fake 并注册还原。
func withFailingRegisterNNS(t *testing.T, regErr error) *registerFailingClient {
	t.Helper()
	fake := &registerFailingClient{regErr: regErr}
	orig := newNNSClient
	newNNSClient = func(_ nacospkg.Bootstrap, _ ...nns.NNSOption) nnsClient { return fake }
	t.Cleanup(func() { newNNSClient = orig })
	return fake
}

// TestNNSComponent_RequiredRegisterFail_ShutsDown 钉住 nns#77：Required=true 时
// 注册失败（Ready 之后的延迟动作）必须 fail-fast 中止启动（App.Fail：cancel +
// 错误上抛，#133）——此前只打 ERROR 并置 PhaseFailed，强依赖服务在未注册状态下继续跑（假活）。
func TestNNSComponent_RequiredRegisterFail_ShutsDown(t *testing.T) {
	fake := withFailingRegisterNNS(t, errors.New("nacos unreachable"))
	comp := newTestComponent()
	comp.Required = true

	mgr := lifecycle.New(2 * time.Second)
	app := bootstrap.NewApp(mgr)
	if err := comp.Init(context.Background(), app, mgr); err != nil {
		t.Fatalf("Init: %v", err)
	}

	app.Ready()

	// 等 Register 被尝试并失败
	deadline := time.After(3 * time.Second)
	for fake.registered.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("Register not attempted after Ready")
		case <-time.After(10 * time.Millisecond):
		}
	}

	// fail-fast：根 ctx 被 App.Fail 取消（userFn 因此解除阻塞、
	// 走优雅关停——启动语境下即中止启动）
	select {
	case <-app.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("Required=true + Register 失败未触发 fail-fast 关停（强依赖未 fail-fast）")
	}

	if st := comp.RegistrationState(); st == nil || st.Phase != PhaseFailed {
		t.Fatalf("注册失败后状态应为 PhaseFailed, got %+v", st)
	}

	mgr.Shutdown(context.Background())
}

// TestNNSComponent_RequiredBackgroundRejected_ClosesClient 回归：Required +
// 关停竞态拒绝后台注册（TryGoBackground 返回 ErrAppClosed）时，旧实现
// closer 挂在拒绝分支之后，Init 直接返回错误导致 nns-client closer 未挂载、
// 客户端泄漏。钉住 closer 在 TryGoBackground 之前注册：关停/回滚收敛到
// PhaseFinal 时仍调用 Close。
func TestNNSComponent_RequiredBackgroundRejected_ClosesClient(t *testing.T) {
	fake := withFakeNNS(t)
	comp := newTestComponent()
	comp.Required = true

	mgr := lifecycle.New(2 * time.Second)
	app := bootstrap.NewApp(mgr)

	// 模拟关停竞态：让 Shutdown 卡在 PhasePreClose，此时 app.closing 已置位
	// （cancel job 已执行）但 Shutdown 尚未完成，后续注册的 PhaseFinal
	// closer 会被本次关停的收敛循环补齐执行。
	holdEntered := make(chan struct{})
	releaseHold := make(chan struct{})
	mgr.AddInPhase(lifecycle.PhasePreClose, "hold-shutdown", func(context.Context) error {
		close(holdEntered)
		<-releaseHold
		return nil
	}, 0)

	shutdownDone := make(chan struct{})
	go func() {
		mgr.Shutdown(context.Background())
		close(shutdownDone)
	}()
	select {
	case <-app.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not start")
	}
	select {
	case <-holdEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not reach PhasePreClose hold")
	}

	err := comp.Init(context.Background(), app, mgr)
	if err == nil {
		t.Fatal("Required + TryGoBackground rejection should return error")
	}

	close(releaseHold)
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not complete after releasing hold")
	}

	if n := fake.closeCount(); n != 1 {
		t.Fatalf("nns client Close called %d times, want 1 (closer must be registered before TryGoBackground rejection)", n)
	}
}

// TestNNSComponent_RequiredRegisterFail_SoftDependency_KeepsRunning 对照组：
// Required=false（软依赖）时注册失败只记 ERROR + PhaseFailed，不触发关停
// （既有软降级语义不变）。
func TestNNSComponent_RequiredRegisterFail_SoftDependency_KeepsRunning(t *testing.T) {
	fake := withFailingRegisterNNS(t, errors.New("nacos unreachable"))
	comp := newTestComponent() // Required 默认 false

	mgr := lifecycle.New(2 * time.Second)
	app := bootstrap.NewApp(mgr)
	if err := comp.Init(context.Background(), app, mgr); err != nil {
		t.Fatalf("Init: %v", err)
	}

	app.Ready()

	deadline := time.After(3 * time.Second)
	for fake.registered.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("Register not attempted after Ready")
		case <-time.After(10 * time.Millisecond):
		}
	}

	// 软依赖：不关停，根 ctx 保持活跃
	select {
	case <-app.Context().Done():
		t.Fatal("Required=false 时注册失败不应触发 fail-fast 关停（软依赖语义被破坏）")
	case <-time.After(200 * time.Millisecond):
	}

	// #220 同族：registered 自增在 Register 入口、PhaseFailed 在 Register
	// 返回 + ERROR 日志之后才落——固定余量后的一次性断言是同族 flake 温床，
	// 与 nns_abandon_test 同口径改 eventual 轮询。
	waitPhaseFailed(t, comp)

	mgr.Shutdown(context.Background())
}
