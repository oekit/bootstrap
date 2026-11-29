package bootstrap

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oekit/core/lifecycle"
	pkgerrors "github.com/oekit/pkg/errors"
)

// 资源表并入 lifecycle.Manager 后的对齐性钉子（#178 治本落地，治理审计
// 2026-11-28 §三-D4）：原 runCloserWithBudget 的三分支语义改由
// Manager per-job 机制 + detachedBudgetCloser 承载，钉子随之迁移到
// 「经 App API 注册 → mgr.Shutdown 执行」的合并链路上。
//
// TestApp_AddResourceTimeout_AlignsDetachedBudget 钉住并入后仍成立的三条
// 隔离承诺：
//
//  1. panic 隔离且身份保留：closer panic 经 Manager 的 per-closer recover
//     收编为 *pkgerrors.PanicError（errors.Is/As 可穿透，#182；Manager 侧
//     栈与身份的同类承诺见 pkg#381）；
//  2. timeout > 0：预算自持（detachedBudgetCloser 从 Background 派生）——
//     已取消的 Shutdown ctx 不得截断预算化 closer（#135 与 Manager 原生
//     AfterFunc 传播的刻意分歧，本钉子防「对齐」回退）；
//  3. timeout <= 0：透传语义——closer 收到的 ctx 携带 Shutdown ctx 的取消
//     （Manager 原生口径）。
func TestApp_AddResourceTimeout_AlignsDetachedBudget(t *testing.T) {
	// 1) panic 隔离 + 身份保留（经合并链路：AddResource → PhaseClose →
	//    Manager per-job recover → mgr.Errors()）
	mgr := lifecycle.New(2 * time.Second)
	app := NewApp(mgr)
	sentinel := errors.New("teardown panic sentinel")
	app.AddResource("boom", func(context.Context) error {
		panic(sentinel)
	})
	mgr.Shutdown(context.Background())
	errs := mgr.Errors()
	if len(errs) == 0 {
		t.Fatal("closer panic 应转为关闭错误进 mgr.Errors()（#132/#178）")
	}
	var perr *pkgerrors.PanicError
	if !errors.As(errs[0], &perr) {
		t.Fatalf("panic 应转为 *pkgerrors.PanicError（#178/#182 对齐 Manager per-closer recover）, got %T: %v", errs[0], errs[0])
	}
	if !errors.Is(errs[0], sentinel) {
		t.Fatalf("panic(err) 的错误身份应保留（#182）, got %v", errs[0])
	}
	if len(perr.Stack) == 0 {
		t.Fatal("PanicError 应携带 panic 现场栈")
	}
	if !strings.Contains(errs[0].Error(), "boom") {
		t.Fatalf("panic 错误应带资源名（Manager 按任务名包装）, got %v", errs[0])
	}

	// 2) timeout>0：预算自持——Shutdown ctx 已取消，closer 的 ctx 仍活满
	//    自有预算（30ms 工作 < 80ms 预算）
	mgr2 := lifecycle.New(2 * time.Second)
	app2 := NewApp(mgr2)
	app2.AddResourceTimeout("independent", 80*time.Millisecond, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err() // parent 取消若被传播会走这里（#135 回退形态）
		case <-time.After(30 * time.Millisecond):
			return nil // 预算自持时正常走这里
		}
	})
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr2.Shutdown(parent)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("预算化 closer 挂死")
	}
	if errs2 := mgr2.Errors(); len(errs2) != 0 {
		t.Fatalf("预算化 closer 被已取消的 Shutdown ctx 截断（#135 分歧面被回退）, got %v", errs2)
	}

	// 3) timeout<=0：透传——closer 的 ctx 携带 Shutdown ctx 取消（Manager
	//    原生父取消传播口径，与 runCloserWithBudget 时代的透传分支同语义）
	mgr3 := lifecycle.New(2 * time.Second)
	app3 := NewApp(mgr3)
	app3.AddResource("passthrough", func(ctx context.Context) error {
		return ctx.Err()
	})
	pctx, pcancel := context.WithCancel(context.Background())
	pcancel()
	mgr3.Shutdown(pctx)
	errs3 := mgr3.Errors()
	if len(errs3) == 0 || !errors.Is(errs3[0], context.Canceled) {
		t.Fatalf("timeout<=0 应透传 Shutdown ctx 取消, got %v", errs3)
	}
}

// TestApp_PhaseOrders_InterleavedRegistration 钉住阶段窗口的结构性保证（原
// TestDrainClosers_FIFOAndLIFOOrders 的合并面重写）：钩子与资源的注册彼此
// 交错时，执行序仍只由阶段决定——钩子（PhasePreClose）全部先于资源
// （PhaseClose），钩子间 FIFO、资源间 LIFO。顺序由 Manager 的阶段结构保证，
// 不再依赖 App 私有队列的排空时序。
func TestApp_PhaseOrders_InterleavedRegistration(t *testing.T) {
	mgr := lifecycle.New(2 * time.Second)
	app := NewApp(mgr)

	var mu sync.Mutex
	var order []string
	record := func(e string) {
		mu.Lock()
		order = append(order, e)
		mu.Unlock()
	}

	// 注册序刻意交错：hook-1, res-1, hook-2, res-2
	app.AddPreCloseHook("hook-1", func(context.Context) error { record("hook-1"); return nil })
	app.AddResource("res-1", func(context.Context) error { record("res-1"); return nil })
	app.AddPreCloseHook("hook-2", func(context.Context) error { record("hook-2"); return nil })
	app.AddResource("res-2", func(context.Context) error { record("res-2"); return nil })

	done := make(chan struct{})
	go func() {
		mgr.Shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown 挂死")
	}

	want := []string{"hook-1", "hook-2", "res-2", "res-1"}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != len(want) {
		t.Fatalf("执行序 = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("执行序 = %v, want %v（阶段窗口不得随注册交错漂移）", order, want)
		}
	}
}
