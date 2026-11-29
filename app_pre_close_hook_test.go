package bootstrap

// AddPreCloseHook 关停边界的回归测试（资源表并入 lifecycle.Manager 后重写，
// 治理审计 2026-11-28 §三-D4）：钩子以 lifecycle.PhasePreClose 阶段任务入队，
// 执行引擎单源于 Manager——旧 #186 的「队列收敛后注册 = 永不执行 + 打
// ERROR」面不复存在，代之以 Manager 的收敛语义（core#116 口径）：关停进行
// 中注册的钩子不被静默漏调，窗未轮到按位次补齐、窗已过尽早补跑。
import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/oekit/core/lifecycle"
)

// TestApp_AddPreCloseHook_BeforeResources 钉住 #168 的窗口契约（结构面）：
// 前置钩子按注册顺序执行、且都在资源关闭之前（drain 之后）——flush 型钩子
// 的依赖资源此刻仍在位。
func TestApp_AddPreCloseHook_BeforeResources(t *testing.T) {
	mgr := lifecycle.New(2 * time.Second)
	app := NewApp(mgr)

	var mu sync.Mutex
	var order []string
	record := func(e string) {
		mu.Lock()
		order = append(order, e)
		mu.Unlock()
	}

	app.AddPreCloseHook("hook-1", func(context.Context) error { record("hook-1"); return nil })
	app.AddPreCloseHook("hook-2", func(context.Context) error { record("hook-2"); return nil })
	app.AddResource("res-1", func(context.Context) error { record("res-1"); return nil })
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

	// 钩子 FIFO（注册序）+ 资源 LIFO（注册逆序），且钩子全部先于资源。
	want := []string{"hook-1", "hook-2", "res-2", "res-1"}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != len(want) {
		t.Fatalf("执行序 = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("执行序 = %v, want %v（#168：钩子必须先于资源关闭且按注册序）", order, want)
		}
	}
}

// TestApp_AddPreCloseHook_DuringHookExecutionStillRuns 钉住收敛语义（原
// TestApp_AddPreCloseHookDuringClosePhaseStillRuns 的结构化重写）：钩子执行
// 期间新注册的钩子被 Manager 收敛补齐执行（PhasePreClose 窗未轮到按位次
// 补齐），不静默漏调。
func TestApp_AddPreCloseHook_DuringHookExecutionStillRuns(t *testing.T) {
	mgr := lifecycle.New(2 * time.Second)
	app := NewApp(mgr)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var secondRan bool
	var mu sync.Mutex
	app.AddPreCloseHook("first", func(context.Context) error {
		close(firstStarted)
		<-releaseFirst
		return nil
	})

	go func() {
		// 第二个钩子在第一个钩子执行期间（钩子窗进行中）注册。
		<-firstStarted
		app.AddPreCloseHook("second", func(context.Context) error {
			mu.Lock()
			secondRan = true
			mu.Unlock()
			return nil
		})
		close(releaseFirst)
	}()

	done := make(chan struct{})
	go func() {
		mgr.Shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown 挂死：钩子窗进行中的钩子注册应被收敛轮次补齐")
	}
	mu.Lock()
	defer mu.Unlock()
	if !secondRan {
		t.Fatal("钩子窗进行中注册的钩子被漏调（Manager 收敛语义回归）")
	}
}

// TestApp_AddPreCloseHook_RegisteredDuringCloseRunsASAP 钉住并入后的新语义
// （原 #186「窗过即永不执行 + ERROR」面的替代）：资源关闭已开始后注册的
// 钩子按「尽早补跑」执行——Manager 不静默丢任务（core#116），代价是补跑
// 时依赖资源可能已部分关闭（godoc 已声明运行期注册是兜底而非契约）。
// 结构钉子：补跑点在「注册它的资源 closer 完成」之后、下一个资源 closer
// 之前（PhasePreClose 序位仍高于 PhaseClose 剩余任务）。
func TestApp_AddPreCloseHook_RegisteredDuringCloseRunsASAP(t *testing.T) {
	mgr := lifecycle.New(2 * time.Second)
	app := NewApp(mgr)

	var mu sync.Mutex
	var order []string
	record := func(e string) {
		mu.Lock()
		order = append(order, e)
		mu.Unlock()
	}

	app.AddPreCloseHook("early", func(context.Context) error { record("early"); return nil })
	// 注册序 [res-1, res-2] ⇒ LIFO 执行 res-2 → res-1；late 在 res-1 执行
	// 期内注册（此时 PreClose 窗已过、Close 窗进行中）。
	app.AddResource("res-1", func(context.Context) error {
		record("res-1")
		app.AddPreCloseHook("late", func(context.Context) error { record("late"); return nil })
		return nil
	})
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

	// late 必须被执行（不静默漏调），且紧跟 res-1、先于其后的任务。
	want := []string{"early", "res-2", "res-1", "late"}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != len(want) {
		t.Fatalf("执行序 = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("执行序 = %v, want %v（窗过注册的钩子应尽早补跑、不静默漏调）", order, want)
		}
	}
}
