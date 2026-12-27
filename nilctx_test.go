package bootstrap

import (
	"context"
	"testing"
	"time"
)

// TestNewWorkerManagerNilCtx 钉住 nil ctx 兜底归一：NewWorkerManager(ctx) 构造期
// 以 context.WithCancel(ctx) 派生根 ctx，传 nil 直接 panic「cannot create context
// from nil parent」——导出入口传 nil ctx 应当是 Background 兜底，而不是进程崩溃。
// 修复后：构造成功，AddOnce 注册的任务能拿到非 nil ctx 并正常执行，Close 正常返回。
func TestNewWorkerManagerNilCtx(t *testing.T) {
	wm := NewWorkerManager(nil) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if wm == nil {
		t.Fatal("NewWorkerManager(nil) = nil")
	}

	ran := make(chan struct{})
	if err := wm.AddOnce("nilctx-once", func(ctx context.Context) {
		if ctx == nil {
			t.Error("task got nil ctx, want non-nil fallback ctx")
		}
		close(ran)
	}); err != nil {
		t.Fatalf("AddOnce: %v", err)
	}

	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("AddOnce task did not run within 2s")
	}

	if err := wm.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
