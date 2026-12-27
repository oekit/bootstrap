package healthz

import (
	"context"
	"strings"
	"testing"
)

// TestHandleNilCtx 钉住 nil ctx 兜底归一：Handle(ctx) 在注册了 check 且
// 超时开启（默认 5s）时执行 context.WithTimeoutCause(ctx, ...)，传 nil
// 直接 panic「cannot create context from nil parent」——健康探针入口不应
// 因 nil ctx 崩溃。修复后：按 Background 兜底正常执行，返回 200 + "ok"，
// 且 check 拿到非 nil ctx。
func TestHandleNilCtx(t *testing.T) {
	reset()
	t.Cleanup(reset)

	RegisterCheck("db", func(ctx context.Context) error {
		if ctx == nil {
			t.Error("check got nil ctx, want non-nil fallback ctx")
		}
		return nil
	})

	status, body := Handle(nil) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	if status != 200 {
		t.Fatalf("status = %d, want 200 (body=%s)", status, body)
	}
	if !strings.Contains(body, `"status":"ok"`) {
		t.Fatalf("body = %s, want status:ok", body)
	}
}
