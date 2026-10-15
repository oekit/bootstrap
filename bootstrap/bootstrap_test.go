package bootstrap

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestRun_RequiresServiceName 验证 ServiceName 为空时返回 error 而非调用 os.Exit。
// 修复前 Run 在此场景直接 os.Exit(1)，无法测试。
func TestRun_RequiresServiceName(t *testing.T) {
	err := Run(Config{}, func(app *App) error { return nil })
	if err == nil {
		t.Fatal("expected error for empty ServiceName, got nil")
	}
}

// TestRun_UserFnErrorPropagates 验证 userFn 返回的错误不会被吞掉。
func TestRun_UserFnErrorPropagates(t *testing.T) {
	cfg := Config{ServiceName: "test-svc", ShutdownTimeout: 100 * time.Millisecond}
	err := Run(cfg, func(app *App) error {
		return errors.New("user fn failed")
	})
	if err == nil {
		t.Fatal("expected error from userFn, got nil")
	}
}

// TestRun_SuccessReturnsNil 验证正常流程返回 nil。
func TestRun_SuccessReturnsNil(t *testing.T) {
	cfg := Config{ServiceName: "test-svc", ShutdownTimeout: 100 * time.Millisecond}
	err := Run(cfg, func(app *App) error {
		return nil
	})
	if err != nil {
		t.Errorf("expected nil error on success, got %v", err)
	}
}

// 占位：避免未使用 import 警告（context 在未来扩展中使用）
var _ = context.Background
