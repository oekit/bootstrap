package healthz

import (
	"testing"
	"time"
)

// harvestTestResult 是 Harvest 单测用的通用结果形态（非 healthz 的
// checkResult——单测直接驱动泛型骨架，钉住它是两仓共用的单源而非
// healthz 专属实现）。
type harvestTestResult struct {
	name string
	idx  int
}

// TestHarvest_DrainBeforeTimeoutLabel（bootstrap#254 确定性回归的 helper 级
// 形态）：deadline 与结果通道同时就绪时，修复前 select 抢到 timer 分支会把
// 已投递的完成结果漏记成超时（成功 check 假摘流、body 不确定）。收割前
// 两者已同时就绪是最恶劣的交错——排空必须发生在补记之前，跑多少轮都不
// 允许出现 onTimeout。
func TestHarvest_DrainBeforeTimeoutLabel(t *testing.T) {
	const n = 3
	for iter := 0; iter < 200; iter++ {
		ch := make(chan harvestTestResult, n)
		for i := 0; i < n; i++ {
			ch <- harvestTestResult{name: "ok", idx: i}
		}
		deadline := make(chan time.Time)
		close(deadline) // 与 ch 同时就绪：最恶劣交错

		delivered := map[int]bool{}
		var timedOut []int
		Harvest(n, ch, deadline,
			func(r harvestTestResult) int {
				delivered[r.idx] = true
				return r.idx
			},
			func(i int) { timedOut = append(timedOut, i) },
		)

		if len(delivered) != n || len(timedOut) != 0 {
			t.Fatalf("iter %d: 已就绪结果被误杀成超时——delivered=%v timedOut=%v（#254 排空缺失）",
				iter, delivered, timedOut)
		}
	}
}

// TestHarvest_RealTimeoutCallsOnTimeout：排空只救「已到齐」的结果——未返回
// 的下标仍须逐个回调 onTimeout（硬截止语义不变），且已就绪的结果原样投递。
func TestHarvest_RealTimeoutCallsOnTimeout(t *testing.T) {
	ch := make(chan harvestTestResult, 2)
	ch <- harvestTestResult{name: "done", idx: 0}
	deadline := make(chan time.Time)
	close(deadline)

	var got []int
	var timedOut []int
	Harvest(2, ch, deadline,
		func(r harvestTestResult) int {
			got = append(got, r.idx)
			return r.idx
		},
		func(i int) { timedOut = append(timedOut, i) },
	)

	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("已就绪结果必须原样投递, got=%v", got)
	}
	if len(timedOut) != 1 || timedOut[0] != 1 {
		t.Fatalf("排空后仍未返回的下标必须补记超时, timedOut=%v", timedOut)
	}
}

// TestHarvest_NilDeadlineWaitsAll：deadline 为 nil 时无超时——收满 n 条才
// 返回、onTimeout 永不调用（hertz/health 禁用总超时的路径走此形态）。
func TestHarvest_NilDeadlineWaitsAll(t *testing.T) {
	ch := make(chan harvestTestResult, 2)
	ch <- harvestTestResult{name: "a", idx: 0}
	ch <- harvestTestResult{name: "b", idx: 1}

	delivered := map[int]bool{}
	Harvest(2, ch, nil,
		func(r harvestTestResult) int {
			delivered[r.idx] = true
			return r.idx
		},
		func(i int) { t.Fatalf("nil deadline 下 onTimeout 不应被调用: %d", i) },
	)

	if len(delivered) != 2 {
		t.Fatalf("nil deadline 必须收满全部结果, delivered=%v", delivered)
	}
}

// TestHarvest_LateSendAfterTimeoutDoesNotBlock：ch 缓冲容量 = n 的契约下，
// 超时收割返回后迟到的发送方不阻塞、不泄漏 goroutine（补记 timeout 的
// 槽位留着接迟到结果）。
func TestHarvest_LateSendAfterTimeoutDoesNotBlock(t *testing.T) {
	ch := make(chan harvestTestResult, 2) // 容量 = n
	deadline := make(chan time.Time)
	close(deadline)

	var timedOut []int
	Harvest(2, ch, deadline,
		func(r harvestTestResult) int { return r.idx },
		func(i int) { timedOut = append(timedOut, i) },
	)
	if len(timedOut) != 2 {
		t.Fatalf("两条都未就绪, timedOut=%v", timedOut)
	}

	sent := make(chan struct{})
	go func() {
		ch <- harvestTestResult{name: "late", idx: 0} // 迟到发送：缓冲内不阻塞
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("迟到发送被阻塞：ch 缓冲容量必须 = n（否则泄漏 goroutine）")
	}
}
