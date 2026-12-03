package healthz

import "time"

// Harvest 是「结果通道 + deadline 收割」骨架的单源实现（第七轮审计 Lane3
// 条目6 收编，bootstrap#254 排空语义的权威形态）：hertz/health 的
// harvestTimed 是本函数的消费薄壳——select / 非阻塞排空 / 补记 timeout
// 只存在这一份，改收割语义只改这里，但两仓的 #254 回归
// （healthz_deadline_race_test 与 hertz/health/harvest_test）须同时跑绿。
//
// 契约：
//   - 前置：n 个生产方各向 ch 恰好投递一次；ch 缓冲容量 = n，迟到发送
//     不阻塞、不泄漏 goroutine。
//   - deadline 为 nil 时无超时：收满 n 条才返回，onTimeout 永不调用
//     （onTimeout 仅在 deadline 可能就绪时必须非 nil）。
//   - deliver 在每条结果被读到时调用（含超时后的非阻塞排空），返回该
//     结果的下标（必须 ∈ [0,n)）——failures/degraded map 与 results
//     数组的组装全在回调侧，本函数只管「收哪条、何时停、谁没交卷」。
//   - deadline 与 ch 同时就绪时 select 按均匀伪随机选分支：抢到 deadline
//     不代表结果没到——必须先**非阻塞排空**再给未返回的下标补记
//     timeout（bootstrap#254：漏排空会把已完成 check 误杀成超时——成功
//     假摘流、同一份代码在不同调度下产出不确定 body）。排空之后才到达
//     的结果才是真超时。
func Harvest[T any](n int, ch <-chan T, deadline <-chan time.Time, deliver func(T) int, onTimeout func(int)) {
	delivered := make([]bool, n)
	for remaining := n; remaining > 0; {
		select {
		case r := <-ch:
			delivered[deliver(r)] = true
			remaining--
		case <-deadline:
		drain:
			for {
				select {
				case r := <-ch:
					delivered[deliver(r)] = true
				default:
					break drain
				}
			}
			for i := range delivered {
				if !delivered[i] {
					onTimeout(i)
				}
			}
			return
		}
	}
}
