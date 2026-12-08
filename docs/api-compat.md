# API 兼容策略与生命周期分级

> **口径单源**：三档分级、breaking 定义、`since` 复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。
>
> 写给两拨人：**消费方开发者**——升级 bootstrap 前想知道「哪些包敢随便升、
> 哪些要读 CHANGELOG」；**改本仓的维护者与 AI 代理**——想改一个包之前先知道
> 「这个级别允许我改什么」。
>
> 本文件是 `api-lifecycle.yaml` 清单的**口径书**：分级的语义在这里定义，清单
> 登记事实，机器门禁保证两边不漂。三者缺一不可——只有文档没有清单，分级半年
> 后漂移；只有清单没有文档，「什么算 breaking」没有裁决依据。

## 三档分级

| 级别 | 承诺什么 | 消费方该怎么用 |
|---|---|---|
| **Stable** | 同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为 Experimental + 公告）再改 | 可以直接升级；升 minor 时读 CHANGELOG 的 BREAKING 段 |
| **Experimental** | 可随时改、删、拆，不承诺任何兼容；升级风险自负 | 锁版本；用到就包一层自己的适配层 |
| **Deprecated** | 本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段 | 立刻迁到 replacement，别等删 |

**降级是承诺的兑现方式，不是违约**：一个 Stable 包要改坏行为时，正确做法是
先降为 Experimental 并在 CHANGELOG 公告，而不是直接改——直接改才是违约。

## 什么算 breaking

```
breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号
```

不算 breaking（additive 允许）：新增导出符号、新增方法（零值默认实现）、
新增错误值、等价内部实现替换、不改变可观测语义的性能优化。

算 breaking：已有导出符号改签名、改可观测语义（错误分类、并发序、关停序、
探活超时默认值等）、删导出符号、改默认值。

## 本仓承诺

| 模块 | module 路径 | 清单 | 当前承诺面 |
|---|---|---|---|
| 根模块 | `github.com/oekit/bootstrap` | `api-lifecycle.yaml` | `.`、`healthz` 两个生产包 |
| nacos | `github.com/oekit/bootstrap/nacos` | `nacos/api-lifecycle.yaml` | 根包 `.` 一个生产包 |
| obs | `github.com/oekit/bootstrap/obs` | `obs/api-lifecycle.yaml` | 根包 `.` 一个生产包 |

三个模块**各自独立成册**：nacos / obs 是嵌套模块（自带 `go.mod`、自己的
module 路径与 `nacos/vX.Y.Z`、`obs/vX.Y.Z` tag 线），Go 的嵌套模块规则决定了
父模块的 import 图到不了它们。把它们的包登记进根模块清单，等于给不属于根模块
的 import 路径写兼容承诺 ⇒ 根模块清单**只**登记 `.` 与 `healthz`。

当前无 Deprecated 包，也无符号级退役登记（三个清单的 `symbols` 段均为空）。

## 分级依据

定级不靠拍脑袋，逐包核两把尺：**实测下游消费方** + **历史 breaking 次数**。

- 消费方为零（或只有示例仓）且无既有承诺的包一律 Experimental——「已上架
  待取货」的件先标明不承诺兼容，有生产下游接手时再转 Stable；
- 有真实生产下游且判据面已定型的包转 Stable；破坏性变更已完成对外公告、
  此后导出面未再动是「定型」的判据。

实测口径：oekit 工作区（矩阵各仓的公共父目录）内逐仓扫 HEAD 源码的
`github.com/oekit/bootstrap` 及子包 import（排除 bootstrap 自身与 `.git`；
计数单位 = 消费方仓数 + import 文件数）。本次结果：

| 包 | 级别 | 消费方 | 定级要点 |
|---|---|---|---|
| bootstrap `.` | Stable | 3 仓 / 5 文件（hertz、kitex、kitex-examples） | v0.9.0 的 `WorkerManager.Close` 签名对齐是最后一轮 breaking；v0.9.1 仅 additive，承诺自 v0.9.1 起 |
| `healthz` | Stable | 1 仓 / 1 文件（hertz/health） | v0.8–v0.9 无导出面破坏；v0.7.9 仅移除测试专用 API，v0.9.1 新增 Harvest/ErrTotalTimeout 为 additive |
| nacos `.` | Experimental | 1 仓 / 1 文件（kitex-examples，示例仓） | 无生产下游接手；v0.3.0 后导出面未再破坏，待生产消费方验证 |
| obs `.` | Experimental | 1 仓 / 1 文件（kitex-examples，示例仓） | 全量无 BREAKING，但无生产下游接手 |

`since` 记**当前级别承诺**的起点，不追溯包诞生版本：两个根包与 nacos/obs 虽
自 v0.5.0 / nacos/v0.2.0 / obs/v0.2.0 已存在，但此前没有级别承诺，本次首次
成册，since 分别记 v0.9.1 / v0.3.27 / v0.2.28。

## 门禁怎么跑

```bash
# 从治理仓取判据脚本并跑（CI 同款）
cd matrix-tools
python3 scripts/api_lifecycle_gate.py --repo ../bootstrap
python3 scripts/api_lifecycle_gate.py --repo ../bootstrap/nacos
python3 scripts/api_lifecycle_gate.py --repo ../bootstrap/obs
```

CI 的 `api-lifecycle` job 按 `data/matrix_tools_ref` 声明的**不可变 SHA**取判据
脚本（与伞仓 `oekit/oekit`、`logx`、`concurrency` 同一套范式）——判据源不随
matrix-tools 的 main 漂移。