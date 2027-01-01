# Changelog — oekit/bootstrap/nacos

由 oekit/bootstrap v0.3.0 拆分而来。

## [v0.3.30] — 2027-01-01

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.29] — 2026-12-23

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.28] — 2026-12-08

- 依赖地板追平：github.com/oekit/nns v0.14.1 + github.com/oekit/nns/nacos v0.2.0 + github.com/oekit/pkg v0.73.0——修掉已发布产物地板过旧、与 nns v0.14.x 组合编译失败（nns v0.14.0 起 `ProviderFunc` 的 `sdkClosers` 升格 `[]func() error`，而 nns/nacos v0.1.0 仍是旧签名 `[]func()` ⇒ 下游 `go get` 该组合直接编译不过）（matrix-tools#406）

关联问题单：matrix-tools#406。

## [v0.3.27] — 2026-11-30

- refactor(nacos): newNNSClient 缝迁 `nnsnacos.New`（bootstrap/nacos#325）——上游 nns v0.12.0 **BREAKING**（nns#289，治理审计 §1.2）：`nns.New`（Nacos 焊死的门面构造）迁入嵌套模块 github.com/oekit/nns/nacos。唯一焊点一行迁移，缝签名不变（`nns.NNSOption` 留 nns 根包，3 处测试缝替换零改动）；`WithNNS/WithRequiredNNS` 对外 API 零变化。依赖：github.com/oekit/nns v0.12.0 + 新增 github.com/oekit/nns/nacos v0.1.0。**发布顺序**：本版须在 nns v0.12.0 / nns/nacos v0.1.0 tag 之后发（go.sum 随 tidy 刷新）。

关联问题单：bootstrap/nacos#325。

## [v0.3.26] — 2026-11-29

- 跟随 bootstrap v0.7.16 发版（release_train 嵌套 train）（bootstrap#312）

关联问题单：bootstrap#312。

## [v0.3.25] — 2026-11-15

- 跟随 bootstrap v0.7.12 发版（release_train 嵌套 train）（bootstrap#253、bootstrap#254、bootstrap#255、bootstrap#256）

关联问题单：bootstrap#253、bootstrap#254、bootstrap#255、bootstrap#256。

## [v0.3.24] — 2026-11-12

- 跟随 bootstrap v0.7.8 发版（release_train 嵌套 train）

## [v0.3.23] — 2026-11-12

- 跟随 bootstrap v0.7.7 发版（release_train 嵌套 train）（bootstrap#177、bootstrap#178、bootstrap#179、bootstrap#180、bootstrap#181、bootstrap#182、bootstrap#183）

关联问题单：bootstrap#177、bootstrap#178、bootstrap#179、bootstrap#180、bootstrap#181、bootstrap#182、bootstrap#183。

## [v0.3.22] — 2026-11-10

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.21] — 2026-11-10

- 跟随 bootstrap v0.7.3 发版（release_train 嵌套 train）

## [v0.3.20] — 2026-11-08

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.19] — 2026-11-07

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.18] — 2026-11-07

- 跟随 bootstrap v0.6.15 发版（release_train 嵌套 train）（bootstrap#75、bootstrap#98、bootstrap#99、bootstrap#100、bootstrap#101、bootstrap#102、bootstrap#103、bootstrap#104）

关联问题单：bootstrap#75、bootstrap#98、bootstrap#99、bootstrap#100、bootstrap#101、bootstrap#102、bootstrap#103、bootstrap#104。

## [v0.3.17] — 2026-11-06

- 跟随 bootstrap v0.6.14 发版（release_train 嵌套 train）

## [v0.3.16] — 2026-11-06

- 跟随 bootstrap v0.6.13 发版（release_train 嵌套 train）

## [v0.3.15] — 2026-11-06

- 跟随 bootstrap v0.6.12 发版（release_train 嵌套 train）

## [v0.3.14] — 2026-11-06

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）

## [v0.3.13] — 2026-11-06

- 跟随 bootstrap v0.6.9 发版（release_train 嵌套 train）

## [v0.3.12] — 2026-11-06

- 跟随补记发版（本版无代码变更）：v0.3.11 的 CHANGELOG 段因发版流程事故未随 tag 快照落盘（tag 快照缺本版段，matrix-tools#234 新门禁当场判出）；v0.3.12 快照起恢复「tag 必须落在 CHANGELOG 提交之后」的纪律，内容见下一条

关联问题单：bootstrap#74、matrix-tools#234。

## [v0.3.11] — 2026-11-06

- feat(nacos): 新增 `WithReadyFatal()` 就绪门看门狗 fail-fast（[bootstrap#74](https://github.com/oekit/bootstrap/issues/74)）——`WithNNS` 的服务注册延迟到 `app.Ready()` 之后；裸 `h.Spin()` 起服务（不经 hertz/kitex RunServer）的消费方**永远不会触发 Ready**——服务静默永不注册，唯一信号是 30s 看门狗一条 ERROR（bootstrap#33），之后服务照常运行——「注册缺失」是**带日志的静默降级**，排查时不会先想到去看启动日志里一条 30 秒前的 ERROR（下游活案例：bianque main.go 用 WithNNS 但裸 Spin，全仓非测试代码零 app.Ready() 调用）。修法：`WithReadyFatal()`（全局选项，与 WithReadyTimeout 同款「选项写、Init 读」包级 atomic）或组件字段 `NNSComponent.ReadyFatal`——看门狗超时后 RegistrationState 落 PhaseFailed + `errReadyFatal` 哨兵（errors.Is 可辨，错误文案直接点名裸 Spin 消费方的两条出路）并 `app.RequestShutdown()` 中止启动——注册中心缺失在集群部署下等于服务不存在，早死优于静默。缺省 false：告警后继续等就绪、慢启动不误杀（#33 语义零破坏）——本地开发/注册为软增强的服务不受影响

关联问题单：bootstrap#74。

## [v0.3.10] — 2026-11-03

- 随本次 train 一并发布（只发嵌套模块，父模块本次不发版）（bootstrap#70）

关联问题单：bootstrap#70。

## [v0.3.9] — 2026-11-02

- 跟随 bootstrap v0.6.8 发版（release_train 嵌套 train）

## [v0.3.8] — 2026-11-01

- 跟随 bootstrap v0.6.7 发版（release_train 嵌套 train）

## [v0.3.7] — 2026-10-24

- 跟随 bootstrap  发版（release_train 嵌套 train）
- 补记：nacos 就绪门漏接的可观测性（看门狗超时告警 + RegistrationState）已在 nacos/v0.3.6 节首发，本版未再改动（#33）

## [v0.3.6] — 2026-10-24

- 跟随 bootstrap v0.6.5 发版（release_train 嵌套 train）
- feat(nacos): 就绪门漏接的可观测性（#33）——看门狗超时打 ERROR 点明「服务不会注册到注册中心」（WithReadyTimeout 可调）+ NNSComponent.RegistrationState() 暴露注册阶段

## [v0.3.5] — 2026-10-20

- build: 父模块依赖地板 v0.6.3 → v0.6.4（跟随 bootstrap v0.6.4）

## [v0.3.4] — 2026-10-20

- 跟随 bootstrap v0.6.4 发版（release_train 嵌套 train）

## [v0.3.3] — 2026-10-19

- build: 跟随 bootstrap v0.6.3 发版（矩阵依赖地板对齐轮；父模块地板 v0.6.2 → v0.6.3）

## [v0.3.2] — 2026-10-18

- build: 嵌套地板 bootstrap v0.6.1 → v0.6.2（audit 嵌套地板门禁首发抓漏，matrix-tools#6）

关联问题单：matrix-tools#6。

## [v0.3.1] — 2026-10-18

- build: 全部 oekit 依赖地板对齐最新——bootstrap v0.6.1、core v0.7.0、logx v0.6.0、nns v0.4.1、registry v0.4.1

## [v0.3.0] — 2026-10-17

### Breaking
- **注册时机变更**：`WithNNS`/`WithRequiredNNS` 的服务注册由组件 Init 阶段延迟到
  `app.Ready()` 之后（bootstrap v0.6.0 就绪门）。调用方必须在 server 就绪后触发
  `app.Ready()`（推荐经 hertz/kitex `RunServer` 的 `WithOnReady`），否则服务不会
  进入注册中心；Ready 永不触发时不产生任何注册
- **停机序修正**：反注册改在注册成功后经 `app.AddResource` 挂载——close 阶段按注册
  逆序释放，关停序为 nns-deregister → server.Shutdown（对齐 go-kratos Stop 语义；
  旧实现 server 已关闭后才反注册）
- 依赖升级：nns v0.4.0 / registry v0.4.0（双仓包提升至模块根）

## [v0.2.5] — 2026-10-17

- build: bootstrap v0.5.3、nns v0.3.5 地板跟随

## [v0.2.4] — 2026-10-17

- build: concurrency 地板 v0.5.4

## [v0.2.3] — 2026-10-17

- build: bootstrap 地板 v0.5.1 → v0.5.2（lifecycle 迁移版）

## [v0.2.2] — 2026-10-17

- fix(lifecycle): nns.go 迁移 logx/shutdown → core/lifecycle（父仓 shutdown 迁移同步，SA1019 清零）

## [v0.2.1] — 2026-10-17

- build: 嵌套地板全量对齐最新——bootstrap v0.5.1、core v0.6.0、logx v0.5.0、nns v0.3.4、registry v0.3.1；go 1.25.0（nacos-sdk 生态要求）

## [v0.2.0] — 2026-10-17

- 首版嵌套模块：随仓库结构重置（bootstrap 包提升至模块根）自根包拆出——module github.com/oekit/bootstrap/nacos，行为与拆分前一致

## [v0.1.0] — 2026-10-15

- 首版：自 bootstrap 根包迁入（行为不变）
