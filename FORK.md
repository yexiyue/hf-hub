# hf-hub 下载补丁维护

本 fork 用于原生桌面应用的大模型下载，基于官方 hf-hub 1.0.0 对应提交 `dcf865adacf7cbb750038d6521deb16c670ffd42`，保留上游历史与 Apache-2.0 许可证。补丁由 TaleChime 的本地副本迁入；Xet 可续传适配使用 hf-xet 1.8 的乱序流与取消 API。

维护分支：`codex/resumable-http-downloads`。消费者必须以完整 Git `rev` 固定补丁提交，不依赖移动分支；上游 `main` 不承载本地补丁。

## 补丁范围

- `download_file().use_xet(false)` 显式选择 HTTP；默认优先使用文件元数据声明的 Xet。共享缓存下载可显式 `.http_fallback(true)`，在 Xet 服务不支持或网络失败时转为 HTTP；取消、校验失败、磁盘错误不触发回退。
- 无元数据的绝对 HEAD 跳转处理；携带 Hub 元数据时停止，不误追踪 CDN HEAD；跨 origin 清除 Authorization/Cookie/Proxy-Authorization，禁止 HTTPS 降级，限制跳转次数。
- 保留官方 HF blob 锁、快照指针和缓存发布路径。HTTP Range 续传、状态/范围/长度验证，64 位十六进制 ETag 做 SHA-256 验证。
- 断点以 4 MiB 为单位，每文件可设 1–4 个缺失范围任务、进程全局最多 4 个活跃范围。HTTP 通常每次取一片；Xet 合并连续缺失区间，使用官方乱序流和自适应并发，保留内部压缩与去重。HTTP 不支持 Range 时回退单流。
- `.incomplete.ranges.json` 记录 ETag/大小/分片已保存长度，不保存凭据或 URL；稀疏文件长度不代表已完成字节。取消时补存断点，保存失败由 `download_checkpoint_failed()` 报告。
- 复用并按需刷新过期 CDN 地址，校验文件身份；HTTP 连接/读超时为 15/90 秒；Xet 初始化最多 15 秒，取得执行槽后首个解码片段最多 30 秒，随后每个片段最多 90 秒。排队和最终校验不按文件进度计超时。
- Xet 下载聚合事件分离网络传输与文件重建统计，成功后补发最终快照；对应独立上游补丁 `37b6eebca7a3e1de2147e20eeb73c4508063057a`，不改变默认传输选择。
- `HFClientBuilder::maybe_token(None)` 允许宿主显式匿名，不读取隐式环境/token 文件；SDK 同时显式传入端点，配置不会被全局 `HF_ENDPOINT` 意外覆盖。

HTTP、Xet 数据源、范围调度、持久化与覆盖计算分属私有模块。乱序块按真实偏移写入，每片仅把连续有效前缀记入断点；未接齐的离散片段只在内存中记录，暂停后允许重新请求这些片段。HTTP 与 Xet 共用此断点，回退和新客户端续传均不猜测稀疏文件长度。缺少断点标记的旧临时文件不视为有效前缀。

应用的任务列表、暂停状态、速率/ETA 和重启恢复由宿主负责。进度代表已确认文件字节，不能冒充网络线上字节。共享缓存入口使用可续传 Xet；上游原有 local-dir/snapshot 路径仍有独立边界，`http_fallback` 当前作用于单文件共享缓存入口。

自动选择与回退见 `examples/cached_download.rs`；双维度 Xet 进度见 `examples/progress.rs`。

## 回归

```sh
cargo test -p hf-hub --lib --no-default-features --features rustls-tls
cargo clippy -p hf-hub --lib --no-default-features --features rustls-tls -- -D warnings
cargo +nightly fmt --all --check
```

另在 TaleChime 运行免模型的 loopback 集成测试：

```sh
cargo test -p talechime-backends --no-default-features --lib --test downloads_hf_local --test downloads_parallel
```

测试覆盖全局范围调度、乱序覆盖去重、部分 Xet 数据后的 HTTP 续传、Xet 端点不支持、鉴权/磁盘/校验失败不回退，以及既有 HTTP 范围与签名刷新。真实公网短时与完整小文件验证单独记录；普通测试不下载模型。Wasm 编译单独检查，Windows 实机和完整生产模型不由本次检查证明。

本机检查使用 Rust 1.98.1 与 nightly rustfmt。上游原有 `retry::tests::connect_error_is_transient` 在本机及未修改的上游 main 均因 localhost 请求返回 502 而失败；本地测试结果单独标明排除这一项，不计为通过。Rust 1.99 的 Clippy 还会报告上游 `repository/diff.rs` 原有借用告警；补丁未加入全局 lint 豁免。

## 上游关系与退出条件

2026-11-05 核对：Rust [#196](https://github.com/huggingface/hf-hub/issues/196) / [#170](https://github.com/huggingface/hf-hub/pull/170) 讨论续传，[#163](https://github.com/huggingface/hf-hub/issues/163) 讨论镜像 ETag；Python [#4400](https://github.com/huggingface/huggingface_hub/pull/4400) 已合并网络/重建双进度。应用需求和上游议题拆开评审，逐项上游化后删除对应补丁；升级基线必须重跑上述回归。

Git fork 解决源码维护和构建复现，不解决 crates.io 发布：Cargo 发布会去掉 Git 来源，当前额外 API 不能由 registry 同名 1.0.0 提供。SDK 发布前须等待上游正式版本，或发布独立命名的补丁 crate 并同步更新发布流程；不能直接发布依赖这些 API 的当前 TaleChime 包。

## 2026-12-31 固定清单入口

`codex/pinned-file-transfers` 基于 `91915bf8fc5b394352411ef6d839759d369e3f41`。原生 `repository::pinned` 复用分片和锁，允许显式匿名调用者按固定 resolve 路径获取无专有头的文件。普通文件拒绝跨源跳转。内容核验以调用方的 SHA-256 和长度为准，Git blob 同时复核对象 ID。以临时目标替换快照。v2 断点绑定原始资源路径、版本和摘要，校验后接纳匹配的 v1 SHA-256 前缀，无法识别的记录隔离保留。

按尝试观察逻辑覆盖、已同步量和校验量。HTTP 报告实际文件响应载荷，Xet 1.8 乱序流没有网络报告，保留未知。前述聚合事件仅适用于文件组。首片段和后续重建期限归类为 OutputDeadline。SDK 可据此区分无输出和网络读取超时。通用 download_file 保留 Hub 元数据要求。

macOS 回环使用 NO_PROXY=localhost,127.0.0.1,::1，避免代理将端口拒绝变为 502。运行 cargo test --locked -p talechime-hf-hub --all-features、全特性 Clippy 和 rustdoc。回环证明缓存发布、旧断点、错误响应及并发锁行为，不代表三平台实机或公网吞吐。

## 按权重选择平台

原生调用方可向 download_pinned_with_platforms 传入最多三个已核实的匿名大文件位置。魔搭与魔乐使用固定提交，GitCode 使用仓库和不可变 LFS oid。每次只信任对应平台的指定 HTTPS CDN，独立客户端不继承 Hub 请求头。并发获取偏移 8 MiB 的 64 KiB 样本，10 秒内最早满足 206 范围、总长和样本 SHA-256 的平台开始传输。20 秒读取空闲或异常范围可转下一候选，最后转主源。普通自定义地址仍受原始同源限制。每次选择仅持有当次下载链接，探测流量不计入文件进度。

同一锁下保留原始 Hub 身份与断点。每次切换增加尝试编号并报告平台，只有完整内容通过本地摘要检查才发布。人工公网回归可运行 cargo test -p talechime-hf-hub --lib live_three_platform_resume -- --ignored --nocapture，使用临时目录和三个独立客户端，主源设为不可达，下载一个 87,922,568 字节公开权重。
