# hf-hub 下载补丁维护

本 fork 用于原生桌面应用的大模型下载，基于官方 hf-hub 1.0.0 对应提交 `dcf865adacf7cbb750038d6521deb16c670ffd42`，保留上游历史与 Apache-2.0 许可证。补丁由 TaleChime 的本地副本迁入；本次只改变源码托管和 Cargo 依赖来源，不升级上游基线。

维护分支：`codex/resumable-http-downloads`。消费者必须以完整 Git `rev` 固定补丁提交，不依赖移动分支；上游 `main` 不承载本地补丁。

## 补丁范围

- `download_file().use_xet(false)`：允许单文件显式选择标准 HTTP，默认仍为 Xet。
- 无元数据的绝对 HEAD 跳转处理；携带 Hub 元数据时停止，不误追踪 CDN HEAD；跨 origin 清除 Authorization/Cookie/Proxy-Authorization，禁止 HTTPS 降级，限制跳转次数。
- 保留官方 HF blob 锁、快照指针和缓存发布路径。HTTP Range 续传、状态/范围/长度验证，64 位十六进制 ETag 做 SHA-256 验证。
- 大于等于 8 MiB 的文件使用 4 MiB 分片，每文件 1–4 路，进程全局最多 4 个活跃 HTTP 数据请求；不支持 Range 时回退单流。
- `.incomplete.ranges.json` 记录 ETag/大小/分片已保存长度，不保存凭据或 URL；稀疏文件长度不代表已完成字节。取消时补存断点，保存失败由 `download_checkpoint_failed()` 报告。
- 复用并按需刷新过期 CDN 地址，校验文件身份；15 秒连接超时、90 秒读超时，排队不算网络超时。
- Xet 下载聚合事件分离网络传输与文件重建统计，成功后补发最终快照；对应独立上游补丁 `37b6eebca7a3e1de2147e20eeb73c4508063057a`，不改变默认传输选择。

文件持久化、分片、调度与 URL 解析分属私有模块；应用的任务列表、暂停状态、速率/ETA 和重启恢复由宿主负责。补丁不提供 Xet 稀疏文件续传，不能用文件长度冒充 Xet 完成进度。

显式 HTTP 调用见 `examples/http_download.rs`；双维度 Xet 进度见 `examples/progress.rs`。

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

集成测试覆盖跨客户端全局并发、取消/新客户端续传、忽略 Range 回退、无效范围、内容损坏、503 重试、签名地址刷新与身份变化、断点写入失败；普通测试不下载模型。Windows、Wasm 与完整模型下载不由此次依赖迁移验证。

本机检查使用 Rust 1.98.1 与 nightly rustfmt。上游原有 `retry::tests::connect_error_is_transient` 在本机及未修改的上游 main 均因 localhost 请求返回 502 而失败；本地测试结果单独标明排除这一项，不计为通过。Rust 1.99 的 Clippy 还会报告上游 `repository/diff.rs` 原有借用告警；补丁未加入全局 lint 豁免。

## 上游关系与退出条件

2026-11-05 核对：Rust [#196](https://github.com/huggingface/hf-hub/issues/196) / [#170](https://github.com/huggingface/hf-hub/pull/170) 讨论续传，[#163](https://github.com/huggingface/hf-hub/issues/163) 讨论镜像 ETag；Python [#4400](https://github.com/huggingface/huggingface_hub/pull/4400) 已合并网络/重建双进度。应用需求和上游议题拆开评审，逐项上游化后删除对应补丁；升级基线必须重跑上述回归。

Git fork 解决源码维护和构建复现，不解决 crates.io 发布：Cargo 发布会去掉 Git 来源，当前额外 API 不能由 registry 同名 1.0.0 提供。SDK 发布前须等待上游正式版本，或发布独立命名的补丁 crate 并同步更新发布流程；不能直接发布依赖这些 API 的当前 TaleChime 包。
