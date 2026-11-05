# hf-hub fork provenance

Upstream: https://github.com/huggingface/hf-hub at
`dcf865adacf7cbb750038d6521deb16c670ffd42` (hf-hub 1.0.0), Apache-2.0.
Fork: https://github.com/yexiyue/hf-hub, branch `codex/resumable-http-downloads`.
Consumers pin a full Git revision. See the repository's `FORK.md` for the patch inventory,
validation and crates.io publication restrictions.

This fork adds explicit HTTP selection, bounded parallel ranges, validated resumable checkpoints
and metadata redirect handling. It preserves the upstream cache layout and blob locks.
It does not implement Xet sparse-file resumption or claim that reconstruction progress equals
network transfer progress. The Apache-2.0 license is included alongside this notice.
