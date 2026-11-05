# hf-hub fork provenance

Upstream: https://github.com/huggingface/hf-hub at
`dcf865adacf7cbb750038d6521deb16c670ffd42` (hf-hub 1.0.0), Apache-2.0.
Fork: https://github.com/yexiyue/hf-hub, branch `codex/resumable-http-downloads`.
Consumers pin a full Git revision. See the repository's `FORK.md` for the patch inventory,
validation and crates.io publication restrictions.

This fork adds HTTP selection/fallback, resumable HTTP and Xet transfers, validated range checkpoints
and metadata redirect handling. It uses hf-xet >=1.8 unordered streams, tracks actual offsets and
persists only confirmed contiguous prefixes in each checkpoint chunk. Unmarked sparse files are
not treated as resumable prefixes. It preserves upstream cache layout and blob locks, and keeps
reconstruction progress distinct from network transfer progress. Apache-2.0 is included alongside.
