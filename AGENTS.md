# rkv agent instructions

- After clone, run `scripts/install-hooks.sh` so commit-msg and pre-push enforce the owner's Git identity.
- Commit as Syed Arman with `148717758+syedarman1@users.noreply.github.com` or `syedarman2003@gmail.com`. Author and committer must both match.
- Do not add `Co-authored-by:` or AI-credit lines to commits, pull request titles, or pull request bodies.
- Do not rewrite published history unless the owner asks.
- Preserve replication and snapshot behavior. A follower must not lead until its full copy has caught up. Recovery must refuse a damaged log instead of dropping later records.
- Tests that wait for replication, expiry, or snapshots must poll with a timeout. A short fixed sleep is not enough on a busy machine.
- Write comments, docs, and messages in plain language. Keep Redis protocol strings unchanged.
- Run `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` before you push.

## Rule enforcement

| Rule | Enforcer |
| --- | --- |
| Commit author and committer are Syed Arman with `syedarman2003@gmail.com` or `148717758+syedarman1@users.noreply.github.com` | `scripts/check-commit-identity.sh` via `.githooks/commit-msg` and `.githooks/pre-push` |
| Commit messages contain no `Co-authored-by:` or AI-credit lines | `scripts/check-commit-identity.sh` via `.githooks/commit-msg` and `.githooks/pre-push` |
| Install those hooks after clone | `scripts/install-hooks.sh` (`git config core.hooksPath .githooks`) |
| Identity check still rejects Cursor Agent and `Co-authored-by:` | `crates/rkv-core/tests/commit_identity.rs` (`cargo test --workspace`) |
| Do not rewrite published history unless the owner asks | review |
| Pull request titles and bodies contain no `Co-authored-by:` or AI-credit lines | review |
| Replication and snapshot data paths stay unchanged unless the task is about them | `cargo test --workspace`, `scripts/check_cluster.sh` |
| Tests wait with a poll and a timeout, not a short fixed sleep | `expiry_is_replicated`, `restarted_follower_catches_up_on_10k_keys` |
| Comments, docs, and messages use plain language | review |
| `unsafe` is forbidden | `[workspace.lints.rust] unsafe_code = "forbid"` |
| Formatting matches rustfmt | `cargo fmt --all --check` in CI |
| Clippy warnings fail the build | `cargo clippy --workspace --all-targets -- -D warnings` in CI |
| The test suite passes | `cargo test --workspace` in CI |
