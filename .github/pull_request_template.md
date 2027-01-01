## Roadmap tasks

<!-- Task ids this pull request works on, e.g. P1-I02-T05. Anything not in the roadmap needs PMC approval first
(AGENTS.md, rule 7): link the issue or comment where it was approved. -->

- 

## What and why

<!-- What changes, and why this way. Link the Flink / Flink CDC counterpart if there is one (AGENTS.md, rule 10). -->

## Tests

<!-- New or changed tests, and for fixes: how you checked that the test fails without the change. -->

## Benchmarks

<!-- Full-flow benchmark against Flink / Flink CDC on real systems (AGENTS.md, rule 9): link the new folder in
benchmarking/results/. Micro-benchmark before/after numbers for hot paths. If a full-flow benchmark is not possible
yet, say why and which roadmap task adds it. -->

## AI disclosure

<!-- AGENTS.md, rule 8. Fill in every line. -->

- Generative AI used: yes / no
- Tool and model (exact names and versions): 
- Used for (code, tests, documentation, review): 
- [ ] I reviewed everything the tool produced and take responsibility for it, including its licensing and provenance.

## Checklist

- [ ] Roadmap updated: tasks ticked with this PR, statuses and counts (AGENTS.md, rule 3).
- [ ] No private or company information anywhere in the change (rule 1).
- [ ] License headers on new files; dependencies allowed by `deny.toml` (rule 4).
- [ ] `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` pass.
- [ ] Commit messages follow `[component] Description` and carry a `Generated-by:` trailer if AI was used.
