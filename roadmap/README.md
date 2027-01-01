# Roadmap

flink-rs is built in phases. Each phase ends with a pipeline that works end to end, is verified against the
system it replaces (Apache Flink with Flink CDC), and is benchmarked against it.

| Phase | Delivers | Plan |
|---|---|---|
| 1 | MySQL → Apache Iceberg: full load (snapshot) and change data capture, exactly-once | [phase1/](phase1/README.md) |
| 2 | StarRocks sink: Stream Load, primary-key upserts, exactly-once through transaction labels | not yet planned |
| 3 | Breadth: Apache Kafka source and sink, stateless transforms, routing, many tables per job | not yet planned |
| 4 | Distributed runtime: barrier checkpoints across processes, keyed state, shuffles, rescaling | not yet planned |
| 5 | SQL on Apache DataFusion for transforms and joins | not yet planned |

Benchmark plans and results live in [../benchmarking/](../benchmarking/README.md).

## How the plans are written

Each phase folder has a `README.md` (goal, architecture, iteration list, definition of done) and one file per
iteration. An iteration is a unit someone can pick up: it states its scope, design, tasks, tests, benchmarks,
dependencies and open questions, and it is done when its acceptance criteria pass.

- **Task ids** are `P<phase>-I<iteration>-T<task>`, for example `P1-I03-T02`. Reference them in issues, branches
  and pull requests.
- **Status** at the top of each iteration file: `not started`, `in progress`, `done`.
- **Marking completed work:** a finished task is ticked (`- [x]`) with the commit or pull request that did it, for
  example ``(`ba190da`)``; status columns inside a file use ✅ (done) and ⬜ (to do) with the task id; each phase's
  `README.md` shows the status and the tasks done per iteration. All of it is updated in the same commit or pull
  request as the work ([AGENTS.md](../AGENTS.md)). Finished tasks are never deleted.
- **Picking up work:** comment on the iteration's tracking issue (or open one), take tasks whose dependencies are
  done, and keep the iteration file in step with what was built.
- **Changing the plan:** plans are proposals; change them by pull request, discussed in the open
  ([GOVERNANCE.md](../GOVERNANCE.md)).

Every iteration follows the engineering rules in [AGENTS.md](../AGENTS.md), including "most optimized
implementation": correctness first, then no avoidable copies, allocations or per-row overhead, verified by
benchmarks.
