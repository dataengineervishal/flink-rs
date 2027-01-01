# flink-rs

A stream processing engine in Rust, built for the workloads Apache Flink™ runs: change data capture from
databases into lakehouse tables first, then more sources, sinks and a general streaming runtime.

**Status:** pre-alpha. Nothing is released, and APIs change without notice.

## Goals

- **Efficient:** no JVM, no garbage collector; columnar (Apache Arrow™) data inside the engine.
- **Correct:** exactly-once delivery, resumable from checkpoints, verified against the systems it replaces.
- **Incremental:** each phase delivers one complete pipeline, usable on its own.

## Roadmap

| Phase | Delivers |
|---|---|
| 1 | MySQL binlog → Apache Iceberg™: initial snapshot, binlog streaming, schema changes, exactly-once commits |
| 2 | StarRocks sink |
| 3 | More sources and sinks (Apache Kafka™), stateless transforms, many tables per job |
| 4 | Distributed runtime: barrier checkpoints, keyed state, rescaling |
| 5 | SQL on Apache DataFusion™ |

Plans per phase, with iterations anyone can pick up, are in [roadmap/](roadmap/README.md); benchmark plans
and results against Apache Flink are in [benchmarking/](benchmarking/README.md).

## Layout

| Crate | What |
|---|---|
| `flink-rs-core` | change events, offsets and the types every crate shares |
| `flink-rs-mysql-binlog` | MySQL binlog reader: event framing, table maps, row events |

## Build

```bash
cargo build
cargo test
```

Rust 1.88 or newer.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [GOVERNANCE.md](GOVERNANCE.md) and the engineering rules in
[AGENTS.md](AGENTS.md), which apply to people and AI agents alike.

## License

[Apache License 2.0](LICENSE).

## Trademarks

Apache, Apache Flink, Flink, Apache Iceberg, Apache Arrow, Apache Kafka, Apache DataFusion and their logos are
trademarks of The Apache Software Foundation. flink-rs is an independent project, not affiliated with or endorsed
by The Apache Software Foundation. "flink-rs" is a working name; the project intends to offer the code to the
Apache Flink project, and the name will follow that project's decision.
