# Reference: Flink CDC binlog client decode cost

**Date:** 2027-01-01
**Scenario:** reference for [B-DEC and B-SKIP](../../phase1/scenarios.md) (Flink CDC side only; flink-rs not yet
measured on this corpus)

This measures the Java decoder Flink CDC uses, before flink-rs had its own decoder, to give B-DEC and B-SKIP a
baseline. It also measured the skip of uncaptured tables proposed upstream in
[FLINK-39200](https://issues.apache.org/jira/browse/FLINK-39200) ([apache/flink-cdc#4679](https://github.com/apache/flink-cdc/pull/4679)).

## Versions

| | Version |
|---|---|
| mysql-binlog-connector-java | 0.27.2 |
| Debezium (row deserializers) | 1.9.8.Final, registered as in Flink CDC 3.6.0 |
| JDK | OpenJDK 21.0.12, G1, `-Xms3g -Xmx3g` |
| MySQL (corpus) | 8.0, `binlog_format=ROW`, `binlog_row_image=FULL`, GTIDs on |

## Environment

Apple M5 Pro laptop, one JVM per variant, binlog read from memory (no network, no Debezium record conversion, no
Flink).

## Corpus

316 MiB of binlog from a synthetic workload: 10 identical tables of 14 columns (`BIGINT`, `INT`, `VARCHAR`,
`DECIMAL`, `DATETIME(3)`, `DOUBLE`, `TINYINT`), written round-robin; per table 100 INSERTs of 1,000 rows, then 100
UPDATEs of 500 rows. 42,000 row events, 1.5 M row changes.

## Results

Medians of 11 passes after 5 warm-up passes, one JVM per variant.

| Share of rows captured | Current decoder | With skip of uncaptured tables | Allocated per pass (current → skip) |
|---|---:|---:|---:|
| 10 % | 817 ms | 98 ms | 3,411 → 471 MiB |
| 50 % | 896 ms | 424 ms | 3,413 → 1,786 MiB |
| 100 % | 851 ms | 837 ms | 3,414 → 3,460 MiB |

At 100 % captured the current decoder runs at about **372 MiB/s and 1.76 M row changes/s on one core**, allocating
about **2.3 KiB per row change**. These are the numbers B-DEC compares against, on this corpus.

## Summary

- Decoding cost is proportional to the rows decoded, captured or not; skipping uncaptured tables removes it.
- Pure decoding is fast compared with a whole Flink CDC pipeline, so end-to-end cost is dominated by later stages
  (record conversion, the Flink runtime, the sink). B-DEC alone will not show the end-to-end gain; E-STEADY and
  E-BURST will.
- To do: rerun this corpus with `flink-rs-mysql-binlog` for B-DEC, and commit the Java harness under
  `benchmarking/phase1/java/` ([harness](../../phase1/harness.md)).
