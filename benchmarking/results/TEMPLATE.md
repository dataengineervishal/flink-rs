# <Scenario id>: <short title>

**Date:** yyyy-mm-dd
**Scenario:** [<id>](../phase1/scenarios.md)
**Run by:** <GitHub handle>

## Versions

| | Version |
|---|---|
| flink-rs | commit `<sha>` |
| Apache Flink / Flink CDC | `master` at `<commit>` / `master` at `<commit>` (or a release, with the reason) |
| JDK / Rust | `<version>` / `<version>` |
| MySQL | `<version>` |
| Catalog / storage | `<type and version>` |

## Environment

Machine type, CPU model and count, memory, disk, OS and kernel; container limits per system; anything shared.

## Configuration

Links to the committed configuration files for both systems, and any option that differs from the defaults.

## Results

| Metric | Flink CDC | flink-rs | Ratio |
|---|---:|---:|---:|
| ... | median (min–max) | median (min–max) | |

Parity check after the runs: passed / failed (details).

## Summary

What the numbers mean, whether the targets are met, and what to do about any gap.

## Raw data

Files in this folder: raw outputs, metric exports, commands used.
