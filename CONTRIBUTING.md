# Contributing

The project follows the practices of The Apache Software Foundation (ASF) from the start, so that its code can be
granted to the ASF later without rework. [GOVERNANCE.md](GOVERNANCE.md) explains the plan.

## Licensing of contributions

- Every contribution is licensed under the [Apache License 2.0](LICENSE) (section 5: inbound = outbound).
- Contribute only code you wrote yourself or that is available under a license compatible with the Apache License
  2.0 (see [Dependencies](#dependencies)). Never contribute code, data, names, hostnames or configuration belonging
  to an employer or client, or anything you are not free to publish.
- Before the code is granted to the ASF, everyone who holds copyright in it will be asked to sign the ASF
  [Individual Contributor License Agreement](https://www.apache.org/licenses/contributor-agreements.html#clas)
  and the [Software Grant Agreement](https://www.apache.org/licenses/contributor-agreements.html#grants). By
  contributing you agree to be contacted for this. If your employer may own what you write, get its permission
  first; it may need to sign a Corporate CLA.

## Source headers

Every source file starts with:

```
Copyright 2027 The flink-rs Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

CI checks it with [Apache SkyWalking Eyes](https://github.com/apache/skywalking-eyes) (`.licenserc.yaml`).
Code ported from an Apache-licensed project (for example Apache Flink) keeps its origin in a comment, and the
project is credited in [NOTICE](NOTICE) in the same change.

## Dependencies

Dependencies follow the [ASF third-party license policy](https://www.apache.org/legal/resolved.html):

- Category A (Apache 2.0, MIT, BSD, ISC, ...): allowed.
- Category B (MPL, EPL, ...): ask first.
- Category X (GPL, LGPL, AGPL, SSPL, BUSL, "non-commercial", ...): never.

`cargo deny check licenses` enforces this (`deny.toml`).

## Changes

- Pick tasks from [roadmap/](roadmap/README.md) and follow the engineering rules in [AGENTS.md](AGENTS.md),
  including "most optimized implementation" and benchmarks for hot paths.
- One topic per pull request, with tests for new behavior.
- `cargo fmt`, `cargo clippy --all-targets -- -D warnings` and `cargo test` pass before review.
- Commit titles: `[component] Description`, for example `[mysql-binlog] Skip row events of uncaptured tables`.
- Decisions are made in the open, in issues and pull requests (see [GOVERNANCE.md](GOVERNANCE.md)).

## Code of conduct

The project adopts the [ASF Code of Conduct](CODE_OF_CONDUCT.md).
