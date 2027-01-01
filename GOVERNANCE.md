# Governance

flink-rs is run the way an Apache project is run, so that the community and the code are ready to join The Apache
Software Foundation (ASF).

## Path to the ASF

The intent is to offer flink-rs to the Apache Flink project as a subproject, as Flink CDC was: built outside the
ASF, then granted to it and accepted by the Flink PMC.

1. **Private start** (done): project rules, the Phase 1 plan and the first binlog crate.
2. **Public development** on GitHub (current): all discussion and decisions in issues and pull requests, changes
   to `main` only through reviewed pull requests.
3. **Community**: contributors from more than one organization, a roadmap agreed in public.
4. **Proposal** on dev@flink.apache.org, with a design document and a demonstration.
5. **Grant**: a Software Grant Agreement from the copyright holders, ICLAs from contributors, and ASF
   [IP clearance](https://incubator.apache.org/ip-clearance/) handled by the Flink PMC.
6. **Vote** by the Flink PMC to accept the code, then the repository moves to the `apache` organization, source
   headers switch to the ASF header, and releases follow the ASF release policy.

If the Flink PMC declines, the fallback is an independent project under a name without the Flink trademark,
possibly proposed to the Apache Incubator.

## Decision making

- **Lazy consensus:** a proposal in an issue or pull request goes ahead after 72 hours without objection.
- **Votes** for larger changes (roadmap, new maintainers, releases): +1, 0 or -1; a -1 comes with a reason and an
  alternative.
- "If it didn't happen in the open, it didn't happen": decisions reached elsewhere are written up in an issue.

## Roles

- **Contributors:** anyone who sends a change, a review, documentation or a bug report.
- **Maintainers:** contributors with merge rights, chosen by vote of the existing maintainers for sustained,
  quality contributions. Merit is personal and does not transfer with employment.
- **Project Management Committee (PMC):** decides the roadmap, approves any deviation from it and any change to
  the project rules ([AGENTS.md](AGENTS.md), rule 7), and votes in new PMC members. Until the project joins the
  ASF this is the project's own committee, not an ASF PMC. Members: @dataengineervishal.

## Releases

None before the project joins the ASF. Crates are not published (`publish = false`); the name "flink-rs" is used
only as a working name, since "Flink" is a trademark of the ASF.
