# Working on factum

- factum's words are `GLOSSARY.md`'s, and its decisions and promises are
  `docs/adr/`'s, one decision per ADR. A change that adds a concept, a
  crate or a store guarantee adds or changes an ADR in the same commit (a
  new word in the glossary too), and a new concept needs the owner's
  approval first (ADR 0001). A promise an ADR makes is registered in
  `truefit.toml`; output that contradicts an ADR says so, naming it.
- Tests live at the outermost layer only: a scenario in
  `crates/conformance/src/scenarios.rs`, driven through the engine's public
  API and registered in `suite!` (`crates/conformance/src/lib.rs`). Do not
  add unit tests to a store, the engine or `factum-core`. A guarantee that
  needs a crash or a race uses `Flaky`.
- A new scenario must fail when the rule it guards is broken: break the
  rule, see it fail, restore.
- Work in one directory on one branch. Before committing, run only the
  tests for your change. The director runs `./gate.sh` once on the combined
  work and pushes the default branch directly if it passes. File leftover
  work as GitHub issues.
- Key derivations in `crates/core/src/keys.rs` are bizkernel's byte for
  byte; changing one breaks the keys already in logs.
- Follow the `slimfit next` loop. When a change needs a mutants record,
  save the output of `slimfit check --mutants` in `.slimfit/out/mutants.json`.
  The director uses `ringmaster start` to have a second agent pick mutants.
  Give it only the goal in `slimfit help picker`, the diff and the listing.
  Run only its picks at background priority and commit the record from
  `slimfit record-mutants`.
