# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Keep hyphens in JetStream durable names so distinct event names remain distinct.
- Fix the CLI connection-check action to construct Core's keyword-only `ControlResult` contract.
