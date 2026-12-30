# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Remove stale local test and build results from the development guide.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Keep hyphens in JetStream durable names so distinct event names remain distinct.
- Fix the CLI connection-check action to construct Core's keyword-only `ControlResult` contract.

- Retain a NATS client when JetStream context creation and its first cleanup attempt both fail, so
  transport shutdown can retry releasing the connection.
- Replace source-file and dependency inventories and generic operations text with the adapter's
  actual JetStream setup, delivery, and security requirements.
