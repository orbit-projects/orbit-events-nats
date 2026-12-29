# Orbit Events NATS: development

This package declares support for `>=3.11,<3.15` in `pyproject.toml`. That declaration is distinct from evidence that hosted CI ran.

Use the checks for each language manifest present in this repository:

### Python package

```bash
python -m pip install -e '.[dev]' build
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
pip-audit --skip-editable --progress-spinner off
```

Optional SDKs and live-service tests are described by the package README. Do not run an opt-in live test against a shared or production service unless its own documentation explicitly supports that use.

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a contract, configuration option, security property, lifecycle rule, or operational assumption changes. Report the exact versions and services exercised; local checks do not imply hosted CI or release validation.

The unit suite uses fake NATS clients for deterministic protocol and lifecycle cases. It does not
establish JetStream server behavior, stream retention or replica policy, credential configuration,
or hosted CI status. Use hosted workflow results for CI status and record server and stream settings
when reporting a provider-backed check.

The opt-in live integration at `tests/integration/test_nats_live.py` uses the real `nats-py`
client and requires `ORBIT_NATS_URL` plus `ORBIT_NATS_STREAM`. The URL must address an isolated
NATS server, and the named JetStream stream must already capture `orbit.integration.>` subjects.
Run it explicitly with `pytest -m live tests/integration/test_nats_live.py`; without either variable
it is skipped. The test creates a uniquely named durable consumer that remains in the stream after
client shutdown. Use a disposable stream and remove it after the check. Never use a production
stream.

## Release readiness

Before publishing, align the package version and alpha status in `pyproject.toml`, `CHANGELOG.md`,
and release notes. CI installs each built archive into a separate temporary target without resolving
dependencies and verifies the import comes from that target. Inspect the wheel and source
distribution, checking that the transport, plugin entry points, dependency metadata, license, and
typing marker are included. Confirm clean installation against supported Orbit Core, Orbit Events,
and `nats-py` versions, and ensure the declared CPython 3.11–3.14 range matches hosted CI.

Review durable delivery behavior against the README and operations guide. Verify that JetStream
publish acknowledgements are awaited, subscriptions use durable explicit acknowledgements, handler
success is acknowledged, and handler failures are negatively acknowledged with bounded redelivery
before exhaustion terminates the message and reports the failed subscription. Preserve the
at-least-once boundary: handler retries, restarts, and consumer redelivery can duplicate work, and
message-ID deduplication depends on the server's configured duplicate window. Do not claim exactly
once delivery.

For dead-letter changes, check that dead-lettering remains opt-in, operators provision the required
stream and subjects, original event bytes are retained as documented, and the source is terminated
only after the JetStream publish acknowledgement. Verify that a failed DLQ publish NAKs the source
for redelivery. Document duplicate-window behavior without presenting it as an atomic transaction.
Keep stream retention, replication, storage, consumer policies, authentication, ACLs, and sensitive
DLQ payload access explicitly operator-owned; the adapter does not create streams.

Separate fake-client results and hosted CI from live JetStream evidence. A provider-backed release
check should record the NATS server and JetStream configuration, stream retention and duplicate
window, durable consumer policy, credentials/TLS setup, redelivery and DLQ failure scenarios
exercised. Fake-client coverage does not establish server behavior, and any unverified broker
behavior must remain explicit in release notes.
