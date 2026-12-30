# Development

This package supports CPython 3.11 through 3.14. From the package directory, install the development
extras and run the local checks:

```bash
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
```

## Live JetStream check

The unit suite uses deterministic NATS client doubles for adapter logic. It does not establish
JetStream server behavior. The opt-in live check uses the real `nats-py` client:

```bash
export ORBIT_NATS_URL='nats://localhost:4222'
export ORBIT_NATS_STREAM='ORBIT_INTEGRATION'
pytest -q -m live
```

Use an isolated server and a disposable stream that captures `orbit.integration.>` subjects. The
check creates a uniquely named durable consumer that remains in the stream after the client closes.
Remove that consumer or stream after the check. Do not use a production stream. The check does not
validate TLS, credentials, failover, redelivery, or dead-letter behavior.

Report local checks, hosted CI, and live JetStream evidence separately. Adapter tests and CI do not
prove behavior against a deployed server.
