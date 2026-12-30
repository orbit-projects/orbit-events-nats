# Security

Use TLS for remote NATS connections and keep authentication secrets in a secret manager. The
configuration stores tokens and username/password values as secret strings and unwraps them only
when creating the client connection. Grant least-privilege access to the event stream and optional
dead-letter subjects.

Dead-letter records preserve original message bytes. Restrict reader access and configure retention
for the sensitivity of those payloads. The adapter does not redact application data.

Follow the repository [security policy](../../SECURITY.md) to report vulnerabilities. This guide
describes the adapter's controls; it is not an independent security audit.
