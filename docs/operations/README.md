# Operations

## Stream and access setup

Create the JetStream stream before starting the application. Its subjects must include the
configured `<subject_prefix>.>` range. If dead-lettering is enabled, the stream must also capture
`<subject_prefix>.dead-letter.>` or a broader matching range. This adapter does not create or update
streams.

Configure stream storage, retention, replicas, duplicate window, and consumer limits for the
service's delivery requirements. Grant the service identity access to the event subjects and, when
enabled, dead-letter subjects. Restrict dead-letter readers because records preserve original event
bytes and can contain sensitive data.

Use token authentication or a username/password pair. Enable TLS for remote connections and supply
an `ssl.SSLContext` when custom trust roots or client certificates are needed. Keep credentials in a
secret manager and rotate them through the deployment system.

## Shutdown and delivery

The Core plugin owns transport shutdown. It unsubscribes local consumers and drains the NATS
connection. Cleanup failures retain client ownership for a later `close()` retry; cancellation is
propagated after the shared cleanup attempt finishes.

Handlers should be idempotent. JetStream redelivery and failures between handler completion and
acknowledgement can repeat work. A successful dead-letter publish followed by failure to terminate
the source can also create a duplicate. Message IDs can suppress repeated publish writes only within
the server's configured duplicate window.

## Provider verification

The opt-in live check uses a real NATS server and JetStream stream. Use a disposable stream that
captures the integration subject range; the check leaves its uniquely named durable consumer in the
stream. Unit tests exercise adapter logic with client doubles and do not establish server behavior.
