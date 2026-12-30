# Architecture and delivery

`orbit-events-nats` implements Orbit Core's event transport through NATS JetStream. It is an optional
adapter and does not add a NATS dependency to Core. The operator creates and configures the stream;
the adapter publishes CloudEvents and creates durable push consumers for event subscriptions.

A handler success is synchronously acknowledged. A failure is negatively acknowledged for bounded
redelivery. At the configured delivery limit, the adapter terminates the message and reports the
subscription as failed. Optional dead-lettering publishes the original bytes and waits for the
JetStream publish acknowledgement before terminating the source. A failed dead-letter publish
requests source redelivery.

Delivery is at least once. Handler work can be repeated after redelivery or process failure. NATS
message ID deduplication depends on the server's configured duplicate window and does not provide
exactly-once processing. The adapter does not provision streams, change retention or replica policy,
or provide transactions across services.
