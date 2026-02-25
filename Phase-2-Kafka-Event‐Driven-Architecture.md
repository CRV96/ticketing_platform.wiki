## The goal is to decouple services with async messaging and build the notification pipeline.

* * *

### ✅ P02-01: Shared Event Schema Module

> _Define domain event contracts that all services share_

* Create a new Maven module `event-schemas` (or extend `common`):
	* `EventCreatedEvent` { eventId, title, category, venue, dateTime, organizerId, timestamp }
	* `EventUpdatedEvent` { eventId, changedFields, timestamp }
	* `EventCancelledEvent` { eventId, reason, timestamp }
	* `BookingCreatedEvent` { bookingId, eventId, userId, seatCategory, quantity, totalPrice, timestamp }
	* `BookingConfirmedEvent` { bookingId, eventId, userId, tickets\[\], timestamp }
	* `BookingCancelledEvent` { bookingId, eventId, userId, reason, timestamp }
	* `PaymentCompletedEvent` { paymentId, bookingId, amount, currency, timestamp }
	* `PaymentFailedEvent` { paymentId, bookingId, reason, timestamp }
* Use Protobuf for serialization (reuse existing proto toolchain)
* Create a `KafkaTopics` constants class defining all topic names
* Acceptance: module builds, events serialize/deserialize correctly

**Implementation note:** [[BKG  P02-01]]

* * *

### ✅ P02-02: Kafka Producer Configuration

> _Reusable Kafka producer setup_

* Create a shared Kafka config approach (or per-service):
	* `ProducerConfig`: bootstrap servers, Protobuf serializer, acks=all, retries=3, idempotence=true
	* Generic `DomainEventPublisher` service wrapping `KafkaTemplate` — handles serialization, topic routing, correlation ID injection
	* Add `kafka.bootstrap-servers` to config-server properties for each service
* Acceptance: can publish a test message and see it in Kafka via console consumer

**Implementation note:** [[BKG  P02-02]]

* * *

### ✅ P02-03: Integrate Kafka Producer into Event Service

> _Publish domain events when events change state_

* Inject `DomainEventPublisher` into `EventServiceImpl`
* Publish after successful DB write:
	* `publishEvent()` → send `EventCreatedEvent` to `event.lifecycle`
	* `updateEvent()` → send `EventUpdatedEvent` to `event.lifecycle`
	* `cancelEvent()` → send `EventCancelledEvent` to `event.lifecycle`
* Add correlation ID (from gRPC context or generated UUID) to Kafka headers
* Ensure publishing failure doesn't roll back the DB operation (fire-and-forget for now, outbox pattern comes in Phase 4)
* Acceptance: create/cancel event → message appears on `event.lifecycle` topic

**Implementation note:** [[BKG  P02-03]]

* * *

### ✅ P02-04: Notification Service — Kafka Consumer Setup

> _Bootstrap notification-service as a pure Kafka consumer_

* Add dependencies: `spring-kafka`, `spring-boot-starter-mail`, `thymeleaf` (email templates)
* Configure consumer group: `notification-service-group`
* Create `EventNotificationConsumer`:
	* `@KafkaListener(topics = "event.lifecycle")` — log received events for now
* Create `BookingNotificationConsumer`:
	* `@KafkaListener(topics = "booking.lifecycle")` — log received events for now
* Configure MailHog as SMTP server (`localhost:1025`)
* Acceptance: service starts, joins consumer group, receives and logs messages

**Implementation note:** [[BKG  P02-04]]

* * *

### ✅ P02-05: Email Templates & Sending

> _Build the actual email notification pipeline_

* Create Thymeleaf HTML email templates:
	* `booking-confirmation.html` — event details, seat info, total price, QR placeholder
	* `booking-cancellation.html` — cancellation details, refund info
	* `event-reminder.html` — 24h before event reminder
	* `event-cancelled.html` — event was cancelled by organizer
* Create `EmailService` — uses `JavaMailSender` + `ThymeleafTemplateEngine`
* Wire up consumers to `EmailService`:
	* `BookingConfirmedEvent` → send booking confirmation email
	* `BookingCancelledEvent` → send cancellation email
	* `EventCancelledEvent` → send to all ticket holders (requires querying booking-service — skip for now, add later)
* Acceptance: create a booking event manually on Kafka → email appears in MailHog UI (`localhost:8025`)

**Implementation note:** [[BKG  P02-05]]

* * *

### ✅ P02-06: Error Handling — Retry & Dead Letter Topics

> _Handle consumer failures gracefully_

* Configure retry policy on consumers:
	* `@RetryableTopic(attempts = 3, backoff = @Backoff(delay = 1000, multiplier = 2))`
	* After 3 failures → message goes to DLT (e.g. `event.lifecycle.dlt`)
* Create `DltConsumer` that logs failed messages with full context for manual investigation
* Add error handling for: template rendering failures, SMTP down, malformed events
* Create a custom `DeserializationFailureHandler` for poison pill messages
* Acceptance: kill MailHog → messages retry 3 times → land in DLT → restart MailHog → process DLT manually

**Implementation note:**

* * *

### ✅ P02-07: Kafka Health & Observability

> _Monitor Kafka connectivity and consumer lag_

* Add custom `KafkaHealthIndicator` to each service with Kafka
* Expose consumer lag metrics via Micrometer (`kafka.consumer.lag`)
* Add structured logging for all Kafka messages: `{topic, partition, offset, correlationId, eventType}`
* Add Kafka consumer/producer metrics to Zipkin tracing spans
* Acceptance: `/actuator/health` shows Kafka status, Zipkin shows Kafka spans
* Implementing Prometheus, Grafana, Loki, Promtail

**Implementation note:** [[BKG  P02-07]]

* * *
