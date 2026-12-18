CREATE TABLE "pubsub_subscriptions" ("broker" varchar(63) NOT NULL, "name" varchar(255) NOT NULL, "topic" varchar(255) NOT NULL, "subscription" bytea NOT NULL, CONSTRAINT "pk_pubsub_subscriptions" PRIMARY KEY ("broker", "name"));

CREATE INDEX "ix_pubsub_subscriptions_broker_topic" ON "pubsub_subscriptions" ("broker", "topic");

COMMENT ON TABLE "pubsub_subscriptions" IS 'A subscription of a broker.';

COMMENT ON COLUMN "pubsub_subscriptions"."broker" IS 'The name of the broker.';

COMMENT ON COLUMN "pubsub_subscriptions"."name" IS 'The name of the subscription.';

COMMENT ON COLUMN "pubsub_subscriptions"."topic" IS 'The topic of the subscription.';

COMMENT ON COLUMN "pubsub_subscriptions"."subscription" IS 'The cloudeko.pubsub.v1.Subscription, with every default filled in.';

CREATE TABLE "pubsub_events" ("broker" varchar(63) NOT NULL, "id" varchar(36) NOT NULL, "topic" varchar(255) NOT NULL, "event" bytea NOT NULL, "publish_time" bigint NOT NULL, CONSTRAINT "pk_pubsub_events" PRIMARY KEY ("broker", "id"));

COMMENT ON TABLE "pubsub_events" IS 'An event that a delivery waits to send.';

COMMENT ON COLUMN "pubsub_events"."broker" IS 'The name of the broker.';

COMMENT ON COLUMN "pubsub_events"."id" IS 'A random UUID of the row, not the id of the event: an event that moves to a dead letter topic is a row of its own.';

COMMENT ON COLUMN "pubsub_events"."topic" IS 'The topic that the event was published to.';

COMMENT ON COLUMN "pubsub_events"."event" IS 'The cloudeko.pubsub.v1.Event.';

COMMENT ON COLUMN "pubsub_events"."publish_time" IS 'When the event was published, in milliseconds since the epoch.';

CREATE TABLE "pubsub_deliveries" ("broker" varchar(63) NOT NULL, "subscription" varchar(255) NOT NULL, "event_id" varchar(36) NOT NULL, "attempt" integer NOT NULL, "due_time" bigint NOT NULL, "lease_id" varchar(32) NOT NULL, CONSTRAINT "pk_pubsub_deliveries" PRIMARY KEY ("broker", "subscription", "event_id"));

CREATE INDEX "ix_pubsub_deliveries_broker_subscription_due_time" ON "pubsub_deliveries" ("broker", "subscription", "due_time");

COMMENT ON TABLE "pubsub_deliveries" IS 'One event that waits for one subscription.';

COMMENT ON COLUMN "pubsub_deliveries"."broker" IS 'The name of the broker.';

COMMENT ON COLUMN "pubsub_deliveries"."subscription" IS 'The name of the subscription.';

COMMENT ON COLUMN "pubsub_deliveries"."event_id" IS 'The id of the row of the event.';

COMMENT ON COLUMN "pubsub_deliveries"."attempt" IS 'How many times the event was sent to the subscription.';

COMMENT ON COLUMN "pubsub_deliveries"."due_time" IS 'When the delivery is due, or when its lease ends while it is leased, in milliseconds since the epoch.';

COMMENT ON COLUMN "pubsub_deliveries"."lease_id" IS 'The id of the lease that holds the delivery, or empty when no lease holds it.';
