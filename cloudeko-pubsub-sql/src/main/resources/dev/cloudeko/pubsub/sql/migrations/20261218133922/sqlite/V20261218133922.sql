CREATE TABLE "pubsub_subscriptions" ("broker" TEXT NOT NULL, "name" TEXT NOT NULL, "topic" TEXT NOT NULL, "subscription" BLOB NOT NULL, CONSTRAINT "pk_pubsub_subscriptions" PRIMARY KEY ("broker", "name"));

CREATE INDEX "ix_pubsub_subscriptions_broker_topic" ON "pubsub_subscriptions" ("broker", "topic");

CREATE TABLE "pubsub_events" ("broker" TEXT NOT NULL, "id" TEXT NOT NULL, "topic" TEXT NOT NULL, "event" BLOB NOT NULL, "publish_time" INTEGER NOT NULL, CONSTRAINT "pk_pubsub_events" PRIMARY KEY ("broker", "id"));

CREATE TABLE "pubsub_deliveries" ("broker" TEXT NOT NULL, "subscription" TEXT NOT NULL, "event_id" TEXT NOT NULL, "attempt" INTEGER NOT NULL, "due_time" INTEGER NOT NULL, "lease_id" TEXT NOT NULL, CONSTRAINT "pk_pubsub_deliveries" PRIMARY KEY ("broker", "subscription", "event_id"));

CREATE INDEX "ix_pubsub_deliveries_broker_subscription_due_time" ON "pubsub_deliveries" ("broker", "subscription", "due_time");
