CREATE TABLE `pubsub_subscriptions` (`broker` VARCHAR(63) NOT NULL COMMENT 'The name of the broker.', `name` VARCHAR(255) NOT NULL COMMENT 'The name of the subscription.', `topic` VARCHAR(255) NOT NULL COMMENT 'The topic of the subscription.', `subscription` LONGBLOB NOT NULL COMMENT 'The cloudeko.pubsub.v1.Subscription, with every default filled in.', CONSTRAINT `pk_pubsub_subscriptions` PRIMARY KEY (`broker`, `name`));

CREATE INDEX `ix_pubsub_subscriptions_broker_topic` ON `pubsub_subscriptions` (`broker`, `topic`);

ALTER TABLE `pubsub_subscriptions` COMMENT = 'A subscription of a broker.';

CREATE TABLE `pubsub_events` (`broker` VARCHAR(63) NOT NULL COMMENT 'The name of the broker.', `id` VARCHAR(36) NOT NULL COMMENT 'A random UUID of the row, not the id of the event: an event that moves to a dead letter topic is a row of its own.', `topic` VARCHAR(255) NOT NULL COMMENT 'The topic that the event was published to.', `event` LONGBLOB NOT NULL COMMENT 'The cloudeko.pubsub.v1.Event.', `publish_time` BIGINT NOT NULL COMMENT 'When the event was published, in milliseconds since the epoch.', CONSTRAINT `pk_pubsub_events` PRIMARY KEY (`broker`, `id`));

ALTER TABLE `pubsub_events` COMMENT = 'An event that a delivery waits to send.';

CREATE TABLE `pubsub_deliveries` (`broker` VARCHAR(63) NOT NULL COMMENT 'The name of the broker.', `subscription` VARCHAR(255) NOT NULL COMMENT 'The name of the subscription.', `event_id` VARCHAR(36) NOT NULL COMMENT 'The id of the row of the event.', `attempt` INT NOT NULL COMMENT 'How many times the event was sent to the subscription.', `due_time` BIGINT NOT NULL COMMENT 'When the delivery is due, or when its lease ends while it is leased, in milliseconds since the epoch.', `lease_id` VARCHAR(32) NOT NULL COMMENT 'The id of the lease that holds the delivery, or empty when no lease holds it.', CONSTRAINT `pk_pubsub_deliveries` PRIMARY KEY (`broker`, `subscription`, `event_id`));

CREATE INDEX `ix_pubsub_deliveries_broker_subscription_due_time` ON `pubsub_deliveries` (`broker`, `subscription`, `due_time`);

ALTER TABLE `pubsub_deliveries` COMMENT = 'One event that waits for one subscription.';
