CREATE TABLE [pubsub_subscriptions] ([broker] NVARCHAR(63) NOT NULL, [name] NVARCHAR(255) NOT NULL, [topic] NVARCHAR(255) NOT NULL, [subscription] VARBINARY(MAX) NOT NULL, CONSTRAINT [pk_pubsub_subscriptions] PRIMARY KEY ([broker], [name]));

CREATE INDEX [ix_pubsub_subscriptions_broker_topic] ON [pubsub_subscriptions] ([broker], [topic]);

DECLARE @schema_schema_2 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'A subscription of a broker.', @level0type = N'SCHEMA', @level0name = @schema_schema_2, @level1type = N'TABLE', @level1name = N'pubsub_subscriptions';

DECLARE @schema_schema_3 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The name of the broker.', @level0type = N'SCHEMA', @level0name = @schema_schema_3, @level1type = N'TABLE', @level1name = N'pubsub_subscriptions', @level2type = N'COLUMN', @level2name = N'broker';

DECLARE @schema_schema_4 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The name of the subscription.', @level0type = N'SCHEMA', @level0name = @schema_schema_4, @level1type = N'TABLE', @level1name = N'pubsub_subscriptions', @level2type = N'COLUMN', @level2name = N'name';

DECLARE @schema_schema_5 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The topic of the subscription.', @level0type = N'SCHEMA', @level0name = @schema_schema_5, @level1type = N'TABLE', @level1name = N'pubsub_subscriptions', @level2type = N'COLUMN', @level2name = N'topic';

DECLARE @schema_schema_6 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The cloudeko.pubsub.v1.Subscription, with every default filled in.', @level0type = N'SCHEMA', @level0name = @schema_schema_6, @level1type = N'TABLE', @level1name = N'pubsub_subscriptions', @level2type = N'COLUMN', @level2name = N'subscription';

CREATE TABLE [pubsub_events] ([broker] NVARCHAR(63) NOT NULL, [id] NVARCHAR(36) NOT NULL, [topic] NVARCHAR(255) NOT NULL, [event] VARBINARY(MAX) NOT NULL, [publish_time] BIGINT NOT NULL, CONSTRAINT [pk_pubsub_events] PRIMARY KEY ([broker], [id]));

DECLARE @schema_schema_8 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'An event that a delivery waits to send.', @level0type = N'SCHEMA', @level0name = @schema_schema_8, @level1type = N'TABLE', @level1name = N'pubsub_events';

DECLARE @schema_schema_9 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The name of the broker.', @level0type = N'SCHEMA', @level0name = @schema_schema_9, @level1type = N'TABLE', @level1name = N'pubsub_events', @level2type = N'COLUMN', @level2name = N'broker';

DECLARE @schema_schema_10 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'A random UUID of the row, not the id of the event: an event that moves to a dead letter topic is a row of its own.', @level0type = N'SCHEMA', @level0name = @schema_schema_10, @level1type = N'TABLE', @level1name = N'pubsub_events', @level2type = N'COLUMN', @level2name = N'id';

DECLARE @schema_schema_11 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The topic that the event was published to.', @level0type = N'SCHEMA', @level0name = @schema_schema_11, @level1type = N'TABLE', @level1name = N'pubsub_events', @level2type = N'COLUMN', @level2name = N'topic';

DECLARE @schema_schema_12 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The cloudeko.pubsub.v1.Event.', @level0type = N'SCHEMA', @level0name = @schema_schema_12, @level1type = N'TABLE', @level1name = N'pubsub_events', @level2type = N'COLUMN', @level2name = N'event';

DECLARE @schema_schema_13 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'When the event was published, in milliseconds since the epoch.', @level0type = N'SCHEMA', @level0name = @schema_schema_13, @level1type = N'TABLE', @level1name = N'pubsub_events', @level2type = N'COLUMN', @level2name = N'publish_time';

CREATE TABLE [pubsub_deliveries] ([broker] NVARCHAR(63) NOT NULL, [subscription] NVARCHAR(255) NOT NULL, [event_id] NVARCHAR(36) NOT NULL, [attempt] INT NOT NULL, [due_time] BIGINT NOT NULL, [lease_id] NVARCHAR(32) NOT NULL, CONSTRAINT [pk_pubsub_deliveries] PRIMARY KEY ([broker], [subscription], [event_id]));

CREATE INDEX [ix_pubsub_deliveries_broker_subscription_due_time] ON [pubsub_deliveries] ([broker], [subscription], [due_time]);

DECLARE @schema_schema_16 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'One event that waits for one subscription.', @level0type = N'SCHEMA', @level0name = @schema_schema_16, @level1type = N'TABLE', @level1name = N'pubsub_deliveries';

DECLARE @schema_schema_17 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The name of the broker.', @level0type = N'SCHEMA', @level0name = @schema_schema_17, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'broker';

DECLARE @schema_schema_18 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The name of the subscription.', @level0type = N'SCHEMA', @level0name = @schema_schema_18, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'subscription';

DECLARE @schema_schema_19 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The id of the row of the event.', @level0type = N'SCHEMA', @level0name = @schema_schema_19, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'event_id';

DECLARE @schema_schema_20 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'How many times the event was sent to the subscription.', @level0type = N'SCHEMA', @level0name = @schema_schema_20, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'attempt';

DECLARE @schema_schema_21 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'When the delivery is due, or when its lease ends while it is leased, in milliseconds since the epoch.', @level0type = N'SCHEMA', @level0name = @schema_schema_21, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'due_time';

DECLARE @schema_schema_22 sysname = SCHEMA_NAME() EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'The id of the lease that holds the delivery, or empty when no lease holds it.', @level0type = N'SCHEMA', @level0name = @schema_schema_22, @level1type = N'TABLE', @level1name = N'pubsub_deliveries', @level2type = N'COLUMN', @level2name = N'lease_id';
