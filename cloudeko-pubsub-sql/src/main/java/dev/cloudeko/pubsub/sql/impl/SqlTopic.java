package dev.cloudeko.pubsub.sql.impl;

import static dev.cloudeko.database.filter.Filter.and;
import static dev.cloudeko.database.filter.Filter.eq;

import dev.cloudeko.data.Table;
import dev.cloudeko.database.Query;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.sql.table.DeliveryRow;
import dev.cloudeko.pubsub.sql.table.EventRow;
import dev.cloudeko.pubsub.sql.table.SubscriptionRow;
import io.vertx.core.Future;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A topic of a {@link SqlBroker}, which keeps an event as one row of {@code pubsub_events} and one row of
 * {@code pubsub_deliveries} for each subscription of the topic.
 */
final class SqlTopic {

  private final SqlBroker broker;
  private final String name;

  SqlTopic(SqlBroker broker, String name) {
    this.broker = broker;
    this.name = name;
  }

  /**
   * Keeps an event for each subscription of the topic, due at once. Run it in a transaction.
   *
   * @param event the event
   * @return done once the tables hold the event, or nothing when the topic has no subscription
   */
  Future<Void> publish(Event event) {
    Table<SubscriptionRow> subscriptions = broker.getSubscriptions();
    Query query = subscriptions.query().where(and(eq("broker", broker.getName()), eq("topic", name)));
    return subscriptions.list(query).compose(rows -> rows.isEmpty() ? Future.succeededFuture() : insert(event, rows));
  }

  private Future<Void> insert(Event event, List<SubscriptionRow> subscriptionRows) {
    long now = Instant.now().toEpochMilli();
    String id = UUID.randomUUID().toString();
    EventRow eventRow = EventRow.newBuilder()
        .setBroker(broker.getName())
        .setId(id)
        .setTopic(name)
        .setEvent(event.toByteString())
        .setPublishTime(now)
        .build();
    List<DeliveryRow> deliveryRows = subscriptionRows.stream()
        .map(subscription -> DeliveryRow.newBuilder()
            .setBroker(broker.getName())
            .setSubscription(subscription.getName())
            .setEventId(id)
            .setDueTime(now)
            .build())
        .toList();
    Table<DeliveryRow> deliveries = broker.getDeliveries();
    return broker.getEvents().execute(List.of(eventRow), null)
        .compose(_ -> deliveries.execute(deliveryRows, null))
        .mapEmpty();
  }
}
