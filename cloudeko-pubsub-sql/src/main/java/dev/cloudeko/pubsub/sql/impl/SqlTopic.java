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

final class SqlTopic {

  private final SqlBroker broker;
  private final String name;

  SqlTopic(SqlBroker broker, String name) {
    this.broker = broker;
    this.name = name;
  }

  /**
   * Inserts an event and one delivery for each of the topic's subscriptions. Call it in a transaction.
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
