package dev.cloudeko.pubsub.sql.impl;

import static dev.cloudeko.database.filter.Filter.and;
import static dev.cloudeko.database.filter.Filter.eq;

import dev.cloudeko.data.Table;
import dev.cloudeko.database.Query;
import dev.cloudeko.database.UpdateQuery;
import dev.cloudeko.database.filter.Filter;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.delivery.PendingDelivery;
import dev.cloudeko.pubsub.sql.table.DeliveryRow;
import dev.cloudeko.pubsub.sql.table.EventRow;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.Map;

/**
 * A leased row of {@code pubsub_deliveries}. Each change applies only while the lease of the row holds it, so two
 * services that change one delivery at the same time change it once.
 */
final class SqlDelivery implements PendingDelivery {

  private final SqlBroker broker;
  private final DeliveryRow row;

  SqlDelivery(SqlBroker broker, DeliveryRow row) {
    this.broker = broker;
    this.row = row;
  }

  @Override
  public int getAttempt() {
    return row.getAttempt();
  }

  @Override
  public Future<Void> forget() {
    return broker.getDatabase().transaction(_ -> delete());
  }

  @Override
  public Future<Void> sendAgain(Instant dueTime) {
    UpdateQuery update = broker.getDeliveries().update()
        .set("lease_id", "")
        .set("due_time", dueTime.toEpochMilli())
        .where(leaseFilter());
    return broker.getDeliveries().execute(update).compose(this::checkLease);
  }

  @Override
  public Future<Void> moveToDeadLetter(String topic, Map<String, AttributeValue> attributes) {
    return broker.getDatabase().transaction(_ -> publishToDeadLetter(topic, attributes).compose(_ -> delete()));
  }

  private Future<Void> publishToDeadLetter(String topic, Map<String, AttributeValue> attributes) {
    Table<EventRow> events = broker.getEvents();
    Query query = events.query().where(and(eq("broker", row.getBroker()), eq("id", row.getEventId())));
    return events.first(query).compose(eventRow -> eventRow.isEmpty() ? Future.succeededFuture()
        : publish(topic, broker.toEvent(eventRow.get()), attributes));
  }

  private Future<Void> publish(String topic, Event event, Map<String, AttributeValue> attributes) {
    Event deadLetter = event.toBuilder().putAllAttributes(attributes).build();
    return new SqlTopic(broker, topic).publish(deadLetter);
  }

  private Future<Void> delete() {
    return broker.getDeliveries().execute(broker.getDeliveries().delete().where(leaseFilter()))
        .compose(this::checkLease)
        .compose(_ -> broker.deleteEventWithoutDeliveries(row.getEventId()));
  }

  private Future<Void> checkLease(long rows) {
    if (rows == 1) {
      return Future.succeededFuture();
    }
    return Future.failedFuture(new StatusException(GrpcStatus.FAILED_PRECONDITION, "Delivery '" + row.getLeaseId()
        + ":" + row.getEventId() + "' of subscription '" + row.getSubscription() + "' is not leased: it is"
        + " acknowledged, or its lease ended."));
  }

  private Filter leaseFilter() {
    return and(eq("broker", row.getBroker()), eq("subscription", row.getSubscription()), eq("event_id", row
        .getEventId()), eq("lease_id", row.getLeaseId()));
  }
}
