package dev.cloudeko.pubsub.sql.impl;

import static dev.cloudeko.database.filter.Filter.and;
import static dev.cloudeko.database.filter.Filter.eq;
import static dev.cloudeko.database.filter.Filter.gt;
import static dev.cloudeko.database.filter.Filter.in;
import static dev.cloudeko.database.filter.Filter.lte;
import static dev.cloudeko.database.filter.Filter.ne;

import dev.cloudeko.data.Table;
import dev.cloudeko.database.UpdateQuery;
import dev.cloudeko.database.filter.Filter;
import dev.cloudeko.pubsub.delivery.DeliveryPolicy;
import dev.cloudeko.pubsub.driver.Lease;
import dev.cloudeko.pubsub.sql.table.DeliveryRow;
import dev.cloudeko.pubsub.sql.table.EventRow;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Leases a subscription's rows of {@code pubsub_deliveries} with one update that sets a random lease id, so two
 * services never lease the same row. An acknowledge id is {@code <LEASE_ID>:<EVENT_ID>}.
 */
final class SqlSubscription {

  private static final int MAXIMUM_OVERDUE_LEASES = 100;

  private final SqlBroker broker;
  private final String name;
  private final DeliveryPolicy policy;
  private final Table<DeliveryRow> deliveries;
  private final Filter ofSubscription;

  SqlSubscription(SqlBroker broker, String name, DeliveryPolicy policy) {
    this.broker = broker;
    this.name = name;
    this.policy = policy;
    this.deliveries = broker.getDeliveries();
    this.ofSubscription = and(eq("broker", broker.getName()), eq("subscription", name));
  }

  Future<List<Lease>> lease(int count) {
    Instant now = Instant.now();
    return retryOverdueLeases(now)
        .compose(_ -> deliveries.list(deliveries.query().where(and(ofSubscription, eq("lease_id", ""), lte(
            "due_time", now.toEpochMilli()))).orderBy("due_time").limit(count)))
        .compose(dueRows -> dueRows.isEmpty() ? Future.succeededFuture(List.of()) : take(dueRows, now));
  }

  Future<Void> acknowledge(List<String> acknowledgeIds) {
    Instant now = Instant.now();
    return broker.getDatabase().transaction(_ -> changeLeases(acknowledgeIds, now, SqlDelivery::forget));
  }

  Future<Void> setDeadline(List<String> acknowledgeIds, Duration deadline) {
    Instant now = Instant.now();
    Function<SqlDelivery, Future<Void>> change = delivery -> policy.setDeadline(delivery, deadline, now);
    return broker.getDatabase().transaction(_ -> changeLeases(acknowledgeIds, now, change));
  }

  private Future<Void> changeLeases(List<String> acknowledgeIds, Instant now,
      Function<SqlDelivery, Future<Void>> change) {
    List<String> eventIds = acknowledgeIds.stream()
        .map(acknowledgeId -> acknowledgeId.substring(acknowledgeId.indexOf(':') + 1))
        .toList();
    Filter leased = and(ofSubscription, in("event_id", eventIds), ne("lease_id", ""), gt("due_time", now
        .toEpochMilli()));
    return deliveries.list(deliveries.query().where(leased))
        .compose(rows -> changeRows(acknowledgeIds, rows, change));
  }

  private Future<Void> changeRows(List<String> acknowledgeIds, List<DeliveryRow> rows,
      Function<SqlDelivery, Future<Void>> change) {
    Map<String, DeliveryRow> rowByAcknowledgeId = rows.stream()
        .collect(Collectors.toMap(row -> row.getLeaseId() + ":" + row.getEventId(), Function.identity()));
    Optional<String> unleased = acknowledgeIds.stream().filter(id -> !rowByAcknowledgeId.containsKey(id)).findFirst();
    if (unleased.isPresent()) {
      return Future.failedFuture(new StatusException(GrpcStatus.FAILED_PRECONDITION, "Delivery '" + unleased.get()
          + "' of subscription '" + name + "' is not leased: it is acknowledged, or its lease ended."));
    }
    Future<Void> changes = Future.succeededFuture();
    for (String acknowledgeId : acknowledgeIds) {
      SqlDelivery delivery = new SqlDelivery(broker, rowByAcknowledgeId.get(acknowledgeId));
      changes = changes.compose(_ -> change.apply(delivery));
    }
    return changes;
  }

  private Future<Void> retryOverdueLeases(Instant now) {
    Filter overdue = and(ofSubscription, ne("lease_id", ""), lte("due_time", now.toEpochMilli()));
    return deliveries.list(deliveries.query().where(overdue).limit(MAXIMUM_OVERDUE_LEASES))
        .compose(rows -> Future.join(rows.stream()
            .map(row -> policy.retry(new SqlDelivery(broker, row), Instant.ofEpochMilli(row.getDueTime())))
            .toList()))
        .<Void> mapEmpty()
        .otherwiseEmpty();
  }

  private Future<List<Lease>> take(List<DeliveryRow> dueRows, Instant now) {
    String leaseId = UUID.randomUUID().toString().replace("-", "");
    Instant deadline = policy.toDeadline(now);
    List<String> eventIds = dueRows.stream().map(DeliveryRow::getEventId).toList();
    UpdateQuery update = deliveries.update()
        .set("lease_id", leaseId)
        .set("due_time", deadline.toEpochMilli())
        .increment("attempt", 1)
        .where(and(ofSubscription, eq("lease_id", ""), lte("due_time", now.toEpochMilli()), in("event_id",
            eventIds)));
    return deliveries.execute(update)
        .compose(_ -> deliveries.list(deliveries.query().where(and(ofSubscription, eq("lease_id", leaseId)))))
        .compose(leaseRows -> readLeases(leaseRows, deadline));
  }

  private Future<List<Lease>> readLeases(List<DeliveryRow> leaseRows, Instant deadline) {
    Table<EventRow> events = broker.getEvents();
    List<String> eventIds = leaseRows.stream().map(DeliveryRow::getEventId).toList();
    return events.list(events.query().where(and(eq("broker", broker.getName()), in("id", eventIds))))
        .map(eventRows -> eventRows.stream().collect(Collectors.toMap(EventRow::getId, Function.identity())))
        .map(eventById -> leaseRows.stream()
            .filter(row -> eventById.containsKey(row.getEventId()))
            .map(row -> new Lease(row.getLeaseId() + ":" + row.getEventId(), row.getAttempt(), broker.toEvent(eventById
                .get(row.getEventId())), deadline))
            .toList());
  }
}
