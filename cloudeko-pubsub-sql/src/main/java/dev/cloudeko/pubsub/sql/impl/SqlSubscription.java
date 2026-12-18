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
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest.Action;
import dev.cloudeko.pubsub.delivery.DeliveryPolicy;
import dev.cloudeko.pubsub.driver.Lease;
import dev.cloudeko.pubsub.sql.table.DeliveryRow;
import dev.cloudeko.pubsub.sql.table.EventRow;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * A subscription of a {@link SqlBroker}, with its delivery rules, which leases its rows of {@code pubsub_deliveries}.
 * A lease marks its rows with a random lease id, and sets their {@code due_time} to its deadline, in one update that
 * takes only rows that no lease holds. Two services that lease at the same time never take one row. The id of a
 * delivery is {@code <LEASE_ID>:<EVENT_ID>}.
 */
final class SqlSubscription {

  private static final int MAXIMUM_OVERDUE_LEASES = 100;

  private final SqlBroker broker;
  private final String name;
  private final DeliveryPolicy policy;
  private final Table<DeliveryRow> deliveries;

  SqlSubscription(SqlBroker broker, String name, DeliveryPolicy policy) {
    this.broker = broker;
    this.name = name;
    this.policy = policy;
    this.deliveries = broker.getDeliveries();
  }

  /**
   * Applies {@code RETRY} to the leases that ended, then leases due deliveries, oldest due first.
   *
   * @param count the most deliveries to lease
   * @return the leases
   */
  Future<List<Lease>> lease(int count) {
    Instant now = Instant.now();
    return retryOverdueLeases(now)
        .compose(_ -> deliveries.list(deliveries.query().where(and(ofSubscription(), dueFilter(now))).orderBy(
            "due_time").limit(count)))
        .compose(dueRows -> dueRows.isEmpty() ? Future.succeededFuture(List.of()) : take(dueRows, now));
  }

  /**
   * Applies an action to a leased delivery.
   *
   * @param deliveryId the id of the delivery
   * @param action the action
   * @return done once the action is applied, or {@code FAILED_PRECONDITION} when no lease of that id is open
   */
  Future<Void> acknowledge(String deliveryId, Action action) {
    Instant now = Instant.now();
    StatusException noLease = new StatusException(GrpcStatus.FAILED_PRECONDITION, "Delivery '" + deliveryId
        + "' of subscription '" + name + "' is not leased: it is acknowledged, or its lease ended.");
    return findLease(deliveryId, now)
        .map(row -> row.orElseThrow(() -> noLease))
        .compose(row -> policy.acknowledge(new SqlDelivery(broker, row), action, now));
  }

  private Future<Void> retryOverdueLeases(Instant now) {
    Filter overdue = and(ofSubscription(), ne("lease_id", ""), lte("due_time", now.toEpochMilli()));
    return deliveries.list(deliveries.query().where(overdue).limit(MAXIMUM_OVERDUE_LEASES))
        .compose(this::retryAll);
  }

  private Future<Void> retryAll(List<DeliveryRow> rows) {
    List<Future<Void>> retries = rows.stream().map(this::retry).toList();
    return Future.join(retries).<Void> mapEmpty().otherwiseEmpty();
  }

  private Future<Void> retry(DeliveryRow row) {
    return policy.acknowledge(new SqlDelivery(broker, row), Action.RETRY, Instant.ofEpochMilli(row.getDueTime()));
  }

  private Future<Optional<DeliveryRow>> findLease(String deliveryId, Instant now) {
    int colon = deliveryId.indexOf(':');
    if (colon < 0) {
      return Future.succeededFuture(Optional.empty());
    }
    Filter lease = and(ofSubscription(), eq("event_id", deliveryId.substring(colon + 1)), eq("lease_id", deliveryId
        .substring(0, colon)), gt("due_time", now.toEpochMilli()));
    return deliveries.first(deliveries.query().where(lease));
  }

  private Future<List<Lease>> take(List<DeliveryRow> dueRows, Instant now) {
    String leaseId = UUID.randomUUID().toString().replace("-", "");
    Instant deadline = policy.toDeadline(now);
    List<String> eventIds = dueRows.stream().map(DeliveryRow::getEventId).toList();
    UpdateQuery update = deliveries.update()
        .set("lease_id", leaseId)
        .set("due_time", deadline.toEpochMilli())
        .increment("attempt", 1)
        .where(and(ofSubscription(), dueFilter(now), in("event_id", eventIds)));
    return deliveries.execute(update)
        .compose(_ -> deliveries.list(deliveries.query().where(and(ofSubscription(), eq("lease_id", leaseId)))))
        .compose(leaseRows -> readLeases(leaseRows, deadline));
  }

  private Future<List<Lease>> readLeases(List<DeliveryRow> leaseRows, Instant deadline) {
    Table<EventRow> events = broker.getEvents();
    List<String> eventIds = leaseRows.stream().map(DeliveryRow::getEventId).toList();
    return events.list(events.query().where(and(eq("broker", broker.getName()), in("id", eventIds))))
        .map(eventRows -> eventRows.stream().collect(Collectors.toMap(EventRow::getId, Function.identity())))
        .map(eventById -> toLeases(leaseRows, eventById, deadline));
  }

  private List<Lease> toLeases(List<DeliveryRow> leaseRows, Map<String, EventRow> eventById, Instant deadline) {
    return leaseRows.stream()
        .filter(row -> eventById.containsKey(row.getEventId()))
        .map(row -> new Lease(row.getLeaseId() + ":" + row.getEventId(), row.getAttempt(), broker.toEvent(eventById
            .get(row.getEventId())), deadline))
        .toList();
  }

  private Filter ofSubscription() {
    return and(eq("broker", broker.getName()), eq("subscription", name));
  }

  private Filter dueFilter(Instant now) {
    return and(eq("lease_id", ""), lte("due_time", now.toEpochMilli()));
  }
}
