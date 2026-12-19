package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.delivery.DeliveryPolicy;
import dev.cloudeko.pubsub.driver.Lease;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

final class MemorySubscription {

  private final MemoryBroker broker;
  private final Subscription subscription;
  private final DeliveryPolicy policy;
  private final Set<MemoryDelivery> deliveries = new LinkedHashSet<>();
  private final Map<String, MemoryDelivery> deliveryById = new HashMap<>();

  MemorySubscription(MemoryBroker broker, Subscription subscription) {
    this.broker = broker;
    this.subscription = subscription;
    this.policy = new DeliveryPolicy(subscription);
  }

  Subscription getSubscription() {
    return subscription;
  }

  void add(Event event) {
    deliveries.add(new MemoryDelivery(this, event, Instant.now()));
  }

  Future<List<Lease>> lease(int count) {
    Instant now = Instant.now();
    List.copyOf(deliveries).stream()
        .filter(delivery -> delivery.getLeaseId() != null && !delivery.getDueTime().isAfter(now))
        .forEach(delivery -> policy.retry(delivery, delivery.getDueTime()));
    Instant deadline = policy.toDeadline(now);
    List<MemoryDelivery> due = deliveries.stream()
        .filter(delivery -> delivery.getLeaseId() == null && !delivery.getDueTime().isAfter(now))
        .sorted(Comparator.comparing(MemoryDelivery::getDueTime))
        .limit(count)
        .toList();
    List<Lease> leases = new ArrayList<>();
    for (MemoryDelivery delivery : due) {
      leases.add(lease(delivery, deadline));
    }
    return Future.succeededFuture(leases);
  }

  private Lease lease(MemoryDelivery delivery, Instant deadline) {
    String id = UUID.randomUUID().toString();
    deliveryById.put(id, delivery);
    delivery.lease(id, deadline);
    return new Lease(id, delivery.getAttempt(), delivery.getEvent(), deadline);
  }

  Future<Void> acknowledge(List<String> acknowledgeIds) {
    return findLeases(acknowledgeIds, Instant.now())
        .compose(leases -> Future.all(leases.stream().map(MemoryDelivery::forget).toList()))
        .mapEmpty();
  }

  Future<Void> setDeadline(List<String> acknowledgeIds, Duration deadline) {
    Instant now = Instant.now();
    return findLeases(acknowledgeIds, now)
        .compose(leases -> Future.all(leases.stream().map(delivery -> policy.setDeadline(delivery, deadline, now))
            .toList()))
        .mapEmpty();
  }

  private Future<List<MemoryDelivery>> findLeases(List<String> acknowledgeIds, Instant now) {
    Optional<String> unleased = acknowledgeIds.stream().filter(id -> !deliveryById.containsKey(id) || !deliveryById.get(id)
        .getDueTime().isAfter(now)).findFirst();
    if (unleased.isPresent()) {
      return Future.failedFuture(new StatusException(GrpcStatus.FAILED_PRECONDITION, "Delivery '" + unleased.get()
          + "' of subscription '" + subscription.getName() + "' is not leased: it is acknowledged, or its lease"
          + " ended."));
    }
    return Future.succeededFuture(acknowledgeIds.stream().map(deliveryById::get).toList());
  }

  void release(MemoryDelivery delivery) {
    deliveryById.remove(delivery.getLeaseId());
  }

  void remove(MemoryDelivery delivery) {
    release(delivery);
    deliveries.remove(delivery);
  }

  Future<Void> publish(String topic, Event event, Map<String, AttributeValue> attributes) {
    return broker.publish(topic, event.toBuilder().putAllAttributes(attributes).build()).mapEmpty();
  }
}
