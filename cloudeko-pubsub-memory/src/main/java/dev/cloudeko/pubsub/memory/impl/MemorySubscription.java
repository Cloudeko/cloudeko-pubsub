package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest.Action;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.delivery.DeliveryPolicy;
import dev.cloudeko.pubsub.driver.Lease;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * One subscription of a {@link MemoryBroker}, and the deliveries that wait for it.
 */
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

  /**
   * @return the subscription
   */
  Subscription getSubscription() {
    return subscription;
  }

  /**
   * Keeps an event for the subscription, due at once.
   *
   * @param event the event
   */
  void add(Event event) {
    deliveries.add(new MemoryDelivery(this, event, Instant.now()));
  }

  /**
   * Leases due deliveries, oldest due first, after a {@code RETRY} of each lease that ended.
   *
   * @param count the most deliveries to lease
   * @return the leases
   */
  Future<List<Lease>> lease(int count) {
    Instant now = Instant.now();
    List.copyOf(deliveries).stream()
        .filter(delivery -> delivery.getLeaseId() != null && !delivery.getDueTime().isAfter(now))
        .forEach(delivery -> policy.acknowledge(delivery, Action.RETRY, delivery.getDueTime()));
    Instant deadline = policy.toDeadline(now);
    List<MemoryDelivery> due = deliveries.stream()
        .filter(delivery -> delivery.getLeaseId() == null && !delivery.getDueTime().isAfter(now))
        .sorted(Comparator.comparing(MemoryDelivery::getDueTime))
        .limit(count)
        .toList();
    return Future.succeededFuture(due.stream().map(delivery -> lease(delivery, deadline)).toList());
  }

  private Lease lease(MemoryDelivery delivery, Instant deadline) {
    String id = UUID.randomUUID().toString();
    deliveryById.put(id, delivery);
    delivery.lease(id, deadline);
    return new Lease(id, delivery.getAttempt(), delivery.getEvent(), deadline);
  }

  /**
   * Applies an action to a leased delivery.
   *
   * @param deliveryId the id of the delivery, as its lease gave it
   * @param action the action
   * @return done once the action is applied, or {@code FAILED_PRECONDITION} when no lease of that id is open
   */
  Future<Void> acknowledge(String deliveryId, Action action) {
    MemoryDelivery delivery = deliveryById.get(deliveryId);
    if (delivery == null || !delivery.getDueTime().isAfter(Instant.now())) {
      return Future.failedFuture(new StatusException(GrpcStatus.FAILED_PRECONDITION, "Delivery '" + deliveryId
          + "' of subscription '" + subscription.getName() + "' is not leased: it is acknowledged, or its lease"
          + " ended."));
    }
    return policy.acknowledge(delivery, action, Instant.now());
  }

  /**
   * Ends the lease of a delivery.
   *
   * @param delivery the delivery
   */
  void release(MemoryDelivery delivery) {
    deliveryById.remove(delivery.getLeaseId());
  }

  /**
   * Forgets a delivery.
   *
   * @param delivery the delivery
   */
  void remove(MemoryDelivery delivery) {
    release(delivery);
    deliveries.remove(delivery);
  }

  /**
   * Publishes an event to another topic of the broker, with more attributes.
   *
   * @param topic the topic
   * @param event the event
   * @param attributes the attributes to add
   * @return done once the broker holds the event
   */
  Future<Void> publish(String topic, Event event, Map<String, AttributeValue> attributes) {
    return broker.publish(topic, event.toBuilder().putAllAttributes(attributes).build()).mapEmpty();
  }
}
