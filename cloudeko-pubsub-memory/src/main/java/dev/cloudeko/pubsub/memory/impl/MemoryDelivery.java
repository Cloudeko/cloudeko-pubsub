package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.delivery.PendingDelivery;
import io.vertx.core.Future;
import java.time.Instant;
import java.util.Map;

/**
 * One event that waits for one {@link MemorySubscription}: due at a time, or leased until a deadline.
 */
final class MemoryDelivery implements PendingDelivery {

  private final MemorySubscription subscription;
  private final Event event;
  private int attempt;
  private Instant dueTime;
  private String leaseId;

  MemoryDelivery(MemorySubscription subscription, Event event, Instant dueTime) {
    this.subscription = subscription;
    this.event = event;
    this.dueTime = dueTime;
  }

  /**
   * @return the event
   */
  Event getEvent() {
    return event;
  }

  @Override
  public int getAttempt() {
    return attempt;
  }

  /**
   * @return when the delivery is due, or the deadline of its lease while it is leased
   */
  Instant getDueTime() {
    return dueTime;
  }

  /**
   * @return the id of its lease, or {@code null} when it is not leased
   */
  String getLeaseId() {
    return leaseId;
  }

  /**
   * Leases the delivery, as one more send.
   *
   * @param id the id of the lease
   * @param deadline when the lease ends
   */
  void lease(String id, Instant deadline) {
    leaseId = id;
    dueTime = deadline;
    attempt++;
  }

  @Override
  public Future<Void> forget() {
    subscription.remove(this);
    return Future.succeededFuture();
  }

  @Override
  public Future<Void> sendAgain(Instant dueTime) {
    subscription.release(this);
    leaseId = null;
    this.dueTime = dueTime;
    return Future.succeededFuture();
  }

  @Override
  public Future<Void> moveToDeadLetter(String topic, Map<String, AttributeValue> attributes) {
    return subscription.publish(topic, event, attributes).compose(_ -> forget());
  }
}
