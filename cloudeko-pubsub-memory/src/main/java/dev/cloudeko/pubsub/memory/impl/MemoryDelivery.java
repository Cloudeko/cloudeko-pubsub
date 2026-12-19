package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.delivery.PendingDelivery;
import io.vertx.core.Future;
import java.time.Instant;
import java.util.Map;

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

  Event getEvent() {
    return event;
  }

  @Override
  public int getAttempt() {
    return attempt;
  }

  Instant getDueTime() {
    return dueTime;
  }

  String getLeaseId() {
    return leaseId;
  }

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
  public Future<Void> changeDeadline(Instant deadline) {
    dueTime = deadline;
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
