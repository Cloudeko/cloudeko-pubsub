package dev.cloudeko.pubsub.memory.impl;

import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.driver.Broker;
import dev.cloudeko.pubsub.driver.Lease;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

final class MemoryBroker implements Broker {

  private final String name;
  private final Map<String, MemorySubscription> subscriptionByName = new TreeMap<>();

  MemoryBroker(String name) {
    this.name = name;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public Future<String> publish(String topic, Event event) {
    subscriptionByName.values().stream()
        .filter(subscription -> subscription.getSubscription().getTopic().equals(topic))
        .forEach(subscription -> subscription.add(event));
    return Future.succeededFuture(event.getId());
  }

  @Override
  public Future<Subscription> createSubscription(Subscription subscription) {
    MemorySubscription memorySubscription = subscriptionByName.computeIfAbsent(subscription.getName(),
        _ -> new MemorySubscription(this, subscription));
    return Future.succeededFuture(memorySubscription.getSubscription());
  }

  @Override
  public Future<Optional<Subscription>> getSubscription(String name) {
    Optional<MemorySubscription> subscription = Optional.ofNullable(subscriptionByName.get(name));
    return Future.succeededFuture(subscription.map(MemorySubscription::getSubscription));
  }

  @Override
  public Future<List<Subscription>> listSubscriptions() {
    return Future.succeededFuture(subscriptionByName.values().stream().map(MemorySubscription::getSubscription)
        .toList());
  }

  @Override
  public Future<Boolean> deleteSubscription(String name) {
    return Future.succeededFuture(subscriptionByName.remove(name) != null);
  }

  @Override
  public Future<List<Lease>> lease(String subscriptionName, int count) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.lease(count));
  }

  @Override
  public Future<Void> acknowledge(String subscriptionName, List<String> acknowledgeIds) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.acknowledge(acknowledgeIds));
  }

  @Override
  public Future<Void> setDeadline(String subscriptionName, List<String> acknowledgeIds, Duration deadline) {
    return findSubscription(subscriptionName).compose(subscription -> subscription.setDeadline(acknowledgeIds, deadline));
  }

  private Future<MemorySubscription> findSubscription(String name) {
    MemorySubscription subscription = subscriptionByName.get(name);
    return subscription == null ? Future.failedFuture(new StatusException(GrpcStatus.NOT_FOUND, "Subscription '"
        + name + "' does not exist.")) : Future.succeededFuture(subscription);
  }
}
