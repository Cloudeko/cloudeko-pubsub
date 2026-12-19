package dev.cloudeko.pubsub.broker.impl;

import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class ServiceBrokerImpl implements ServiceBroker {

  private final Vertx vertx;
  private final Broker broker;
  private final Map<String, ServiceSubscription> subscriptionByName = new HashMap<>();

  public ServiceBrokerImpl(Vertx vertx, Broker broker) {
    this.vertx = vertx;
    this.broker = broker;
  }

  @Override
  public String getName() {
    return broker.getName();
  }

  @Override
  public Future<String> publish(String topic, Event event) {
    return broker.publish(topic, event).compose(eventId -> wake(topic, eventId));
  }

  @Override
  public Future<Subscription> createSubscription(Subscription subscription) {
    return broker.createSubscription(subscription).compose(existing -> existing.equals(subscription)
        ? Future.succeededFuture(existing)
        : Future.failedFuture(new StatusException(GrpcStatus.ALREADY_EXISTS, "Subscription '" + subscription.getName()
            + "' exists with other settings.")));
  }

  @Override
  public Future<Subscription> getSubscription(String name) {
    return broker.getSubscription(name).map(subscription -> subscription.orElseThrow(
        () -> new StatusException(GrpcStatus.NOT_FOUND, "Subscription '" + name + "' does not exist.")));
  }

  @Override
  public Future<List<Subscription>> listSubscriptions() {
    return broker.listSubscriptions();
  }

  @Override
  public Future<Void> deleteSubscription(String name) {
    return broker.deleteSubscription(name).compose(isDeleted -> endStreams(name, isDeleted));
  }

  @Override
  public Future<Void> acknowledge(String subscription, List<String> acknowledgeIds) {
    return broker.acknowledge(subscription, acknowledgeIds).compose(_ -> forget(subscription, acknowledgeIds));
  }

  @Override
  public Future<Void> setDeadline(String subscription, List<String> acknowledgeIds, Duration deadline) {
    return broker.setDeadline(subscription, acknowledgeIds, deadline)
        .compose(_ -> changeDeadline(subscription, acknowledgeIds, deadline));
  }

  @Override
  public Future<DeliveryStream> pull(String subscription) {
    return getSubscription(subscription).compose(this::openStream);
  }

  private Future<String> wake(String topic, String eventId) {
    List.copyOf(subscriptionByName.values()).stream()
        .filter(subscription -> subscription.hasTopic(topic))
        .forEach(ServiceSubscription::wake);
    return Future.succeededFuture(eventId);
  }

  private Future<DeliveryStream> openStream(Subscription subscription) {
    ServiceSubscription serviceSubscription = subscriptionByName.computeIfAbsent(subscription.getName(),
        _ -> new ServiceSubscription(vertx, broker, subscription));
    DeliveryStream stream = serviceSubscription.createStream();
    stream.getEnd().onComplete(_ -> {
      if (!serviceSubscription.hasStreams()) {
        subscriptionByName.remove(subscription.getName(), serviceSubscription);
      }
    });
    return Future.succeededFuture(stream);
  }

  private Future<Void> endStreams(String name, boolean isDeleted) {
    if (!isDeleted) {
      return Future.failedFuture(new StatusException(GrpcStatus.NOT_FOUND, "Subscription '" + name
          + "' does not exist."));
    }
    ServiceSubscription subscription = subscriptionByName.get(name);
    if (subscription != null) {
      subscription.delete();
    }
    return Future.succeededFuture();
  }

  private Future<Void> forget(String name, List<String> acknowledgeIds) {
    ServiceSubscription subscription = subscriptionByName.get(name);
    if (subscription != null) {
      acknowledgeIds.forEach(subscription::forget);
    }
    return Future.succeededFuture();
  }

  private Future<Void> changeDeadline(String name, List<String> acknowledgeIds, Duration wait) {
    if (wait.isZero()) {
      return forget(name, acknowledgeIds);
    }
    Instant deadline = Instant.now().plus(wait);
    ServiceSubscription subscription = subscriptionByName.get(name);
    if (subscription != null) {
      acknowledgeIds.forEach(acknowledgeId -> subscription.changeDeadline(acknowledgeId, deadline));
    }
    return Future.succeededFuture();
  }
}
