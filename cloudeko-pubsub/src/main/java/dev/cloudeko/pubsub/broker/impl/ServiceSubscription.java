package dev.cloudeko.pubsub.broker.impl;

import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

final class ServiceSubscription {

  private final Vertx vertx;
  private final Broker broker;
  private final Subscription subscription;
  private final List<DeliveryStreamImpl> streams = new ArrayList<>();

  ServiceSubscription(Vertx vertx, Broker broker, Subscription subscription) {
    this.vertx = vertx;
    this.broker = broker;
    this.subscription = subscription;
  }

  DeliveryStream createStream() {
    DeliveryStreamImpl stream = new DeliveryStreamImpl(vertx, broker, subscription.getName());
    streams.add(stream);
    stream.getEnd().onComplete(_ -> streams.remove(stream));
    return stream;
  }

  boolean hasTopic(String topic) {
    return subscription.getTopic().equals(topic);
  }

  boolean hasStreams() {
    return !streams.isEmpty();
  }

  void wake() {
    List.copyOf(streams).forEach(DeliveryStreamImpl::wake);
  }

  void forget(String acknowledgeId) {
    List.copyOf(streams).forEach(stream -> stream.forget(acknowledgeId));
  }

  void changeDeadline(String acknowledgeId, Instant deadline) {
    streams.forEach(stream -> stream.changeDeadline(acknowledgeId, deadline));
  }

  void delete() {
    List.copyOf(streams).forEach(stream -> stream.fail(new StatusException(GrpcStatus.NOT_FOUND, "Subscription '"
        + subscription.getName() + "' does not exist.")));
  }
}
