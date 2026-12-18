package dev.cloudeko.pubsub.broker.impl;

import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Vertx;
import java.util.ArrayList;
import java.util.List;

/**
 * A subscription of a {@link ServiceBrokerImpl} while it has open streams: its settings, and the streams that read
 * it. A stream leaves once it ends.
 */
final class ServiceSubscription {

  private final Vertx vertx;
  private final Broker broker;
  private final Subscription settings;
  private final List<DeliveryStreamImpl> streams = new ArrayList<>();

  ServiceSubscription(Vertx vertx, Broker broker, Subscription settings) {
    this.vertx = vertx;
    this.broker = broker;
    this.settings = settings;
  }

  /**
   * @return the name of the subscription
   */
  String getName() {
    return settings.getName();
  }

  /**
   * Starts a stream of the subscription, until it ends.
   *
   * @return the stream
   */
  DeliveryStream stream() {
    DeliveryStreamImpl stream = new DeliveryStreamImpl(vertx, broker, settings.getName());
    streams.add(stream);
    stream.getEnd().onComplete(_ -> streams.remove(stream));
    return stream;
  }

  /**
   * @param topic a topic
   * @return {@code true} when the subscription is of the topic
   */
  boolean hasTopic(String topic) {
    return settings.getTopic().equals(topic);
  }

  /**
   * @return {@code true} when a stream of the subscription is open
   */
  boolean hasStreams() {
    return !streams.isEmpty();
  }

  /**
   * Wakes every stream of the subscription, so each leases the deliveries that are due.
   */
  void wake() {
    List.copyOf(streams).forEach(DeliveryStreamImpl::wake);
  }

  /**
   * Tells every stream of the subscription that a delivery is acknowledged.
   *
   * @param deliveryId the id of the delivery
   */
  void forget(String deliveryId) {
    List.copyOf(streams).forEach(stream -> stream.forget(deliveryId));
  }

  /**
   * Ends every stream of the subscription with a failure.
   *
   * @param failure the failure
   */
  void fail(Throwable failure) {
    List.copyOf(streams).forEach(stream -> stream.fail(failure));
  }
}
