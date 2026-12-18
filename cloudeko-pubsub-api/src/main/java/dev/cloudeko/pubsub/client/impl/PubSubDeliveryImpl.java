package dev.cloudeko.pubsub.client.impl;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.client.AcknowledgeAction;
import dev.cloudeko.pubsub.client.PubSubDelivery;
import dev.cloudeko.pubsub.client.PubSubEvent;
import io.vertx.core.Future;

/**
 * A {@link PubSubDelivery} of a stream, which its broker acknowledges.
 */
final class PubSubDeliveryImpl implements PubSubDelivery {

  private final PubSubBrokerImpl broker;
  private final String subscription;
  private final Delivery delivery;
  private final PubSubEvent event;

  PubSubDeliveryImpl(PubSubBrokerImpl broker, String subscription, Delivery delivery) {
    this.broker = broker;
    this.subscription = subscription;
    this.delivery = delivery;
    this.event = new IncomingEvent(delivery.getEvent()).toPubSubEvent();
  }

  @Override
  public int getAttempt() {
    return delivery.getAttempt();
  }

  @Override
  public PubSubEvent getEvent() {
    return event;
  }

  @Override
  public Future<Void> acknowledge(AcknowledgeAction action) {
    return broker.acknowledge(AcknowledgeRequest.newBuilder()
        .setName(subscription)
        .setDeliveryId(delivery.getDeliveryId())
        .setAction(switch (action) {
          case ACCEPT -> AcknowledgeRequest.Action.ACCEPT;
          case RETRY -> AcknowledgeRequest.Action.RETRY;
          case REJECT -> AcknowledgeRequest.Action.REJECT;
        })
        .build());
  }
}
