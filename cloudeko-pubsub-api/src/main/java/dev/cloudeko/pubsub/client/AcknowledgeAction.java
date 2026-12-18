package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;

/**
 * What a subscriber does with a {@link PubSubDelivery}.
 */
@VertxGen
public enum AcknowledgeAction {

  /**
   * Handled: the service forgets the delivery.
   */
  ACCEPT,

  /**
   * Not now: the service sends the event again after the wait of the retry policy of the subscription, or moves it to
   * the dead letter topic after its maximum number of sends.
   */
  RETRY,

  /**
   * Never: the service moves the event to the dead letter topic of the subscription, or drops it when the subscription
   * has none.
   */
  REJECT
}
