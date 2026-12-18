package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;

/**
 * One send of an event to a subscription. Acknowledge it within the ack deadline of the subscription: after it, the
 * delivery counts as a retry.
 */
@VertxGen
public interface PubSubDelivery {

  /**
   * @return how many times the event was sent to the subscription, 1 on the first send
   */
  int getAttempt();

  /**
   * @return the event
   */
  PubSubEvent getEvent();

  /**
   * Acknowledges the delivery. It fails with a {@link PubSubException} {@code FAILED_PRECONDITION} when the delivery
   * is acknowledged already or its ack deadline passed.
   *
   * @param action {@code ACCEPT} to forget it, {@code RETRY} to have it sent again after the backoff of the
   * subscription, {@code REJECT} to move it to the dead letter topic
   * @return done once the service applied the action
   */
  Future<Void> acknowledge(AcknowledgeAction action);
}
