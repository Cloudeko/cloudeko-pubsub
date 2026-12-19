package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;

/**
 * One send of an event to a subscription. When it is not acknowledged within the subscription's acknowledgment
 * deadline, the service sends the event again.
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
   * Tells the service to forget the delivery. It fails with {@code FAILED_PRECONDITION} when the delivery is
   * acknowledged already or its deadline passed.
   *
   * @return done once the service forgot the delivery
   */
  Future<Void> acknowledge();

  /**
   * Sets a new acknowledgment deadline, from now. A deadline of 0 sends the event again after the retry policy's wait,
   * or moves it to the dead letter topic after the last attempt. It fails with {@code FAILED_PRECONDITION} when the
   * delivery is acknowledged already or its deadline passed, with {@code INVALID_ARGUMENT} above 600 s, and with an
   * {@link IllegalArgumentException} when the deadline is negative.
   *
   * @param deadline milliseconds from now, 0 to 600 000
   * @return done once the service set the deadline
   */
  Future<Void> acknowledgeWithin(long deadline);
}
