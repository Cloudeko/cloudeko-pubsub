package dev.cloudeko.pubsub.delivery;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import io.vertx.core.Future;
import java.time.Instant;
import java.util.Map;

/**
 * A delivery that a broker keeps for one subscription, in its own storage. {@link DeliveryPolicy} changes it.
 */
public interface PendingDelivery {

  /**
   * @return how many times the broker sent the event to the subscription
   */
  int getAttempt();

  /**
   * Forgets the delivery, and the event once no other subscription waits for it.
   *
   * @return done once the delivery is gone
   */
  Future<Void> forget();

  /**
   * @param deadline when the lease ends
   * @return done once the lease ends at that time
   */
  Future<Void> changeDeadline(Instant deadline);

  /**
   * Ends the lease, and makes the delivery due again.
   *
   * @param dueTime when the delivery is due
   * @return done once the delivery waits for that time
   */
  Future<Void> sendAgain(Instant dueTime);

  /**
   * Publishes the event to another topic, with more attributes, and forgets the delivery.
   *
   * @param topic the dead letter topic
   * @param attributes the attributes to add
   * @return done once the event is published and the delivery is gone
   */
  Future<Void> moveToDeadLetter(String topic, Map<String, AttributeValue> attributes);
}
