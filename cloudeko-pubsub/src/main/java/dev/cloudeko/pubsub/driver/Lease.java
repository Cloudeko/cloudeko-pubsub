package dev.cloudeko.pubsub.driver;

import dev.cloudeko.pubsub.api.v1.Event;
import java.time.Instant;

/**
 * A delivery that one stream holds until its deadline. Until then no other stream gets the event, and an acknowledgment
 * of its id takes effect. At the deadline the broker sends the event again.
 *
 * @param acknowledgeId the id that an acknowledgment names
 * @param attempt how many times the broker sent the event to the subscription, 1 on the first send
 * @param event the event
 * @param deadline when the lease ends
 */
public record Lease(String acknowledgeId, int attempt, Event event, Instant deadline) {
}
