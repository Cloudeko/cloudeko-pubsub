package dev.cloudeko.pubsub.connection.internal;

import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.core.Future;
import io.vertx.ext.auth.User;

/**
 * A caller's connection to one broker, named by its token: 32 random bytes in base64url, kept only in memory. It ends
 * after its idle timeout without a call, and an open stream holds it open. Ending it ends its streams with
 * {@code UNAUTHENTICATED}. A call with its token runs as this user, whose principal is {@code {"broker": <BROKER>}},
 * without the token.
 */
public interface Connection extends User {

  String getToken();

  dev.cloudeko.pubsub.api.v1.Connection toProtobuf();

  ServiceBroker getBroker();

  void startIdleTimer();

  void holdOpen(DeliveryStream stream);

  Future<Void> getEnd();

  Future<Void> end();
}
