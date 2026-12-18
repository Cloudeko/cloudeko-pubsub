package dev.cloudeko.pubsub.connection.internal;

import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.core.Future;
import io.vertx.ext.auth.User;

/**
 * The connection of a caller to a broker, which a {@code Connect} makes. Every other call names it by its token, and
 * the service authenticates the call as this {@link User}. Its principal is {@code {"broker": <BROKER>}}, and it has
 * no attributes: the token is never in it.
 *
 * <h2><a id="tokens">Tokens</a></h2>
 *
 * <p>
 * Each connection has a token of its own: 32 random bytes in base64url. The token names the broker, so a call that has
 * it needs no broker name. A connection is only its token in memory: nothing about it is written to disk, and a
 * restart of the service forgets it.
 *
 * <h2><a id="idle">Idle connections</a></h2>
 *
 * <p>
 * A connection ends after its idle timeout without a call. Each call that the service authenticates with its token
 * {@linkplain #startIdleTimer() starts the timeout again}, and an open stream holds the connection for as long as it is open. Ending a connection ends its streams with
 * {@code UNAUTHENTICATED}, and closes its backend when no other connection uses it.
 *
 * <p>
 * Every method is called on the event loop of the service.
 */
public interface Connection extends User {

  /**
   * @return the token of the connection
   */
  String getToken();

  /**
   * Returns the answer of the {@code Connect} that made the connection: its token, its broker, and when it ends when
   * no call comes, from now.
   *
   * @return the connection as the API has it
   */
  dev.cloudeko.pubsub.api.v1.Connection toProtobuf();

  /**
   * @return the broker of the connection
   */
  ServiceBroker getBroker();

  /**
   * Starts the idle timeout again, unless a stream holds the connection open.
   */
  void startIdleTimer();

  /**
   * Holds the connection open until a stream ends. Ending the connection fails the stream with a
   * {@link io.vertx.grpc.server.StatusException} {@code UNAUTHENTICATED}.
   *
   * @param stream the stream
   */
  void holdOpen(DeliveryStream stream);

  /**
   * @return a future that completes when the connection ends, by its idle timeout or by {@link #end()}
   */
  Future<Void> getEnd();

  /**
   * Ends the connection and its streams. A connection that ended stays as it is.
   *
   * @return done once the connection ended, and its backend closed when no other connection uses it
   */
  Future<Void> end();
}
