package dev.cloudeko.pubsub.client;

import dev.cloudeko.pubsub.client.impl.PubSubClientImpl;
import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;
import io.vertx.core.Vertx;

/**
 * A client of the pub/sub service on a Unix domain socket. It connects to brokers, each with the backend and the
 * credentials of its {@link ConnectOptions}, which only the service and this client keep.
 *
 * <pre>{@code
 * PubSubClient client = PubSubClient.create(vertx, new PubSubClientOptions().setSocket("/run/pubsub.sock"));
 * client.connect("main", new ConnectOptions().setDriver(BrokerDriver.MEMORY))
 *     .compose(broker -> broker.publish("orders", new PubSubEvent().setType("com.example.order.created")));
 * }</pre>
 */
@VertxGen
public interface PubSubClient {

  /**
   * Creates a client of the service.
   *
   * @param vertx the Vert.x instance
   * @param options the options, with the socket of the service
   * @return the client
   * @throws IllegalArgumentException when the socket is not set
   */
  static PubSubClient create(Vertx vertx, PubSubClientOptions options) {
    return new PubSubClientImpl(vertx, new PubSubClientOptions(options));
  }

  /**
   * Connects to a broker. It fails with a {@link PubSubException}:
   * <ul>
   * <li>{@code INVALID_ARGUMENT} when the name or the options are not valid, naming the field</li>
   * <li>{@code UNAVAILABLE} when the database of the broker cannot be reached</li>
   * <li>{@code PERMISSION_DENIED} when the database refuses the credentials</li>
   * </ul>
   *
   * @param broker the name of the broker: 1 to 63 lower-case letters, digits and {@code -}, starting with a letter
   * @param options the backend of the broker
   * @return the broker once the service connected to it
   */
  Future<PubSubBroker> connect(String broker, ConnectOptions options);

  /**
   * Closes every broker of the client, then the client.
   *
   * @return done once the client is closed
   */
  Future<Void> close();
}
