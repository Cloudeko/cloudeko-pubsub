package dev.cloudeko.pubsub.client;

import dev.cloudeko.pubsub.client.impl.PubSubClientImpl;
import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;
import io.vertx.core.Vertx;

/**
 * Connects to brokers of the pub/sub service on its Unix domain socket. Only the service and the client see a broker's
 * credentials.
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
   * @param vertx the Vert.x instance
   * @param options the service's socket
   * @return the client
   * @throws IllegalArgumentException when the socket is not set
   */
  static PubSubClient create(Vertx vertx, PubSubClientOptions options) {
    return new PubSubClientImpl(vertx, new PubSubClientOptions(options));
  }

  /**
   * Connects to a broker. It fails with an {@link IllegalArgumentException} naming the field when the options are not
   * valid, or with a {@link PubSubException}: {@code INVALID_ARGUMENT} naming the field, {@code UNAVAILABLE} when the
   * database cannot be reached, or {@code PERMISSION_DENIED} when it refuses the credentials.
   *
   * @param broker the broker's name: 1 to 63 lower-case letters, digits and {@code -}, starting with a letter
   * @param options the broker's backend
   * @return the broker once the service connected to it
   */
  Future<PubSubBroker> connect(String broker, ConnectOptions options);

  /**
   * Closes every broker, then the client.
   *
   * @return done once the client is closed
   */
  Future<Void> close();
}
