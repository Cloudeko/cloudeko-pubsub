package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * Configuration for a {@link PubSubClient}: the socket of the service, required.
 */
@DataObject
@JsonGen(publicConverter = false)
public class PubSubClientOptions {

  private String socket;

  public PubSubClientOptions() {
  }

  public PubSubClientOptions(PubSubClientOptions options) {
    socket = options.socket;
  }

  public PubSubClientOptions(JsonObject json) {
    this();
    PubSubClientOptionsConverter.fromJson(json, this);
  }

  /**
   * @return the path of the socket of the service, or {@code null} when it is not set
   */
  public String getSocket() {
    return socket;
  }

  /**
   * Set the path of the Unix domain socket of the service, such as {@code /var/lib/cloudeko/pubsub/pubsub.sock}. It is
   * required.
   *
   * @param socket the path of the socket
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubClientOptions setSocket(String socket) {
    if (socket == null || socket.isEmpty()) {
      throw new IllegalArgumentException("Field 'socket' must not be empty.");
    }
    this.socket = socket;
    return this;
  }

  /**
   * @return a JSON representation of the options
   */
  public JsonObject toJson() {
    JsonObject json = new JsonObject();
    PubSubClientOptionsConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return toJson().encode();
  }
}
