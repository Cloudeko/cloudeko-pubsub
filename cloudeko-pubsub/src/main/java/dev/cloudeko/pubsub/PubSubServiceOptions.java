package dev.cloudeko.pubsub;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * Configuration for a {@link PubSubService}: its data folder and its socket, both required.
 */
@DataObject
@JsonGen(publicConverter = false)
public class PubSubServiceOptions {

  private String dataDirectory;
  private String socket;

  public PubSubServiceOptions() {
  }

  public PubSubServiceOptions(PubSubServiceOptions options) {
    dataDirectory = options.dataDirectory;
    socket = options.socket;
  }

  public PubSubServiceOptions(JsonObject json) {
    this();
    PubSubServiceOptionsConverter.fromJson(json, this);
  }

  /**
   * @return the data folder of the service, or {@code null} when it is not set
   */
  public String getDataDirectory() {
    return dataDirectory;
  }

  /**
   * Set the data folder of the service, which holds the files of its {@code sqlite:} brokers. The service creates it
   * when it is missing. It is required.
   *
   * @param dataDirectory the path of the folder
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubServiceOptions setDataDirectory(String dataDirectory) {
    if (dataDirectory == null || dataDirectory.isEmpty()) {
      throw new IllegalArgumentException("Field 'dataDirectory' must not be empty.");
    }
    this.dataDirectory = dataDirectory;
    return this;
  }

  /**
   * @return the path of the socket of the service, or {@code null} when it is not set
   */
  public String getSocket() {
    return socket;
  }

  /**
   * Set the path of the Unix domain socket of the service, in a folder that exists. It is required.
   *
   * @param socket the path of the socket
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubServiceOptions setSocket(String socket) {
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
    PubSubServiceOptionsConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return toJson().encode();
  }
}
