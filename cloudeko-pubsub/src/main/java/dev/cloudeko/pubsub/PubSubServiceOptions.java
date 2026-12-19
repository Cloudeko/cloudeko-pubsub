package dev.cloudeko.pubsub;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * The data folder and the socket of a {@link PubSubService}. Both are required.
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
   * @return the data folder, or {@code null} when it is not set
   */
  public String getDataDirectory() {
    return dataDirectory;
  }

  /**
   * Set the folder for the files of {@code sqlite:} brokers. The service creates it when it is missing.
   *
   * @param dataDirectory the folder's path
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
   * @return the socket's path, or {@code null} when it is not set
   */
  public String getSocket() {
    return socket;
  }

  /**
   * Set the path of the Unix domain socket. Its folder must exist.
   *
   * @param socket the socket's path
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
   * @return the options as JSON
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
