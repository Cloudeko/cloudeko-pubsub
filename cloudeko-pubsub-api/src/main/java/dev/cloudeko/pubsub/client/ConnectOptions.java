package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.annotations.GenIgnore;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * A broker's driver, and its backend's URL and credentials. Neither the JSON nor {@link #toString()} shows the
 * password.
 */
@DataObject
@JsonGen(publicConverter = false)
public class ConnectOptions {

  private BrokerDriver driver;
  private String url;
  private String username;
  private String password;
  private long idleTimeout;

  public ConnectOptions() {
  }

  public ConnectOptions(ConnectOptions options) {
    driver = options.driver;
    url = options.url;
    username = options.username;
    password = options.password;
    idleTimeout = options.idleTimeout;
  }

  public ConnectOptions(JsonObject json) {
    this();
    ConnectOptionsConverter.fromJson(json, this);
  }

  /**
   * @return the driver, or {@code null} when it is not set
   */
  public BrokerDriver getDriver() {
    return driver;
  }

  /**
   * Set the broker's driver. It is required.
   *
   * @param driver the driver
   * @return a reference to this, so the API can be used fluently
   */
  public ConnectOptions setDriver(BrokerDriver driver) {
    if (driver == null) {
      throw new IllegalArgumentException("Field 'driver' must not be null.");
    }
    this.driver = driver;
    return this;
  }

  /**
   * @return the database's URL, or {@code null} when it is not set
   */
  public String getUrl() {
    return url;
  }

  /**
   * Set the database's URL: {@code sqlite:events.db} in the service's data folder, or
   * {@code postgresql://db.example.com:5432/events}, {@code mariadb://…} or {@code sqlserver://…}, without a user or a
   * password. {@link BrokerDriver#SQL} requires it, and {@link BrokerDriver#MEMORY} takes none.
   *
   * @param url the URL
   * @return a reference to this, so the API can be used fluently
   */
  public ConnectOptions setUrl(String url) {
    if (url == null || url.isEmpty()) {
      throw new IllegalArgumentException("Field 'url' must not be empty.");
    }
    this.url = url;
    return this;
  }

  /**
   * @return the database user, or {@code null} when it is not set
   */
  public String getUsername() {
    return username;
  }

  /**
   * Set the database user. A database server requires it. {@link BrokerDriver#MEMORY} and {@code sqlite:} take none.
   *
   * @param username the user
   * @return a reference to this, so the API can be used fluently
   */
  public ConnectOptions setUsername(String username) {
    if (username == null || username.isEmpty()) {
      throw new IllegalArgumentException("Field 'username' must not be empty.");
    }
    this.username = username;
    return this;
  }

  /**
   * @return the user's password, or {@code null} when it is not set
   */
  @GenIgnore
  public String getPassword() {
    return password;
  }

  /**
   * Set the user's password. {@link BrokerDriver#MEMORY} and {@code sqlite:} take none.
   *
   * @param password the password
   * @return a reference to this, so the API can be used fluently
   */
  @GenIgnore
  public ConnectOptions setPassword(String password) {
    if (password == null || password.isEmpty()) {
      throw new IllegalArgumentException("Field 'password' must not be empty.");
    }
    this.password = password;
    return this;
  }

  /**
   * @return how long the connection lives without a call, in milliseconds, or {@code 0} when it is not set
   */
  public long getIdleTimeout() {
    return idleTimeout;
  }

  /**
   * Set how long the connection lives without a call: 10 s to 24 h. The default is 15 min.
   *
   * @param idleTimeout the time in milliseconds
   * @return a reference to this, so the API can be used fluently
   */
  public ConnectOptions setIdleTimeout(long idleTimeout) {
    if (idleTimeout <= 0) {
      throw new IllegalArgumentException("Field 'idleTimeout' must be longer than 0 ms, not " + idleTimeout + " ms.");
    }
    this.idleTimeout = idleTimeout;
    return this;
  }

  /**
   * @return the options as JSON, without the password
   */
  public JsonObject toJson() {
    JsonObject json = new JsonObject();
    ConnectOptionsConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return toJson().encode();
  }
}
