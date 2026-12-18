package dev.cloudeko.pubsub.driver;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * What a backend is opened with: the memory of the service, or a SQL database with its credentials. Two connections
 * whose specifications have the same {@linkplain #toKey() key} share one backend. Its {@code toString} never shows a password.
 */
public sealed interface BackendSpecification {

  /**
   * Returns the name of the driver that opens the backend: the name of the field of the {@code driver} of the
   * {@code ConnectRequest}, {@code memory} or {@code sql}.
   *
   * @return the name of the driver
   */
  String getDriverName();

  /**
   * Returns the specification that names the backend of this one: the same specification, with the SHA-256 of the password in place of
   * the password. Two specifications with the same key open the same backend, and a different password gives another key.
   *
   * @return the key
   */
  BackendSpecification toKey();

  /**
   * The memory of the service.
   */
  record Memory() implements BackendSpecification {

    @Override
    public String getDriverName() {
      return "memory";
    }

    @Override
    public BackendSpecification toKey() {
      return this;
    }
  }

  /**
   * A SQL database.
   *
   * @param url the URL of the database, without a user or a password, such as {@code postgresql://db:5432/events}
   * @param username the user, or {@code null} when it is missing
   * @param password the password of the user, or {@code null} when it is missing
   */
  record Sql(String url, String username, String password) implements BackendSpecification {

    @Override
    public String getDriverName() {
      return "sql";
    }

    @Override
    public BackendSpecification toKey() {
      if (password == null) {
        return this;
      }
      try {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(password.getBytes(StandardCharsets.UTF_8));
        return new Sql(url, username, HexFormat.of().formatHex(digest));
      } catch (NoSuchAlgorithmException failure) {
        throw new IllegalStateException("Every Java platform has SHA-256.", failure);
      }
    }

    @Override
    public String toString() {
      return "Sql[url=" + url + ", username=" + username + "]";
    }
  }
}
