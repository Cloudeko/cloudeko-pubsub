package dev.cloudeko.pubsub.driver;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * What a backend is opened with: the service's memory, or a SQL database and its credentials. Connections whose
 * specifications have the same {@linkplain #toKey() key} share one backend. {@code toString} never shows a password.
 */
public sealed interface BackendSpecification {

  /**
   * @return the name of the driver that opens it: {@code memory} or {@code sql}
   */
  String getDriverName();

  /**
   * Returns the specification with the password's SHA-256 in place of the password, so another password gives another
   * key.
   *
   * @return the key
   */
  BackendSpecification toKey();

  /**
   * The service's memory.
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
   * @param url the database's URL, without a user or a password, such as {@code postgresql://db:5432/events}
   * @param username the user, or {@code null}
   * @param password the user's password, or {@code null}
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
