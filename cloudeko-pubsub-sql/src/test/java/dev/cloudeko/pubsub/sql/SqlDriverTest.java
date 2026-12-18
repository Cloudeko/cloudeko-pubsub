package dev.cloudeko.pubsub.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.driver.BackendSpecification;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.nio.file.Path;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SqlDriverTest {

  private static final Path DATA = Path.of("/data");

  private final SqlDriver driver = new SqlDriver();

  @Test
  void isNamedAfterItsField() {
    assertThat(driver.getName()).isEqualTo("sql");
  }

  @ParameterizedTest
  @CsvSource({
      "postgresql://db/events, postgresql://db:5432/events",
      "postgresql://db:5432/events, postgresql://db:5432/events",
      "POSTGRESQL://DB/events, postgresql://db:5432/events",
      "postgresql://db:6543/events, postgresql://db:6543/events",
      "postgresql://db/Events, postgresql://db:5432/Events",
      "mariadb://db/events, mariadb://db:3306/events",
      "MariaDB://Db:3307/events, mariadb://db:3307/events",
      "sqlserver://db/events, sqlserver://db:1433/events",
      "SQLServer://DB:1434/events, sqlserver://db:1434/events" })
  void writesTheUrlOfAServerInOneForm(String url, String normalForm) {
    assertThat(driver.normalize(new BackendSpecification.Sql(url, "anne", "hunter2"), DATA))
        .isEqualTo(new BackendSpecification.Sql(
            normalForm, "anne", "hunter2"));
  }

  @ParameterizedTest
  @ValueSource(strings = { "postgresql:events", "postgresql:///events", "postgresql://db", "postgresql://db/",
      "postgresql://db/a/b", "postgresql://db/events?ssl=true", "postgresql://db/events#x", "mariadb://db",
      "sqlserver://db/events?encrypt=true" })
  void failsWithTheUrlOfAServer(String url) {
    assertInvalid(() -> driver.normalize(new BackendSpecification.Sql(url, "anne", null), DATA), "'sql.url'");
  }

  @ParameterizedTest
  @ValueSource(strings = { "postgresql://db/events", "mariadb://db/events", "sqlserver://db/events" })
  void failsWithAServerWithoutAUsername(String url) {
    assertInvalid(() -> driver.normalize(new BackendSpecification.Sql(url, null, null), DATA), "'sql.username'");
  }

  @ParameterizedTest
  @ValueSource(strings = { "sqlite:events.db", "SQLite:events.db", "sqlite:./events.db", "sqlite:sub/../events.db",
      "sqlite:/data/events.db" })
  void resolvesThePathOfAFileAgainstTheDataFolder(String url) {
    assertThat(driver.normalize(new BackendSpecification.Sql(url, null, null), DATA)).isEqualTo(new BackendSpecification.Sql(
        "sqlite:/data/events.db", null, null));
  }

  @ParameterizedTest
  @ValueSource(strings = { "sqlite:", "sqlite://host/events.db" })
  void failsWithThePathOfAFile(String url) {
    assertInvalid(() -> driver.normalize(new BackendSpecification.Sql(url, null, null), DATA), "'sql.url'");
  }

  @Test
  void failsWithAFileWithAUsernameOrAPassword() {
    assertInvalid(() -> driver.normalize(new BackendSpecification.Sql("sqlite:events.db", "anne", null), DATA),
        "'sql.username'");
    assertThatThrownBy(() -> driver.normalize(new BackendSpecification.Sql("sqlite:events.db", null, "hunter2"), DATA))
        .isInstanceOfSatisfying(StatusException.class, failure -> assertThat(failure.message()).contains(
            "'sql.password'").doesNotContain("hunter2"));
  }

  @ParameterizedTest
  @ValueSource(strings = { "oracle://db/events", "postgres://db/events", "mysql://db/events", "jdbc:sqlite:events.db" })
  void failsWithASchemeThatNoDatabaseHasAndNamesTheKnownOnes(String url) {
    String scheme = url.substring(0, url.indexOf(':'));

    assertInvalid(() -> driver.normalize(new BackendSpecification.Sql(url, "anne", "hunter2"), DATA), "'" + scheme + "'",
        "'postgresql', 'mariadb', 'sqlserver', 'sqlite'");
  }

  @Test
  void failsToConnectWithASchemeThatNoDatabaseHas() {
    assertInvalid(() -> driver.connect(null, new BackendSpecification.Sql("oracle://db/events", "anne", null)), "'oracle'");
  }

  private void assertInvalid(ThrowingCallable call, String... messageParts) {
    assertThatThrownBy(call).isInstanceOfSatisfying(StatusException.class, failure -> {
      assertThat(failure.status()).isEqualTo(GrpcStatus.INVALID_ARGUMENT);
      assertThat(failure.message()).contains(messageParts).doesNotContain("hunter2");
    });
  }
}
