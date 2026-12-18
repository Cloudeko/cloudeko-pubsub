package dev.cloudeko.pubsub.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.connection.internal.BackendReference;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.tests.FakeDriver;
import dev.cloudeko.pubsub.tests.VertxTest;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ConnectionTest extends VertxTest {

  private static final Duration IDLE_TIMEOUT = Duration.ofMinutes(15);

  private FakeDriver driver;
  private BackendReference backend;
  private Context context;

  @BeforeEach
  void createBackend() {
    driver = new FakeDriver();
    backend = BackendReference.create(vertx, Future.succeededFuture(driver.createBackend()));
    context = vertx.getOrCreateContext();
  }

  @Test
  void hasATokenOf32RandomBytesAndTheBrokerItNames() throws TimeoutException {
    Connection connection = connect("main", IDLE_TIMEOUT);

    assertThat(connection.getToken()).matches("[A-Za-z0-9_-]{43}");
    assertThat(connection.getBroker().getName()).isEqualTo("main");
    assertThat(connection.principal().getString("broker")).isEqualTo("main");
    assertThat(connection.attributes().isEmpty()).isTrue();
  }

  @Test
  void givesEachConnectionItsOwnToken() throws TimeoutException {
    assertThat(connect("main", IDLE_TIMEOUT).getToken()).isNotEqualTo(connect("main", IDLE_TIMEOUT).getToken());
  }

  @Test
  void sharesOneBrokerBetweenTheConnectionsToIt() throws TimeoutException {
    Connection firstConnection = connect("main", IDLE_TIMEOUT);
    Connection secondConnection = connect("main", IDLE_TIMEOUT);
    Connection otherConnection = connect("other", IDLE_TIMEOUT);

    assertThat(secondConnection.getBroker()).isSameAs(firstConnection.getBroker());
    assertThat(otherConnection.getBroker()).isNotSameAs(firstConnection.getBroker());
  }

  @Test
  void closesTheBackendWithItsLastConnection() throws TimeoutException {
    Connection firstConnection = connect("main", IDLE_TIMEOUT);
    Connection secondConnection = connect("main", IDLE_TIMEOUT);

    onContext(firstConnection::end);
    assertThat(driver.getCloseCount()).isZero();
    assertThat(backend.isOpen()).isTrue();
    onContext(secondConnection::end);

    assertThat(driver.getCloseCount()).isEqualTo(1);
    assertThat(backend.isOpen()).isFalse();
    assertThat(backend.getEnd().succeeded()).isTrue();
  }

  @Test
  void endsOnceWhenItIsEndedTwice() throws TimeoutException {
    Connection firstConnection = connect("main", IDLE_TIMEOUT);
    connect("main", IDLE_TIMEOUT);

    onContext(firstConnection::end);
    onContext(firstConnection::end);

    assertThat(driver.getCloseCount()).isZero();
    assertThat(backend.isOpen()).isTrue();
  }

  @Test
  void failsWithTheStatusOfABackendThatCannotOpen() {
    backend = BackendReference.create(vertx, Future.failedFuture(new StatusException(GrpcStatus.PERMISSION_DENIED,
        "The database refused the credentials.")));

    assertThatThrownBy(() -> connect("main", IDLE_TIMEOUT)).isInstanceOfSatisfying(StatusException.class,
        failure -> {
          assertThat(failure.status()).isEqualTo(GrpcStatus.PERMISSION_DENIED);
          assertThat(failure.message()).isEqualTo("The database refused the credentials.");
        });
    assertThat(backend.isOpen()).isFalse();
    assertThat(backend.getEnd().succeeded()).isTrue();
  }

  @Test
  void failsWithAFailureOfABackendThatIsNotAStatus() {
    backend = BackendReference.create(vertx, Future.failedFuture(new IllegalStateException("The pool broke.")));

    assertThatThrownBy(() -> connect("main", IDLE_TIMEOUT)).isInstanceOf(IllegalStateException.class)
        .hasMessage("The pool broke.");
  }

  @Test
  void endsAfterItsIdleTimeoutAndClosesTheBackend() throws TimeoutException, InterruptedException {
    Connection connection = connect("main", Duration.ofMillis(200));

    Thread.sleep(500);

    assertThat(connection.getEnd().succeeded()).isTrue();
    assertThat(driver.getCloseCount()).isEqualTo(1);
  }

  @Test
  void startsTheIdleTimeoutAgain() throws TimeoutException, InterruptedException {
    Connection connection = connect("main", Duration.ofMillis(400));

    for (int index = 0; index < 4; index++) {
      Thread.sleep(200);
      onContext(() -> {
        connection.startIdleTimer();
        return Future.succeededFuture();
      });
    }

    assertThat(connection.getEnd().isComplete()).isFalse();
  }

  @Test
  void staysOpenWhileAStreamIsOpenAndEndsAfterItsIdleTimeoutOnceTheStreamEnds() throws TimeoutException,
      InterruptedException {
    Connection connection = connect("main", Duration.ofMillis(200));
    DeliveryStream stream = holdOpen(connection);

    Thread.sleep(500);
    assertThat(connection.getEnd().isComplete()).isFalse();
    context.runOnContext(_ -> stream.close());
    Thread.sleep(500);

    assertThat(connection.getEnd().succeeded()).isTrue();
  }

  @Test
  void failsItsStreamsWithUnauthenticatedWhenItEnds() throws TimeoutException {
    Connection connection = connect("main", IDLE_TIMEOUT);
    DeliveryStream stream = holdOpen(connection);

    onContext(connection::end);

    assertThat(stream.getEnd().cause()).isInstanceOfSatisfying(StatusException.class, failure -> assertThat(failure
        .status()).isEqualTo(GrpcStatus.UNAUTHENTICATED));
  }

  private Connection connect(String broker, Duration idleTimeout) throws TimeoutException {
    return onContext(() -> backend.connect(broker, idleTimeout));
  }

  private DeliveryStream holdOpen(Connection connection) throws TimeoutException {
    return onContext(() -> connection.getBroker().stream(StreamEventsRequest.newBuilder().setName("billing").build())
        .onSuccess(connection::holdOpen));
  }

  private <Result> Result onContext(Supplier<Future<Result>> action) throws TimeoutException {
    Promise<Result> outcome = Promise.promise();
    context.runOnContext(_ -> {
      try {
        action.get().onComplete(outcome);
      } catch (RuntimeException failure) {
        outcome.fail(failure);
      }
    });
    return outcome.future().await(TIMEOUT);
  }
}
