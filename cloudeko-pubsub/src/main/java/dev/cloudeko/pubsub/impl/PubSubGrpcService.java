package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Descriptors;
import dev.cloudeko.pubsub.api.ConnectSettings;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcService;
import dev.cloudeko.pubsub.connection.internal.BackendReference;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.ext.auth.User;
import io.vertx.ext.auth.authentication.AuthenticationProvider;
import io.vertx.ext.auth.authentication.CredentialValidationException;
import io.vertx.ext.auth.authentication.Credentials;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.Service;
import io.vertx.grpc.server.StatusException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The gRPC service {@code cloudeko.pubsub.v1.PubSubService}: a handler for each method, each served over gRPC and
 * over HTTP/JSON by the transcoding of its method, and the backends of the connections by key. Each
 * {@link BackendReference} has its connections.
 *
 * <p>
 * The service is the {@link AuthenticationProvider} of its callers: the {@link TokenCredentials} of a call give the
 * live connection of a backend that the token names, as its {@link User}, and start its idle timeout again. Closing
 * the service ends every connection.
 *
 * @implNote A backend that fails to open is forgotten at once, so the next {@code Connect} tries again.
 */
final class PubSubGrpcService implements Service, AuthenticationProvider {

  private final Vertx vertx;
  private final Path dataDirectory;
  private final Map<String, Driver> drivers;
  private final Map<BackendSpecification, BackendReference> backends = new HashMap<>();

  PubSubGrpcService(Vertx vertx, Path dataDirectory, Map<String, Driver> drivers) {
    this.vertx = vertx;
    this.dataDirectory = dataDirectory;
    this.drivers = drivers;
  }

  @Override
  public ServiceName name() {
    return PubSubServiceGrpcService.SERVICE_NAME;
  }

  @Override
  public Descriptors.ServiceDescriptor descriptor() {
    return PubSubServiceGrpcService.SERVICE_DESCRIPTOR;
  }

  @Override
  public List<ServiceMethod<?, ?>> methods() {
    return PubSubServiceGrpcService.all();
  }

  @Override
  @SuppressWarnings("unchecked")
  public <Request, Response> Handler<GrpcServerRequest<Request, Response>> handler(
      ServiceMethod<Request, Response> method) {
    Handler<?> handler = switch (method.methodName()) {
      case "GetStatus" -> new GetStatusHandler(this);
      case "Connect" -> new ConnectHandler(this);
      case "Disconnect" -> new DisconnectHandler();
      case "Publish" -> new PublishHandler();
      case "CreateSubscription" -> new CreateSubscriptionHandler();
      case "GetSubscription" -> new GetSubscriptionHandler();
      case "ListSubscriptions" -> new ListSubscriptionsHandler();
      case "DeleteSubscription" -> new DeleteSubscriptionHandler();
      case "Acknowledge" -> new AcknowledgeHandler();
      case "StreamEvents" -> new StreamEventsHandler();
      default -> throw new IllegalArgumentException("The service has no method '" + method.methodName() + "'.");
    };
    return (Handler<GrpcServerRequest<Request, Response>>) handler;
  }

  @Override
  public Future<User> authenticate(Credentials credentials) {
    if (credentials instanceof TokenCredentials tokenCredentials) {
      for (BackendReference backend : backends.values()) {
        Connection connection = backend.findConnection(tokenCredentials.getToken());
        if (connection != null) {
          connection.startIdleTimer();
          return Future.succeededFuture(connection);
        }
      }
    }
    return Future.failedFuture(new CredentialValidationException("The token of the call names no connection, so"
        + " connect again."));
  }

  @Override
  public Future<Void> close() {
    List<Future<Void>> closures = List.copyOf(backends.values()).stream().map(BackendReference::close).toList();
    return Future.join(closures).mapEmpty();
  }

  /**
   * Connects to a broker of the backend of the settings, which it opens when no connection uses it yet.
   *
   * @param settings the settings of the {@code Connect}
   * @return the connection, or the {@link StatusException} of the driver when the backend cannot open
   * @throws StatusException {@code INVALID_ARGUMENT} when the service has no driver of the settings, or the driver
   * refuses them
   */
  Future<Connection> connect(ConnectSettings settings) {
    String driverName = settings.specification().getDriverName();
    Driver driver = drivers.get(driverName);
    if (driver == null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "The service has no driver '" + driverName + "'.");
    }
    BackendSpecification specification = driver.normalize(settings.specification(), dataDirectory);
    BackendReference backend = backends.computeIfAbsent(specification.toKey(), key -> open(driver, specification,
        key));
    return backend.connect(settings.broker(), settings.idleTimeout());
  }

  /**
   * @return how many connections are live
   */
  int getConnectionCount() {
    return backends.values().stream().mapToInt(BackendReference::getConnectionCount).sum();
  }

  /**
   * @return how many backends are open
   */
  int getBackendCount() {
    return (int) backends.values().stream().filter(BackendReference::isOpen).count();
  }

  private BackendReference open(Driver driver, BackendSpecification specification, BackendSpecification key) {
    BackendReference backend = BackendReference.create(vertx, driver.connect(vertx, specification));
    backend.getEnd().onComplete(_ -> backends.remove(key, backend));
    return backend;
  }
}
