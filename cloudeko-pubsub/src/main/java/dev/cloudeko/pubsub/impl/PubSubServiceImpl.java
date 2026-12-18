package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.driver.Driver;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.file.FileSystem;
import io.vertx.core.file.FileSystemException;
import io.vertx.core.http.HttpServer;
import io.vertx.core.net.SocketAddress;
import io.vertx.grpc.server.GrpcServer;
import io.vertx.grpc.server.GrpcServerOptions;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@link PubSubService} over a Vert.x gRPC server on a Unix domain socket, which serves each call over gRPC and
 * over HTTP/JSON. A {@link PubSubGrpcService} has the handler of each method, and an {@link AuthenticationHandler} in
 * front of the gRPC server authenticates each call but {@code Connect} with it.
 */
public final class PubSubServiceImpl implements PubSubService {

  private static final System.Logger LOGGER = System.getLogger(PubSubServiceImpl.class.getName());
  private static final int MAXIMUM_MESSAGE_BYTES = 2 * 1024 * 1024;

  private final Path dataDirectory;
  private final String socket;
  private final Map<String, Driver> drivers = new HashMap<>();
  private PubSubGrpcService grpcService;
  private HttpServer httpServer;

  public PubSubServiceImpl(PubSubServiceOptions options, List<Driver> drivers) {
    if (options.getDataDirectory() == null) {
      throw new IllegalArgumentException("Option 'dataDirectory' is missing.");
    }
    if (options.getSocket() == null) {
      throw new IllegalArgumentException("Option 'socket' is missing.");
    }
    this.dataDirectory = Path.of(options.getDataDirectory()).toAbsolutePath();
    this.socket = options.getSocket();
    for (Driver driver : drivers) {
      if (this.drivers.putIfAbsent(driver.getName(), driver) != null) {
        throw new IllegalArgumentException("Driver '" + driver.getName() + "' is given twice.");
      }
    }
  }

  @Override
  public Future<?> deploy(Context context) {
    Vertx vertx = context.owner();
    grpcService = new PubSubGrpcService(vertx, dataDirectory, drivers);
    return createDataDirectory(vertx.fileSystem())
        .compose(_ -> deleteSocketFile(vertx.fileSystem()))
        .compose(_ -> listen(vertx))
        .onSuccess(_ -> LOGGER.log(System.Logger.Level.INFO, "The pub/sub service listens on ''{0}''.", socket));
  }

  @Override
  public Future<?> undeploy(Context context) {
    Future<Void> socketClosure = httpServer == null ? Future.succeededFuture() : httpServer.close();
    return socketClosure.eventually(grpcService::close);
  }

  private Future<Void> createDataDirectory(FileSystem fileSystem) {
    return fileSystem.mkdirs(dataDirectory.toString()).recover(this::failDataDirectory);
  }

  private Future<Void> failDataDirectory(Throwable failure) {
    String message = "Data folder '" + dataDirectory + "' cannot be created: " + failure.getMessage();
    return Future.failedFuture(new FileSystemException(message, failure));
  }

  private Future<Void> deleteSocketFile(FileSystem fileSystem) {
    return fileSystem.exists(socket).compose(hasFile -> hasFile ? fileSystem.delete(socket) : Future.succeededFuture());
  }

  private Future<HttpServer> listen(Vertx vertx) {
    GrpcServerOptions options = new GrpcServerOptions().setMaxMessageSize(MAXIMUM_MESSAGE_BYTES);
    GrpcServer grpcServer = GrpcServer.server(vertx, options).addService(grpcService);
    AuthenticationHandler authenticationHandler = new AuthenticationHandler(grpcService, grpcServer);
    SocketAddress address = SocketAddress.domainSocketAddress(socket);
    return vertx.createHttpServer()
        .requestHandler(authenticationHandler)
        .listen(address)
        .onSuccess(server -> httpServer = server)
        .recover(this::failSocket);
  }

  private Future<HttpServer> failSocket(Throwable failure) {
    String message = "Socket '" + socket + "' cannot be opened: " + failure.getMessage();
    return Future.failedFuture(new SocketException(message));
  }
}
