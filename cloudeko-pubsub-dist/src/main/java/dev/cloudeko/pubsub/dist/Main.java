package dev.cloudeko.pubsub.dist;

import dev.cloudeko.pubsub.PubSubService;
import dev.cloudeko.pubsub.PubSubServiceOptions;
import dev.cloudeko.pubsub.memory.MemoryDriver;
import dev.cloudeko.pubsub.sql.SqlDriver;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import java.nio.file.InvalidPathException;
import java.util.List;
import java.util.concurrent.CompletionException;
import sun.misc.Signal;

/**
 * The command {@code cloudeko-pubsub <DATA_DIR> <SOCKET>}. It deploys the {@link PubSubService} with its data folder
 * {@code <DATA_DIR>}, its socket at {@code <SOCKET>} and every driver: {@code memory}, and {@code sql} for
 * PostgreSQL, MariaDB, SQL Server and SQLite. It undeploys it on {@code SIGINT} or {@code SIGTERM}. It prints why the
 * service cannot start to the standard error stream. It exits with one of these codes:
 * <ul>
 * <li>0 when the service stopped after a signal</li>
 * <li>1 when the service cannot start</li>
 * <li>2 when the arguments are not two paths</li>
 * <li>128 plus the number of the signal when a second signal comes while the service stops</li>
 * </ul>
 */
public final class Main {

  private static final int FAILURE_EXIT_CODE = 1;
  private static final int USAGE_EXIT_CODE = 2;
  private static final int SIGNAL_EXIT_CODE_BASE = 128;

  private final PubSubService service;

  Main(PubSubService service) {
    this.service = service;
  }

  public static void main(String[] arguments) {
    if (arguments.length != 2 || arguments[0].isEmpty() || arguments[1].isEmpty()) {
      System.err.println("Usage: cloudeko-pubsub <DATA_DIR> <SOCKET>");
      System.exit(USAGE_EXIT_CODE);
    }
    PubSubService service;
    try {
      PubSubServiceOptions options = new PubSubServiceOptions().setDataDirectory(arguments[0]).setSocket(arguments[1]);
      service = PubSubService.create(options, List.of(new MemoryDriver(), new SqlDriver()));
    } catch (InvalidPathException failure) {
      System.err.println(failure.getMessage());
      System.exit(USAGE_EXIT_CODE);
      return;
    }
    System.exit(new Main(service).serve());
  }

  /**
   * Runs the pub/sub service until a shutdown signal.
   *
   * @return the exit code
   */
  int serve() {
    Promise<Void> shutdown = Promise.promise();
    stopOnSignal(new Signal("INT"), shutdown);
    stopOnSignal(new Signal("TERM"), shutdown);
    Vertx vertx = Vertx.vertx();
    Future<String> deployment = vertx.deployVerticle(service);
    Future<Void> lifetime = deployment
        .compose(_ -> shutdown.future())
        .compose(_ -> vertx.undeploy(deployment.result()));
    try {
      lifetime.toCompletionStage().toCompletableFuture().join();
      return 0;
    } catch (CompletionException failure) {
      System.err.println(failure.getCause().getMessage());
      return FAILURE_EXIT_CODE;
    } finally {
      vertx.close().toCompletionStage().toCompletableFuture().join();
    }
  }

  private void stopOnSignal(Signal signal, Promise<Void> shutdown) {
    Signal.handle(signal, _ -> {
      if (!shutdown.tryComplete()) {
        Runtime.getRuntime().halt(SIGNAL_EXIT_CODE_BASE + signal.getNumber());
      }
    });
  }
}
