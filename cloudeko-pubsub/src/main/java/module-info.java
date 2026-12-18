module dev.cloudeko.pubsub {

  requires transitive dev.cloudeko.pubsub.api;
  requires transitive io.vertx.core;
  requires transitive io.vertx.grpc.server;
  requires io.vertx.auth.common;
  requires io.vertx.grpc.transcoding;
  requires static io.vertx.codegen.api;
  requires static io.vertx.codegen.json;

  exports dev.cloudeko.pubsub;
  exports dev.cloudeko.pubsub.driver to dev.cloudeko.pubsub.memory, dev.cloudeko.pubsub.sql, dev.cloudeko.pubsub.dist;
  exports dev.cloudeko.pubsub.delivery to dev.cloudeko.pubsub.memory, dev.cloudeko.pubsub.sql;

  provides io.vertx.core.spi.VertxServiceProvider with dev.cloudeko.pubsub.impl.UserLocal;
}
