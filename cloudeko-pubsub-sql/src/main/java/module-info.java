module dev.cloudeko.pubsub.sql {

  requires transitive dev.cloudeko.pubsub;
  requires dev.cloudeko.data;
  requires dev.cloudeko.data.mariadb;
  requires dev.cloudeko.data.postgres;
  requires dev.cloudeko.data.protobuf;
  requires dev.cloudeko.data.sqlite;
  requires dev.cloudeko.data.sqlserver;
  requires dev.cloudeko.schema.protobuf;
  requires io.vertx.sql.client;
  requires io.vertx.sql.client.jdbc;
  requires io.vertx.sql.client.mssql;
  requires io.vertx.sql.client.mysql;
  requires io.vertx.sql.client.pg;
  requires org.xerial.sqlitejdbc;

  exports dev.cloudeko.pubsub.sql;

  opens dev.cloudeko.pubsub.sql.table to com.google.protobuf, dev.cloudeko.data.protobuf;
}
