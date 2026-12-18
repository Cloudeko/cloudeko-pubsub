# Command

```sh
cloudeko-pubsub <DATA_DIR> <SOCKET>
```

| Argument     | What it is                                                                         |
| ------------ | ---------------------------------------------------------------------------------- |
| `<DATA_DIR>` | The folder of the files of `sqlite:` brokers. The service creates it when it is missing |
| `<SOCKET>`   | The path of the Unix domain socket to serve on. Its folder must exist              |

The service has every driver: `memory`, and `sql` for PostgreSQL, MariaDB, SQL Server and SQLite. It runs until it
gets `SIGINT` or `SIGTERM`. Then it closes the socket, which ends every stream, ends every connection and closes
every backend. A second signal while it stops ends it at once.

## Files

| File                  | What it is                                                                          |
| --------------------- | ----------------------------------------------------------------------------------- |
| `<DATA_DIR>/<PATH>`   | The file of a broker that connected with `sqlite:<PATH>`. The service writes no other file |
| `<SOCKET>`            | The socket. The service deletes a file left at this path before it starts           |

## Exit codes

| Code | When                                         |
| ---- | -------------------------------------------- |
| `0`  | The service stopped after a signal           |
| `1`  | The service cannot start                     |
| `2`  | The arguments are not two paths              |
| `128` plus the number of the signal | A second signal came while the service stopped |

## Start errors

When the service cannot start, it prints one of these errors to the standard error stream and exits with `1`.
`<REASON>` is the error of the operating system:

| Error                                                   | Cause                                                       |
| ------------------------------------------------------- | ----------------------------------------------------------- |
| `Data folder '<DATA_DIR>' cannot be created: <REASON>`  | `<DATA_DIR>` is a file, or its parent folder cannot be written |
| `Socket '<SOCKET>' cannot be opened: <REASON>`          | The folder of the socket is missing, or the path has more than 106 bytes on Linux |
