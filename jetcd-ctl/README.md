# jetcd-ctl

Start a [local etcd node](https://github.com/etcd-io/etcd/releases/latest)
and run the Gradle wrapper from the repository root with Java 21 or later.
Pass a full endpoint URL before the subcommand. The CLI's bare default
address lacks the URI host required by the client builder.

```bash
./gradlew :jetcd-ctl:run --args="--endpoints=http://127.0.0.1:2379 put foo bar"
./gradlew :jetcd-ctl:run --args="--endpoints=http://127.0.0.1:2379 put foo bar2"
./gradlew :jetcd-ctl:run --args="--endpoints=http://127.0.0.1:2379 get foo"
```

The last command prints `foo` and `bar2`. On a fresh cluster where the first
write created revision 2, read the earlier value with the following command.

```bash
./gradlew :jetcd-ctl:run --args="--endpoints=http://127.0.0.1:2379 get foo --rev=2"
```

The CLI's `watch` subcommand currently closes the watcher before waiting for
events and can hang. See the [Java watch example](../docs/design/watch.md#usage)
for a working subscription.
