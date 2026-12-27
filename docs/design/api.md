# API design

## Keys, values and credentials

Use `ByteSequence` for etcd keys, values, names and proposals. For text,
supply a charset explicitly when encoding or decoding. For binary data,
`ByteSequence.from(byte[])` copies the input and `getBytes()` returns a copy.

```java
ByteSequence key = ByteSequence.from("/config/timeout", StandardCharsets.UTF_8);
ByteSequence value = ByteSequence.from("30", StandardCharsets.UTF_8);
kv.put(key, value).get();
String text = value.toString(StandardCharsets.UTF_8);
ByteSequence binaryKey = ByteSequence.from(new byte[] { 0x01, 0x02, 0x03 });
```

The `Auth` service takes `ByteSequence` arguments for user and role operations.
The client builder takes `SecureByteSequence` for login credentials. Keep them
open until the client shuts down, since it can refresh its token. See the
[authentication example](../upgrade.md#configure-the-client).

## Options and deadlines

Use the shortest overload for defaults. For a custom request, pass an immutable
options record after the required arguments. Timed reads take a `Duration` last.

```java
GetOption options = GetOption.builder().withPrefix().withKeysOnly().build();
GetResponse keys = kv.get(prefix, options, Duration.ofSeconds(5)).get();
```

Boolean options have a no-argument form that enables the flag. For example,
`withPrevKV()` and `withPrevKV(true)` are equivalent. Read the resulting
option with `prevKV()`. Response wrappers keep accessors such as
`GetResponse.getKvs()`. See the [migration table](../upgrade.md#update-client-methods-and-record-accessors).

## Endpoints

Pass URLs, URI values or a service resolver to `Client.builder`. The client
uses its [load balancer](load-balancing.md) for cluster requests. A maintenance
request that names a member goes directly to that member.

```java
try (Client client = Client.builder("http://etcd1:2379", "http://etcd2:2379").build()) {
    client.getMaintenanceClient().statusMember("http://etcd1:2379").get();
}
```

Use [DNS SRV](dns-srv.md) for dynamic discovery. Configure [TLS](ssl.md)
explicitly when using secure endpoints.
