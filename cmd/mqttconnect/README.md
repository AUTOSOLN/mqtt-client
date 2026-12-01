# mqttconnect

A manual test tool for `mqttclient`. It runs a chosen combination of steps against a real broker:

| Step | What it does |
|---|---|
| `tcp` | Opens a TCP connection, plus a TLS handshake with `-tls`, then closes it. This step uses Go's standard `net` and `crypto/tls` packages directly, not the client, because the client has no dial-only call. |
| `connect` | Dials, sends CONNECT and waits for CONNACK (`Client.Connect`). |
| `disconnect` | Sends DISCONNECT and waits for the connection to close (`Client.Disconnect`). |

Valid `-steps` values are `tcp`, `connect`, and `connect,disconnect` (the default).

With `connect` alone, the tool exits without sending DISCONNECT. The broker sees the connection
drop and publishes the Will, if one was set.

## Build

From the repository root:

```sh
go build -o build/mqttconnect ./cmd/mqttconnect
```

`build/` is git-ignored. You can also run the tool without building it:
`go run ./cmd/mqttconnect [flags]`.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `-address` | `localhost:1883` | Broker address as `host:port` (IP address or hostname; the port is required) |
| `-config` | empty | YAML file of one or more servers to use instead of `-address`; see [Several brokers](../mqttpub/README.md#several-brokers--config). Not with `-steps tcp`. |
| `-tls` | `false` | Connect with TLS. Never inferred from the port |
| `-steps` | `connect,disconnect` | `tcp`, `connect` or `connect,disconnect` |
| `-v` | `311` | Protocol version: `31`, `311` or `5` |
| `-id` | empty | Client id. An empty id needs `-clean`. MQTT 3.1 then gets a random `mosq-…` id; MQTT 5 uses the id the broker assigns. |
| `-clean` | `true` | Clean session (3.x) or clean start (5) |
| `-session-expiry` | `0` | Session Expiry Interval in seconds (needs `-v 5`) |
| `-keepalive` | `60` | Seconds; 0 or at least 5 |
| `-u`, `-P` | empty | Username and password |
| `-hold` | `0` | How long to stay connected after CONNACK. Ctrl-C ends it early. |
| `-reason` | `0` | DISCONNECT reason code (needs `-v 5`) |
| `-repeat` | `1` | Run the steps this many times |
| `-expect-session` | empty | `0` or `1`: fail (exit 1) unless the CONNACK Session Present flag is this, checked right after CONNACK, before `-hold`. `1` needs `-clean=false`. With `-config`, read [-expect-session and -config](#-expect-session-and--config). Needs the `connect` step. Without the flag, the flag is only printed. |
| `-timeout` | `10s` | Timeout for each step |
| `-debug` | `false` | Print the client's debug log to stderr |
| `-cafile` | empty | PEM file of CA certificates to trust |
| `-cert`, `-key` | empty | Client certificate and private key (PEM) |
| `-insecure` | `false` | Skip server certificate verification |
| `-servername` | `-address` host | TLS server name |
| `-will-topic` | empty | Sets a Will on this topic |
| `-will-payload`, `-will-qos`, `-will-retain` | empty, 0, false | The rest of the Will |

Exit status:
- **0:** success.
- **1:** a step after the connection failed: `-expect-session` did not match, the connection was
  lost during `-hold`, or `disconnect` failed.
- **2:** a setup error: invalid arguments, or the `tcp` or `connect` step failed (connection
  refused or timed out, a TLS failure, a refused CONNACK, or with `-config`, every server failing).

### -expect-session and -config

`-expect-session` checks one CONNACK: the first one the broker accepts. With `-config`, keep in mind:

- The first accepted CONNACK may come from any server in the file: the first that accepts, after
  failing over past any that refuse or cannot be reached. A refused CONNACK carries no session and
  is not checked. To assert a session on a particular node, use `-address` instead.
- After a reconnect or failover, Session Present is **not** checked again. Each `OnConnect … session_present=…`
  line in the log shows it, but a session lost on failover does not fail the run. To test that,
  run the tool a second time against the other node with `-expect-session 1`.
- `-expect-session 1` needs `-clean=false`, but that is checked only for `-address`. With
  `-config`, each server can set `clean`, so a server with `clean: true` fails the check at run time
  (exit 1), not as an invalid argument (exit 2).

With `-repeat`, with or without `-config`, every run is a new connection and its first CONNACK is
checked. So `-expect-session 1 -repeat 3` against a broker with no session fails the first run,
which creates the session.

## How to test

These examples assume a mosquitto broker listening on `localhost:1883`. Run them from the
repository root.

### Reachability

```sh
build/mqttconnect -steps tcp
build/mqttconnect -steps tcp -address broker.example:8883 -tls -cafile ca.pem   # also prints the TLS version and server cert
```

### Connect and disconnect for each protocol version

```sh
build/mqttconnect -v 31
build/mqttconnect -v 311 -id t311
build/mqttconnect -v 5 -id t5          # prints the CONNACK properties the broker sent
build/mqttconnect -v 5                 # no -id: the broker assigns one
```

With `-v 5` the tool prints each CONNACK property the broker sent, such as `session_expiry`,
`receive_max` and `max_qos`. It never prints Authentication Data. A property the broker left out
takes its spec default.

The `in effect:` line below it gives the session expiry and keepalive that apply to the
connection, in seconds, and where each came from:

```text
12:56:00.615   CONNACK properties: session_expiry=60 receive_max=1024
12:56:00.615   in effect: session_expiry=60 (server, requested 300) keepalive=60 (requested, accepted)
```

- `(requested, accepted)`: the broker didn't send the property, so the client's value applies:
  `-session-expiry` (0 when not given) or `-keepalive`.
- `(server, requested N)`: the broker sent its own value, which replaces the client's `N`.

`session_expiry=0` means the broker drops the session when the connection closes, and
`keepalive=0` means keepalive is off.

### Credentials

```sh
build/mqttconnect -v 5 -u user -P secret
```

If the broker rejects the credentials, the step fails with an error such as
`connection refused: bad user name or password (0x86)`. MQTT 3.x reports return code `0x04`
instead.

### Keepalive

```sh
build/mqttconnect -v 5 -keepalive 5 -hold 20s -debug
```

The connection should stay up for the whole hold. If PINGREQ were not sent, the broker would
drop the client after 1.5 × keepalive. The tool would then print `OnDisconnect` and
`FAIL: connection lost while holding`.

### Will

In one terminal, watch the Will topics:

```sh
mosquitto_sub -h localhost -t 't/will/#' -v
```

In another terminal:

```sh
build/mqttconnect -steps connect -will-topic t/will/a -will-payload dropped          # Will published
build/mqttconnect -v 5 -reason 4 -will-topic t/will/b -will-payload reason4          # Will published (0x04 = disconnect with Will)
build/mqttconnect -will-topic t/will/c -will-payload clean                           # no Will: normal DISCONNECT
```

### TLS

```sh
build/mqttconnect -address broker.example:8883 -tls -cafile ca.pem
build/mqttconnect -address localhost:8883 -tls -cafile ca.pem -servername broker.example
build/mqttconnect -address localhost:8883 -tls -cert client.pem -key client.key -cafile ca.pem   # mutual TLS
build/mqttconnect -address localhost:8883 -tls -insecure                                         # self-signed, no verification
```

To test against a local broker, add a TLS listener to `mosquitto.conf`:

```
listener 8883
cafile   /path/ca.pem
certfile /path/server.pem
keyfile  /path/server.key
# require_certificate true      # for mutual TLS
```

### Repeated connections

```sh
build/mqttconnect -repeat 100 -id loop
```

### Several brokers and failover

With `-config`, the connect step runs `Client.Run`: it fails over between the servers until one
accepts, and while it holds the connection it reconnects whenever the connection is lost. The
file format is described in the [mqttpub README](../mqttpub/README.md#several-brokers--config).

```sh
build/mqttconnect -config cmd/brokers.example.yaml -hold 5m
```

Stop the broker it connected to. The log shows `OnDisconnect`, then `connecting to server …` and
`OnConnectError` lines as it tries the servers in turn, and `OnConnect` once one accepts.

### Failure cases

```sh
build/mqttconnect -address localhost:1999 -timeout 2s               # connection refused
build/mqttconnect -address localhost:1883 -tls -steps tcp -insecure     # TLS against a plain port
```

## Reading the output

Lines starting with `OnConnect` and `OnDisconnect` come from the client's callbacks. Callbacks run
on the client's own goroutine, so an `OnConnect` line can appear just before or just after the
`connected in …` line. On a clean disconnect, the tool waits for `OnDisconnect` before it exits.
