# Three-node Compose demonstration

Run these commands from the repository root with Go 1.27.5, a local Linux Docker engine and Docker Compose. Docker Desktop on Darwin can supply the Linux engine. The build pins the Go and Alpine image indexes. This demonstration uses a dedicated IPv4 bridge and literal node addresses. The default subnet is 172.30.247.0/24. Choose another unused private /24 with the `-subnet` flag when creating the state directory. Choose three free consecutive host ports with `-base-port` if ports 17851 through 17853 are occupied.

## First run

```sh
go run ./tools/demo credentials
go run ./tools/demo initialize
go run ./tools/demo up
go run ./tools/demo leader
```

The credentials command requires a fresh state directory. It generates separate demonstration peer and stream CAs and creates seven-day leaf certificates and trust roots in `.logmantle-demo`. Go generates signing keys with secure randomness. The signing keys remain in memory for that invocation. Each node receives its own configuration, peer and stream server keys, and the two trust roots. The client private key stays in the host state directory. The development CAs are scoped to this demonstration. A new state directory creates fresh authorities and identities. The demonstration does not support live certificate rotation or renewal of an existing authority.

Initialization builds an image, creates uniquely named Compose resources and stages only each voter's material into its dedicated read-only runtime credential volume. A disconnected one-off provisioning container sets volume ownership. Logmantle initializes and runs as UID and GID 10001. Each voter has its own data volume. Initialization requires a fresh project. Partial initialization leaves resources for inspection or explicit reset.

## Client and operator access

The `leader` command polls the in-container readiness endpoints to find the voter available for stream requests. With the default ports, voter N listens at 127.0.0.1:17850 plus N. Modify the voter and endpoint in the following commands to match the reported leader.

```sh
make build
go build -o bin/logmantle ./cmd/logmantle
printf 'first-event' | bin/logmantle append example 1 - --cluster logmantle-demo --node 1 --target 127.0.0.1:17851 --ca .logmantle-demo/client/stream-ca.pem --cert .logmantle-demo/client/stream.pem --key .logmantle-demo/client/stream-key.pem
bin/logmantle fetch 1 --cluster logmantle-demo --node 1 --target 127.0.0.1:17851 --ca .logmantle-demo/client/stream-ca.pem --cert .logmantle-demo/client/stream.pem --key .logmantle-demo/client/stream-key.pem
```

Volume roles are fixed by the Compose project. Peer traffic stays on the project network. Only the three stream listeners are published to the host, each on loopback. Container health probes read in-container `/healthz`, including on followers. To inspect a running voter inside its container, obtain the project name from `.logmantle-demo/project.json` and use the project service's in-container `logmantle node status --file /run/logmantle/node.toml`. The `leader` command uses the separate quorum readiness endpoint with a bounded polling deadline.

## Restart, shutdown and reset

```sh
go run ./tools/demo restart 1
go run ./tools/demo down
go run ./tools/demo up
```

Restart and ordinary shutdown preserve both types of named volume. Startup requires all original volumes and fails if the node's published voter state is missing. An explicit reset removes the containers, network and volumes for this demonstration after checking project ownership labels.

```sh
go run ./tools/demo -confirm reset
go run ./tools/demo -state .logmantle-demo-new credentials
```

Reset retains the host credentials directory and the uniquely named local image for inspection. Keep or remove those files according to the host's development secret handling practice. Docker caches outside the demonstration project are untouched.

## Executable verification

```sh
make demo-verify DEMO_STATE=.logmantle-demo-verification
```

Use a fresh state directory for each invocation. The verifier builds the image, initializes and starts the cluster, checks in-container health and readiness, and issues authenticated append, fetch and checkpoint requests from the host. It tests graceful and abrupt leader termination, minority availability, container recreation with the same voter volume, duplicate retries across failover, quorum loss and restoration, checkpoint recovery, rejection of a peer certificate at the stream listener, missing storage and duplicate process ownership. The quorum restoration operation reuses the original producer sequence and payload because its isolated attempt can be ambiguous. It ends by removing the disposable project's Docker containers, network and volumes. Process exit and SIGKILL exercise process termination. The deterministic simulator covers modeled power loss.
