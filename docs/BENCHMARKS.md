# Candidate benchmarks

## December 11 offline recovery development build

Paired runs used the released v0.1.0 executable and the x/net-fixed v0.2.0 development executable. Both used the same machine, three processes, TCP loopback, mTLS, APFS and synchronous durable acknowledgement. The Go benchmark driver was 1.27.5. Each cell uses 128 operations per workload. One full run per binary provides no estimate of run-to-run variance. Build and test activity overlapped portions of the development run. Do not infer a causal speed change from these observations. The Go process storage microbenchmarks run in the driver and are distinct from the per-binary cluster comparisons.

| Event bytes | Producers | Append/s, old / new | Append p99 ms, old / new | Eight-record fetch pages/s, old / new |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 19.8 / 18.0 | 65.6 / 84.0 | 2956 / 2597 |
| 128 | 4 | 20.5 / 17.8 | 273.7 / 366.0 | 2843 / 1724 |
| 1024 | 1 | 18.2 / 12.6 | 73.1 / 100.7 | 2642 / 2206 |
| 1024 | 4 | 21.9 / 20.6 | 248.0 / 262.1 | 2022 / 3196 |
| 16384 | 1 | 18.3 / 10.1 | 67.1 / 177.9 | 1599 / 1677 |
| 16384 | 4 | 12.8 / 19.3 | 378.9 / 331.2 | 1459 / 1842 |

Both cluster runs finished all 3,840 RPC samples with zero errors or ambiguous outcomes. Single-producer append slowed most at 16 KiB, while four-producer performance at the same size improved. These are local observations under variable scheduling. [Original run](benchmarks/v0.1.0-comparison-darwin-arm64.json) and [development run](benchmarks/v0.2.0-development-darwin-arm64.json) include p50, p95, p99, throughput, sampled aggregate RSS, failover, reopen and client-visible error counts. The current candidate retains the same synchronous I/O policy.

The follower isolation regression measures a lag of three entries after three committed appends. Status returns to zero after reconnection. Run go test -run TestFollowerLagTracksIsolationAndCatchUp ./internal/consensus.

## Earlier v0.1.0 candidate


The measured target is the extracted Darwin arm64 v0.1.0-rc.1 executable. Measurements ran on an Apple M2 Mac with eight CPUs and 8 GiB RAM, macOS 27.2.1, Go 1.27.4 and disposable directories on the internal APFS system volume. Cluster measurements ran three native processes with independent data directories and authenticated gRPC over TCP loopback. The log retained its normal synchronous publication and acknowledgement rules.

## Reproduce

Run these commands from the verified candidate revision `e6f6083c0a58ef570acaaf25ce014ece44497407`. The measurements apply to v0.1.0-rc.1.

```sh
make release-candidate TARGET=darwin/arm64
candidate_dir=$(mktemp -d)
tar -xzf dist/logmantle-v0.1.0-rc.1-darwin-arm64.tar.gz -C "$candidate_dir"
go build -o bin/logmantle-benchmark ./tools/benchmark
bin/logmantle-benchmark \
  -binary "$candidate_dir/logmantle-v0.1.0-rc.1-darwin-arm64/logmantle" \
  -storage 'APFS, native disposable directories on the internal system volume' \
  > benchmark.json
```

Every payload and concurrency combination uses new data directories and freshly generated TLS material. Each cluster trial uses 128 measured operations per workload and one or four producers. A fetch returns eight records and a checkpoint commit advances its group's processed offset. Duplicate retries repeat the original latest successful request. Successful throughput divides completed successful operations by wall time. Median, p95 and p99 use nearest-rank percentiles over successful operations. Every attempted error and ambiguous mutation is retained in JSON. A failed producer stops advancing its sequence.

The storage microbenchmark measures the real storage Save path with synchronization and durable manifest updates. It counts bytes supplied to the filesystem Write method, including manifest and replacement segment bytes. The ratio divides those bytes by accepted payload bytes and excludes physical copy-on-write and filesystem metadata amplification. Reopen measures reconstructing the manifest and log view with a warm filesystem cache over 32 attempts.

Cluster latency covers invocation through response. Failover measures SIGKILL delivery to quorum readiness on another voter, using 25 ms polling plus request overhead. Aggregate RSS is sampled approximately every 100 ms while the three processes are running and includes shared pages in each process. These measurements are single-machine observations. Loopback, cache state, scheduling and storage pressure can affect tails. They do not establish performance for geographically distributed deployments.

## Measured results

The 2026-12-06 candidate run completed 4,320 sampled operations and 6 failovers. It reported zero errors and zero ambiguous outcomes. The [raw JSON](benchmarks/m8-darwin-arm64.json) retains durations, samples, rates and machine metadata. Latencies are milliseconds.

| Operation | Payload bytes | Concurrency | Samples | Ops/s | Median | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| storage-append-sync | 128 | 1 | 128 | 51.6 | 14.708 | 23.732 | 125.600 |
| storage-reopen | 128 | 1 | 32 | 52.4 | 4.378 | 58.913 | 343.813 |
| storage-append-sync | 1,024 | 1 | 128 | 64.0 | 14.228 | 25.456 | 31.788 |
| storage-reopen | 1,024 | 1 | 32 | 3555.3 | 0.259 | 0.518 | 0.586 |
| storage-append-sync | 16,384 | 1 | 128 | 31.4 | 19.261 | 73.829 | 100.394 |
| storage-reopen | 16,384 | 1 | 32 | 332.2 | 2.993 | 4.263 | 5.431 |
| append | 128 | 1 | 128 | 9.0 | 64.443 | 358.418 | 816.363 |
| duplicate-retry | 128 | 1 | 128 | 17.8 | 53.746 | 74.778 | 120.506 |
| fetch-page-8 | 128 | 1 | 128 | 2258.2 | 0.265 | 0.642 | 0.961 |
| checkpoint-commit | 128 | 1 | 128 | 11.4 | 62.196 | 164.632 | 701.455 |
| checkpoint-read | 128 | 1 | 128 | 2491.4 | 0.264 | 0.531 | 1.554 |
| append | 128 | 4 | 128 | 16.2 | 229.317 | 357.388 | 512.698 |
| duplicate-retry | 128 | 4 | 128 | 11.6 | 259.861 | 723.329 | 848.920 |
| fetch-page-8 | 128 | 4 | 128 | 430.8 | 0.509 | 1.493 | 277.729 |
| checkpoint-commit | 128 | 4 | 128 | 17.1 | 222.986 | 338.001 | 362.509 |
| checkpoint-read | 128 | 4 | 128 | 1561.2 | 0.956 | 3.637 | 44.373 |
| append | 1,024 | 1 | 128 | 16.1 | 55.862 | 94.917 | 105.165 |
| duplicate-retry | 1,024 | 1 | 128 | 19.2 | 51.198 | 61.724 | 67.951 |
| fetch-page-8 | 1,024 | 1 | 128 | 2640.9 | 0.318 | 0.608 | 0.805 |
| checkpoint-commit | 1,024 | 1 | 128 | 19.7 | 51.024 | 58.975 | 64.808 |
| checkpoint-read | 1,024 | 1 | 128 | 2983.9 | 0.268 | 0.502 | 0.570 |
| append | 1,024 | 4 | 128 | 20.4 | 195.646 | 239.429 | 259.597 |
| duplicate-retry | 1,024 | 4 | 128 | 20.0 | 192.154 | 267.689 | 360.421 |
| fetch-page-8 | 1,024 | 4 | 128 | 2774.3 | 0.653 | 1.419 | 22.937 |
| checkpoint-commit | 1,024 | 4 | 128 | 16.9 | 204.114 | 405.183 | 451.540 |
| checkpoint-read | 1,024 | 4 | 128 | 2553.7 | 0.537 | 1.077 | 31.302 |
| append | 16,384 | 1 | 128 | 20.4 | 49.164 | 55.016 | 63.227 |
| duplicate-retry | 16,384 | 1 | 128 | 15.3 | 49.898 | 197.287 | 218.647 |
| fetch-page-8 | 16,384 | 1 | 128 | 1684.0 | 0.451 | 0.897 | 2.706 |
| checkpoint-commit | 16,384 | 1 | 128 | 21.0 | 46.768 | 55.391 | 71.964 |
| checkpoint-read | 16,384 | 1 | 128 | 2917.6 | 0.291 | 0.440 | 0.541 |
| append | 16,384 | 4 | 128 | 21.1 | 186.319 | 227.610 | 247.816 |
| duplicate-retry | 16,384 | 4 | 128 | 19.1 | 205.822 | 240.062 | 246.343 |
| fetch-page-8 | 16,384 | 4 | 128 | 1540.0 | 1.105 | 6.212 | 39.785 |
| checkpoint-commit | 16,384 | 4 | 128 | 19.4 | 206.656 | 245.042 | 262.161 |
| checkpoint-read | 16,384 | 4 | 128 | 2232.8 | 0.776 | 1.367 | 30.796 |

| Payload bytes | Bytes written for 128 durable storage appends | Write amplification |
| ---: | ---: | ---: |
| 128 | 1,340,928 | 81.84× |
| 1,024 | 8,738,304 | 66.67× |
| 16,384 | 66,260,672 | 31.60× |

| Payload bytes | Concurrency | Failover milliseconds | Peak aggregate RSS KiB | RSS samples |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 1356.4 | 74,624 | 325 |
| 128 | 4 | 2587.9 | 74,608 | 270 |
| 1,024 | 1 | 1209.5 | 83,888 | 213 |
| 1,024 | 4 | 1438.7 | 85,632 | 205 |
| 16,384 | 1 | 1543.4 | 127,024 | 210 |
| 16,384 | 4 | 1644.8 | 143,792 | 197 |

Free disk space varied during the batch. The native run retained full synchronization. Results are observations for this run and are sensitive to process and filesystem scheduling.
