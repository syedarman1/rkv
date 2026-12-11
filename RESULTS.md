# Results

Every number here is measured, reproducible, and listed with the exact command
and machine that produced it. Nothing is estimated or rounded up.

## Machines

| Name        | Hardware                                  | OS            | Notes |
|-------------|-------------------------------------------|---------------|-------|
| `mac`       | Apple M3 Pro, 11 cores, 18 GiB RAM        | macOS (Darwin 27.2) | `fsync` does not flush the drive cache; `F_FULLFSYNC` does |
| `linux`     | same Mac, Linux in Docker                 | TBD           | details recorded when first used |

Toolchain: rustc 1.100.1. Redis for comparison: 8.12.2 (Homebrew).

## Throughput and latency

_None yet. First `redis-benchmark` numbers arrive in M1._
