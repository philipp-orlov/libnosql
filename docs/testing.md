# Testing in CI/CD

The suite is plain CTest: no external test framework, no fixtures to install,
no network, and every case cleans up its own scratch directory under the
system temp path. `ctest` exits non-zero if anything fails, so a pipeline
needs nothing more than these three commands:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
cmake -E chdir build ctest --output-on-failure
```

Thirty-one tests are registered in a full build. Each test binary has a 900-second
timeout, and `installed_consumer` has 600 seconds. The `mq`, `mqsteady`, replication
and `tar` entries exist only when their subsystem is built:

| test | what it covers |
|---|---|
| `basic` | open/put/get/erase, page-size handling, `Append` bulk loads |
| `env` | option validation, growth, reopening, compaction, sync modes |
| `cursor` | positioning, ranges, erase-while-iterating, re-anchoring |
| `named` | sub-databases, flags, directory hiding, drop |
| `nested` | savepoints, deep nesting, abort semantics |
| `overflow` | large values, overflow runs, reclaim of runs |
| `reclaim` | free list, GC rules, drop returning pages, free-list runs, `shrink()` with and without a reader open |
| `steady` | long-run plateau: page count and file size stop moving |
| `memory` | allocation-free warm reuse, slab page buffers, bounded scratch, mapping ownership and allocation failures |
| `allocbudget` | zero heap allocations per warm transaction, a flat heap across churn rounds, slices that survive a growth |
| `mvcc` | snapshot isolation, readers versus writer, reader pinning, waiting writers served within a bounded number of commits |
| `torture` | randomized operation mixes checked against a `std::map` oracle (open-ended: `fuzz/fuzz_ops.cpp`, every tree flavour, nested and optimistic transactions, spills, shrinks, reopens and compactions) |
| `stress` | everything at once, for the thread sanitizer: a spilling writer, optimistic group commits and `shrink()` while readers check every snapshot and hold slices into it |
| `optimistic` | `OptimisticTxn`: conflict detection, retries, group commit, escalation |
| `separators` | shortest branch separators at splits, rebalances and bulk loads |
| `pipeline` | pipelined `Safe` commits: visibility only once durable, failure handling |
| `spill` | transactions many times `dirtyLimit`: same pages as unbounded, nested commit and abort, cursors and arguments across a spill, coldest pages first, trees of mostly branch pages, values of half the budget, commits whose free list passes it, `shrink()` under a budget, pages smaller than a system page |
| `corrupt` | pages that pass their checksum but lie about their layout: opening, reading and writing must end in an `Error`, never a stray read or write (fuzzing: `NOSQL_BUILD_FUZZERS`, `fuzz/fuzz_pages.cpp`) |
| `prefix` | `DbFlags::PrefixKeys`: the same contents as a plain tree in fewer leaves and branch pages, shared suffixes in reverse order, seeks and scans, nesting, compaction, the format version |
| `power` | every write and flush recorded and replayed: at each point, images that keep any subset of the unflushed sectors must open whole on a committed snapshot no older than the last one reported durable, in every durability mode, spilling and shrinking commits included (open-ended: `fuzz/fuzz_power.cpp`, workloads the fuzzer picks) |
| `mq` | queue semantics: FIFO, leases, redelivery, dead-lettering |
| `mqsteady` | queues under sustained send/receive: no unbounded growth |
| `replication` | checkpoints, base images, bundle format, apply, divergence |
| `replicationtorture` | randomized workloads: a replica must match the primary exactly (open-ended: `fuzz/fuzz_replication.cpp`, segments and bundles damaged, swapped and applied out of order) |
| `fault` | deterministic I/O and partial-write failures around commit/apply/compaction; power cuts at each step of a `NoMetaSync` commit and of a `Lazy`/`None` sync |
| `format` | little-endian bytes, 64-bit page/run hashes, catalog separation, compaction and unsupported-format rejection |
| `checksum` | golden digests, independent reference equality, streaming splits, alignment and concurrency |
| `tar` | the `BlobStorage` side-car archive and its index |
| `inspect` | `nosql/inspect.hpp`: meta pages, trees, the page map, page headers, hashes and nodes, large values and shared prefixes, the free list, damaged pages, bad requests |
| `installed_consumer` | the installed package builds and links for a consumer that finds it with `find_package(nosql)` |
| `hardening` | owner-only file creation, symlink refusal, close-on-exec, network-filesystem detection, preallocation and disk-full at growth, truncation behind the process, handles poisoned by a failed sync or commit barrier, `MapFull` not poisoning, shared handles |

## Useful invocations

The `--test-dir` examples below require CMake 3.20 or newer. With CMake 3.16,
use `cmake -E chdir build ctest ...` as above.

```sh
ctest --test-dir build --output-on-failure          # the default gate
ctest --test-dir build -j8                          # tests are independent
ctest --test-dir build -R 'basic|cursor|named'      # fast subset for PRs
ctest --test-dir build -E 'torture|steady'          # skip the long ones
ctest --test-dir build -R torture --repeat until-fail:50   # flake hunting
ctest --test-dir build --output-junit results.xml   # CMake 3.21+, for reports
```

`steady` and `torture` are the long-running ones (a few seconds in Release,
considerably more under sanitizers); the rest finish in well under a second.

## Sanitizers

`NOSQL_ENABLE_ASAN=ON` puts `-fsanitize=address,undefined` on the library's
`PUBLIC` interface, so everything linking it is instrumented too. Thread
sanitizer has no dedicated option because it must not be combined with ASan;
pass the flags directly (`-DCMAKE_CXX_FLAGS=-fsanitize=thread
-DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread`). Under sanitizers set
`ASAN_OPTIONS=detect_leaks=1` and `UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1`.

## Notes for pipeline authors

* Tests write to the system temp directory, so a container needs a writable
  `TMPDIR` — the default is fine, a read-only root filesystem is not.
* Nothing binds a port and nothing shares state between cases, so `ctest -j`
  is safe up to the parallelism the disk can take.
* `steady` asserts on page counts and file sizes; it is the test to watch for
  a regression in allocation or reclamation, and it is deterministic.
* `torture` is randomized but seeded, so a failure reproduces exactly.
* Under sanitizers, raise `--timeout` (the per-test default here is 900s) and
  expect the suite to take an order of magnitude longer.
* To smoke-test the examples in the same pipeline, run
  `./build/examples/example_quickstart` in a scratch directory; each example
  is self-contained, and a library error propagates out of `main` as an
  uncaught exception, so a broken build fails the step.
