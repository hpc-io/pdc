# DLIO read performance on Perlmutter

Threaded PDC via pdc-ctypes took 893.5 s to load five epochs, compared with 2,222.8 s for HDF5. That is 59.8% less data-loading time on this workload.

## Workload and results

Job 62582883 ran on four Perlmutter CPU nodes with 16 DLIO ranks, 3,360 uncompressed 100 MiB records per epoch, and seven samples per batch. Both modes used the same DLIO code, sample order, and per-rank CPU binding. They loaded pre-generated data and ran sequentially on the same allocation with the existing filesystem cache behavior. Training used zero simulated compute time, and checkpoint writes were disabled.

PDC used four servers per node, four workers and two CPU cores per server, and four CPU cores per DLIO rank. HDF5 reserved the same server cores with idle processes. PDC used Mercury 2.4.1 over CXI with Cray MPICH 9.1.0.

Startup measures the interval from the Slurm client step start to the first DLIO epoch. Each epoch's load time sums the slowest rank's load time for each of the 30 batches.

| Measurement | HDF5 (s) | Threaded PDC at depth seven (s) |
|---|---:|---:|
| Startup | 219.4 | 183.3 |
| Epoch 1 load | 444.8 | 251.7 |
| Epoch 2 load | 577.6 | 179.8 |
| Epoch 3 load | 390.2 | 157.2 |
| Epoch 4 load | 408.6 | 139.1 |
| Epoch 5 load | 401.5 | 165.7 |
| Median epoch load | 408.6 | 165.7 |
| Total epoch load | 2,222.8 | 893.5 |

## Matched PDC controls

In job 62574421, the threaded PDC client used the lookup fix in every case. Moving from depth one to depth seven reduced load time from 1,135.0 s to 569.3 s. The experimental server path at depth seven reduced that to 472.9 s, a further 16.9% reduction. HDF5 took 488.5 s in the same control allocation. Each control measured one epoch.

## Code and validation

- The DLIO patch groups each PyTorch batch into one native pdc-ctypes transfer batch. The bindings retain the output buffers through native completion and return records in sample order.
- For an immutable restart, server workers snapshot exact-region metadata under the cache mutex, then read concurrently through private read-only file descriptors. Directory creation stays out of this read path.
- The lookup fix arms completion before posting the Mercury address lookup and records an address only after the handshake succeeds. All 16 ranks passed 32 lookups each with the progress thread active before timing.

Use `PDC_EXPERIMENTAL_IMMUTABLE_BATCH_READS=1` with `pdc_server restart` to select the server path. Use only quiescent, uncompressed data with one exact stored region per batched request. Keep dataset generation and PDC transfer writes outside that mode. Compile with `PDC_ENABLE_MULTITHREAD=ON`, `PDC_SERVER_CACHE=ON`, `PDC_ENABLE_CHECKPOINT=ON`, and `PDC_ENABLE_ZFP=OFF`.

The benchmark used PDC base `894d409a4213032fac466d35593901e0f122da4c` plus the two PDC changes above. The companion patches apply to DLIO `3fe509f99995394e6b25bd5bb467e083fcc6b1a6` and pdc-ctypes `a56884c558164333bf71edf8763cb7ce6958c50f`. The companion ZIP includes the exact patches, timing JSON, and a runner for generating and reusing datasets on Perlmutter.

On the benchmark source, 74 serial and 70 MPI CTests passed with PDC multithreading enabled. The MPI total combines one CXI pass and 69 TCP passes after Slurm interconnect failures, from jobs 62615122 and 62615589. Focused opt-in restart tests passed in the MPI-disabled TCP and MPI-enabled CXI configurations.
