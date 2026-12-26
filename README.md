# Cost-aware hot-bucket replication for RDMA key-value stores

**[Working prototype and instructions](prototype/README.md)** · **[Download the runnable ZIP](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Working-Prototype.zip)**

Extract the ZIP. Open **Cost_Gate_Replay.html** for the offline decision viewer or launch the Python **Replication Lab** to change the lead time and follow a bucket from source to destination. The prototype runs on a laptop. No cloud account is required.

The experiment compares demand prediction, replica placement, observation age and copy costs on matched requests. A real four-instance eRDMA deployment replayed simulated demand. In the final large-copy trial, the controller kept 1.82 copies per window on average. Compared with a fixed eight-copy plan it saved 46.17 ms per window across ten new scenarios. The per-window files, planned comparisons and measured costs distinguish this result from simulated load savings.

## Evidence

- [Window-level cost reconstruction](prototype/trial3/check_scores.py)
- [C++ coordinator and cost check](prototype/trial3/source/rdma/v1_gate_main.cpp)
- [Mean component times](prototype/trial3/analysis/means.csv) and [paired comparisons](prototype/trial3/analysis/primary.csv)

Jintao Liu · Xiamen University Malaysia

## Research files

| Question | Where to start |
| --- | --- |
| How does the system work? | [C++ core](src), [RDMA backend](rdma), [unit tests](tests), [dashboard](dashboard) |
| What was trained? | [Training pipelines](ml), [training split and attribution](data/training/replica-severe1024-2026-11-29), [model metrics](models) |
| Which demand was observed or simulated? | [Trace processing, simulation rules and evaluation logs](studies/2026-12-final), [Wikipedia supplement](results/wikipedia) |
| How was the cloud experiment controlled? | [Three service trials and protocols](results/freeze-531), [final trial analysis](results/freeze-531/cloud-v1-531/analysis) |
| How can I check the statistics? | [Recalculation script and tables](results/statistics/audit) |

### Download only the data you need

For the interactive prototype, use the standalone ZIP at the top. For research, download the [source tree](https://github.com/Ljt0721/hotbucket-rdma/archive/refs/heads/main.zip) and extract the desired [data archives](https://github.com/Ljt0721/hotbucket-rdma/releases/tag/v1.0) **into the directory containing this README**. Merge the directories so that there is one results directory. Each archive preserves relative paths. See [SHA-256 checksums](SHA256SUMS).

| File | Contents |
| --- | --- |
| [Spatial.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Spatial.zip) | Simulated entity scenarios, including evaluation inputs |
| [Traces.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Traces.zip) | Derived workload arrays, exported decisions and supporting data |
| [Forecasts.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Forecasts.zip) | Forecast arrays from the lead-time study |
| [Measurements.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Measurements.zip) | Processed training examples, model weights, large tables, run inputs and logs |
| [CostTrials.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/CostTrials.zip) | Installation costs, node selection and admission trials |
| [PredictionTrials.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/PredictionTrials.zip) | Bottleneck, combined, net benefit, factor and lifetime trials |
| [ServiceTrials.zip](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/ServiceTrials.zip) | Per-run records for the three 16-service trials |

### Verify results offline

Use a fresh copy for recalculation. With Spatial.zip and Traces.zip extracted, run the following from the repository root. The script writes derived tables in results/statistics/audit. It checks the recorded paired results and recomputes write-aware savings. No server access is involved.

```sh
python -m pip install numpy pandas scipy
python results/statistics/audit/recompute.py
```

To build the portable core with CMake 3.20 or newer and a C++17 compiler, run the commands below. The RDMA backend separately requires Linux and RDMA development libraries.

```sh
cmake -S . -B build
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

### Scope and provenance

Study identifiers preserve the original paths used by the analysis scripts. Physical services shared three memory hosts and one coordinator. The data distinguish synthetic scenarios from derived public trace counts. Timing repetitions within one scenario are repeated measurements. The independent unit for the final comparison is the scenario.

The public archive excludes account information, original device-level provider records, third-party raw downloads, duplicate deployment bundles, machine configuration and writing materials. Network addresses in launch examples use documentation ranges. Some archived scripts expect the original directory layout, cloud aliases or hardware. Run the offline checks above to inspect the results locally. Nested run archives have been repacked for distribution. Original protocol hashes refer to the frozen inputs, while SHA256SUMS identifies the distributed packages. The repository licence covers project code. Third-party data retain their own terms, including the [Twitter trace licence](data/training/replica-severe1024-2026-11-29/LICENSE-Twitter.txt).
