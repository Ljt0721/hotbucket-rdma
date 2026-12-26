# Cost-aware hot-bucket replication for RDMA key-value stores

**[Working prototype and instructions](prototype/README.md)** · **[Download the runnable ZIP](https://github.com/Ljt0721/hotbucket-rdma/releases/download/v1.0/Working-Prototype.zip)**

Extract the ZIP. Open **Cost_Gate_Replay.html** for the offline decision viewer or launch the Python **Replication Lab** to change the lead time and follow a bucket from source to destination. The prototype runs on a laptop. No cloud account is required.

The experiment compares demand prediction, replica placement, observation age and copy costs on matched requests. A real four-instance eRDMA deployment replayed simulated demand. In the final large-copy trial, the controller kept 1.82 copies per window on average. Compared with a fixed eight-copy plan it saved 46.17 ms per window across ten new scenarios. The per-window files, planned comparisons and measured costs distinguish this result from simulated load savings.

## Evidence

- [Window-level cost reconstruction](prototype/trial3/check_scores.py)
- [C++ coordinator and cost check](prototype/trial3/source/rdma/v1_gate_main.cpp)
- [Mean component times](prototype/trial3/analysis/means.csv) and [paired comparisons](prototype/trial3/analysis/primary.csv)

Jintao Liu · Xiamen University Malaysia
