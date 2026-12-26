# Hot-bucket replication prototype

## Open the cost decision immediately

Open **Cost_Gate_Replay.html** in a browser. This page works offline and needs no installation. Try 0, 1, 2, 3 and 8 copies. Select **Best plan** to score all nine choices. With the frozen prices, two copies have the highest estimated net saving (53.69 ms). The third leaves peak relief unchanged. **Verify copies** shows the actual installations of buckets 103 and 87. **Check times** compares measured cloud times. **Compare means** moves from one scenario to ten.

The browser calculates net savings from previously reconstructed peak reductions. It does not connect to cloud machines. To independently reconstruct the estimates from the saved inputs and weights, run `python trial3/check_scores.py` after installing NumPy. The retained archive contains CSV measurements from the first pass of scenario 531001. The analysis directory contains all ten scenario summaries.

## Run the interactive Replication Lab

From this directory, with Python 3.10 or newer:

```sh
python -m pip install numpy
python cloud/demo/server.py
```

On Windows, after installing NumPy you can also double-click **cloud/demo/start_demo.bat**. Visit **http://127.0.0.1:8765** in a browser. Keep the terminal open and press Ctrl+C to stop. No GPU, SSH access or RDMA hardware is needed.

1. Select **Replication Lab**, v1, scenario 50 and 10 min. Click **Run simulation**. The first run checks the generated reads and writes against the saved arrays. Expect a bit-identical check. Subsequent runs reuse the scenario.
2. Compare LSTM with EWMA at window 108. KEEP means the bucket ID was selected again. Bucket 115 changes destination from N12 to N00. Load splits are unrounded internally. The modelled LSTM saving for the whole scenario is 18.07%.
3. Select 0.5 min and click **Run simulation** again. The last count saves 23.37% and LSTM saves 23.19% in this scenario.
4. Open **Battlefield Replay** to inspect the simulated movement.

The lab uses saved rankings and target-window loads for placement. It shows simulated demand and modelled savings. The separate cost example uses actual cloud records. All v1 evaluation scenarios 50–59 are included. Additional workloads are in the research data package.
