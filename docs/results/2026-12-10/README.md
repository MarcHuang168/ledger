# Reports behind the README figures (10 December 2026)

The output of `scripts/measure.sh nofaults` and `scripts/measure.sh faults`
at commit `42a1b6a`, copied from the uncommitted `results/` directory so the
figures in the README can be checked. `docs/FINDINGS.md`, section 16,
describes the session.

| File | What it is |
|---|---|
| `summary.tsv` | One line per attempt: the calibration benchmark before and after, whether the attempt counted, the verdict, committed writes/s. The `log` column names console logs that are not copied here. |
| `chaos-<run>.json` | The harness's report for one attempt: configuration, environment, counters, latencies, verification |
| `calibration/chaos-<run>.json` | The reports of the calibration benchmark, two per attempt |
| `host-load.tsv` | Every 30 s: time, CPU used by all other programs in percent of one core, and a column that was 0 throughout (a check for one particular game) |

Not copied: the console, server and Toxiproxy logs (183 MB).

| Attempt | Counted | Report |
|---|---|---|
| no faults 1 | yes | `chaos-7b6306af.json` |
| no faults 2 | yes | `chaos-659cbe97.json` |
| no faults 3 | yes | `chaos-d0862085.json` |
| faults 1 | yes | `chaos-8be71f21.json` |
| faults 2, first attempt | no, calibration moved 7.7% | `chaos-5226e123.json` |
| faults 2, second attempt | yes | `chaos-8b3c1978.json` |
| faults 3 | yes | `chaos-4179951b.json` |

The README's speed table is the median of the three attempts that counted;
its fault table is their sum. For example:

```sh
jq '.workload.committed_per_second, .workload.end_to_end_latency_ms.p99' chaos-8b3c1978.json
jq -s 'map(.faults.server_kills) | add' chaos-8be71f21.json chaos-8b3c1978.json chaos-4179951b.json
```
