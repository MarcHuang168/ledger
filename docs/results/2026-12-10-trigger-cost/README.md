# Reports of the trigger-cost experiment (10 December 2026)

The output of `scripts/measure.sh trigger-cost` at commit `137dd26`:
the no-fault measurement taken in turns on a copy of the dataset as it is
and on a copy with the two commit-time balance triggers dropped.
`docs/FINDINGS.md`, section 17, has the result.

| File | What it is |
|---|---|
| `summary.tsv` | One line per attempt, as in `../2026-12-10` |
| `chaos-<run>.json`, `calibration/chaos-<run>.json` | The harness's reports |
| `<attempt>.copy-sql.log` | The triggers on the copy that attempt ran on |
| `host-load.tsv` | Every 30 s: time and CPU used by all other programs, in percent of one core. The names of the busiest programs were recorded too and are left out here. |

| Attempt | Counted | Report |
|---|---|---|
| round 1, with the check | yes | `chaos-5d1144ee.json` |
| round 1, without | yes | `chaos-7e15bf51.json` |
| round 2, without | yes | `chaos-1d17d4a7.json` |
| round 2, with, first attempt | no, calibration moved 6.9% | `chaos-ef78f79a.json` |
| round 2, with, second attempt | yes | `chaos-cb161037.json` |
| round 3, with | yes | `chaos-f681f89b.json` |
| round 3, without | yes | `chaos-610bb47b.json` |
