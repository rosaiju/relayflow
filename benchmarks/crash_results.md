# Crash test results: benchmark runs

## Part A: fake model

Measured 2026-11-19 (UTC) by `scripts/crash_test.py` (seeds 1, 2, 3). Every number below comes from that run's `report.json`; nothing is estimated.

**What ran.** The fake LLM benchmark `benchmarks/fake/fake-10-crash.json`: 2 fake models x 10 synthetic items = 20 generation steps plus one score step, with real processes (scheduler, a gpu0 worker with 2 slots, a scoring worker) and PostgreSQL 17 in a disposable container. The fake model is a separate server process (3 s load, about 1.5 to 4.5 s per item); it is not a GPU and not llama.cpp.

**Environment.** Windows 11, Python 3.13.12, `postgres:17-alpine`, lease 10.0 s, heartbeat 3.0 s.

**Crashes.** At random moments (seeded), one of: hard kill of the gpu0 worker (its model server survives as an orphan); hard kill of the scoring worker (in every trial once while scoring was running); hard kill of the scheduler; or a simulated reboot (hard kill of every RelayFlow process and model server, then SIGKILL of PostgreSQL with `docker kill`, then a restart of everything). Killed processes restart after a random downtime of 0.5 to 4.0 s.

## Results

| | baseline | seed 1 | seed 2 | seed 3 |
|---|---|---|---|---|
| run status | succeeded | succeeded | succeeded | succeeded |
| crashes injected | 0 | 7 | 7 | 7 |
| by kind | 0 | 3 kill_gpu_worker, 2 kill_scoring_worker, 2 reboot | 2 kill_gpu_worker, 1 kill_scheduler, 1 kill_scoring_worker, 3 reboot | 2 kill_gpu_worker, 2 kill_scheduler, 1 kill_scoring_worker, 2 reboot |
| stored results / distinct (model, item) | 20 / 20 | 20 / 20 | 20 / 20 | 20 / 20 |
| scores | 20 | 20 | 20 | 20 |
| results identical to baseline (sha256) | reference | 20/20 | 20/20 | 20/20 |
| scores identical to baseline | reference | 20/20 | 20/20 | 20/20 |
| attempts in total | 21 | 32 | 31 | 30 |
| attempts lost to crashes (lease expired) | 0 | 11 | 10 | 9 |
| steps redone (distinct) | 0 | 8 | 5 | 9 |
| attempt-seconds lost | 0 | 30.5 | 30.1 | 17.0 |
| other failed attempts | 0 | 0 | 0 | 0 |
| steps failed, then manual run retry | 0 | 0 | 1 | 0 |
| model loads (seconds) | 2 (7.18) | 7 (27.57) | 6 (25.24) | 5 (19.3) |
| orphan model servers reaped | 0 | 3 | 2 | 2 |
| model servers left running at the end | 0 | 0 | 0 | 0 |
| invariant violations | 0 | 0 | 0 | 0 |
| wall time (s) | 46.9 | 114.0 | 123.3 | 95.2 |
| time added vs baseline (s) | - | 67.1 | 76.4 | 48.3 |
| all checks | pass | pass | pass | pass |

## Crash log

*Kept* = generation steps already stored when the crash happened, and the generation seconds they had cost; none of them ran again. *Lost in flight* = steps that were running on the killed process(es) and had to run again.

| seed | t (s) | crash | lost in flight | kept: steps (s) | downtime (s) |
|---|---|---|---|---|---|
| 1 | 7.3 | reboot | 2 | 1 (5.49) | 3.17 |
| 1 | 21.1 | kill_gpu_worker | 2 | 1 (5.49) | 2.07 |
| 1 | 35.2 | kill_scoring_worker | 0 | 6 (26.6) | 0.83 |
| 1 | 42.5 | reboot | 2 | 9 (35.9) | 2.01 |
| 1 | 59.4 | kill_gpu_worker | 2 | 13 (56.43) | 2.06 |
| 1 | 74.2 | kill_gpu_worker | 2 | 17 (78.53) | 3.81 |
| 1 | 95.6 | kill_scoring_worker (while scoring) | 1 | 20 (101.59) | 0.61 |
| 2 | 14.7 | reboot | 2 | 5 (20.24) | 0.7 |
| 2 | 24.5 | reboot | 2 | 5 (20.24) | 3.08 |
| 2 | 41.9 | kill_gpu_worker | 2 | 7 (36.13) | 2.62 |
| 2 | 56.1 | kill_scheduler | 0 | 11 (53.55) | 1.05 |
| 2 | 67.3 | kill_gpu_worker | 2 | 17 (75.28) | 3.03 |
| 2 | 85.5 | reboot | 1 | 19 (84.82) | 2.4 |
| 2 | 104.5 | kill_scoring_worker (while scoring) | 1 | 20 (93.61) | 1.44 |
| 3 | 8.2 | kill_gpu_worker | 2 | 2 (11.61) | 1.79 |
| 3 | 21.5 | kill_scheduler | 0 | 5 (29.21) | 0.73 |
| 3 | 28.4 | reboot | 2 | 10 (43.84) | 1.41 |
| 3 | 40.3 | reboot | 2 | 11 (49.4) | 2.15 |
| 3 | 58.4 | kill_gpu_worker | 2 | 14 (69.28) | 2.74 |
| 3 | 68.7 | kill_scheduler | 0 | 14 (69.28) | 3.54 |
| 3 | 77.8 | kill_scoring_worker (while scoring) | 1 | 20 (96.05) | 3.09 |

## Work kept and work lost

Over 21 crashes in 3 trials:

* **kept:** 1062.6 generation-seconds of completed steps were not run again, summed over the crashes. This is the work that a runner restarting from scratch after each crash would have repeated; it is computed from the measured time of each stored step, not by running such a runner;
* **lost:** 77.6 attempt-seconds of steps that were in flight when killed, plus 50.6 s of extra model loading compared with the baseline.

These are seconds of the fake model on a laptop, not GPU-hours.

## Findings

* **Seed 2: a step failed on crashes alone.** `g00_00004` was running on the GPU worker in 4 of the crashes. A lost lease counts as a failed attempt (spec 6.6, 6.7) and the default `max_attempts` is 3, so after its third lost attempt the step failed: the other steps finished, scoring stayed blocked and the run ended `failed`. The harness then retried the run, as an operator would (`retry_run`; Step 4 exposes it as `retry_failed_steps`), which re-ran only that step and the scoring (1 retry). The final results still matched the baseline.
* Restarted GPU workers found the GPU lock still held by a killed predecessor 0 time(s); processes exited unexpectedly 0 time(s).
* 7 orphaned model servers left by killed GPU workers were stopped by the next model load. Attempts that failed for any reason other than a crash (including out of memory): 0. Model servers left running after the trials: 0.
* Seed 1: 1 kill(s) while scoring, 1 scoring attempt(s) lost, 20 scores stored (one per (model, item)).
* Seed 2: 1 kill(s) while scoring, 1 scoring attempt(s) lost, 20 scores stored (one per (model, item)).
* Seed 3: 1 kill(s) while scoring, 1 scoring attempt(s) lost, 20 scores stored (one per (model, item)).

## Limitations

* **Fake model only.** Nothing in part A ran on a GPU or with llama.cpp; what a crash costs there is the subject of part B.
* **Compared with what.** *Kept* compares with restarting the whole run. The research runner already resumes from its own per-item JSONL file, so against it the gain is not this work but automatic restarts, retries, one stored result per (model, item) enforced by PostgreSQL, orphan cleanup and the GPU lock.
* **Identical results** hold here because the fake model is deterministic. They say nothing about llama.cpp (part B).
* **A process kill is not a power cut.** PostgreSQL is SIGKILLed, but the host OS and disk survive; durability under power loss depends on PostgreSQL's WAL and fsync and the hardware, and is not tested.
* Execution is at-least-once: a step killed in flight runs again. Only one result per (model, item) is stored.
* One machine, a few trials: the times are single measurements, not averages.

<!-- real model: everything below is kept when the fake part is rewritten -->

## Part B: real model (Ornith-1.5-35B-A3B, llama.cpp)

Measured 2026-12-23 22:11 to 2026-12-24 01:08 UTC on the lab server (RTX 4500 Ada, NVIDIA driver 595.112.07) by `scripts/crash_test_research.py` (seeds 1, 2, 3, default settings). These numbers must not be mixed with part A: different model, hardware and crash types.

**What ran.** The same 30 panel questions, spec and frozen settings as the real-model run of 2026-12-09, through the research backend, including the two LLM judges in the score step. One uninterrupted baseline, then three trials with 6 crashes each. One worker held `gpu0` and `scoring`, plus the scheduler. Each trial used its own new database; PostgreSQL was never stopped.

**Crashes** (all SIGKILL, at seeded times; the killed process was restarted after 1.2 to 3.7 s):

* `kill_worker`: the worker only; its bridge must notice and stop llama-server;
* `kill_worker_and_bridge`: both, so llama-server is left as a real orphan holding the GPU;
* `kill_worker_tree`: worker, bridge and llama-server together;
* `kill_scheduler`: the scheduler;
* `kill_scoring`: the worker while the score step ran, each time with a judge model loaded.

### Results

| | baseline | seed 1 | seed 2 | seed 3 |
|---|---|---|---|---|
| run status | succeeded | succeeded | succeeded | succeeded |
| crashes injected | 0 | 6 | 6 | 6 |
| kill_worker | - | 2 | 2 | 2 |
| kill_worker_and_bridge | - | 1 | 1 | 1 |
| kill_worker_tree | - | 1 | 1 | 1 |
| kill_scheduler | - | 1 | 1 | 1 |
| kill_scoring | - | 1 | 1 | 1 |
| stored results / distinct / expected | 30 / 30 / 30 | 30 / 30 / 30 | 30 / 30 / 30 | 30 / 30 / 30 |
| duplicate results | 0 | 0 | 0 | 0 |
| missing results | 0 | 0 | 0 | 0 |
| answers identical to the baseline | reference | 30/30 | 30/30 | 30/30 |
| scores identical to the baseline | reference | 30/30 | 30/30 | 30/30 |
| attempts lost to crashes | 0 | 5 | 5 | 5 |
| steps redone (questions + scoring) | 0 | 4 + 1 | 4 + 1 | 4 + 1 |
| GPU-worker seconds lost in those attempts | 0 | 453.4 | 491.1 | 447.4 |
| other failed attempts | 0 | 0 | 0 | 0 |
| model loads | 1 | 5 | 5 | 5 |
| seconds per model load | 52.4 | 53.5, 54.1, 53.5, 53.5, 53.3 | 53.7, 52.4, 52.4, 53.6, 53.4 | 53.5, 53.6, 53.6, 54.0, 52.3 |
| orphans stopped by the next load | 0 | 1 | 1 | 1 |
| manual retries | 0 | 0 | 0 | 0 |
| total time (s) | 2165.1 | 2800.3 | 2841.9 | 2800.6 |
| time added vs baseline (s) | - | 635.2 | 676.8 | 635.5 |
| processes left running | 0 | 0 | 0 | 0 |
| GPU memory before / after (MiB, RTX 4500 Ada) | 14 / 14 | 14 / 14 | 14 / 14 | 14 / 14 |
| invariant violations | 0 | 0 | 0 | 0 |

*GPU-worker seconds lost* run from the start of each interrupted attempt to the crash. They include the model load when the attempt had started one, and exclude the reload afterwards. *Seconds per model load* include starting the bridge and the full SHA-256 check of the model file.

### Crash log

*Kept* = answers already stored when the crash happened; none was generated again.

| seed | t (s) | crash | answers kept |
|---|---|---|---|
| 1 | 272.6 | kill_worker_and_bridge | 2 |
| 1 | 458.1 | kill_worker | 2 |
| 1 | 666.8 | kill_worker | 4 |
| 1 | 854.4 | kill_scheduler | 4 |
| 1 | 1131.3 | kill_worker_tree | 10 |
| 1 | 2682.0 | kill_scoring | 30 |
| 2 | 266.8 | kill_worker | 2 |
| 2 | 433.9 | kill_worker | 2 |
| 2 | 672.4 | kill_scheduler | 4 |
| 2 | 803.2 | kill_worker_and_bridge | 5 |
| 2 | 991.8 | kill_worker_tree | 7 |
| 2 | 2722.6 | kill_scoring | 30 |
| 3 | 235.5 | kill_worker_and_bridge | 2 |
| 3 | 443.9 | kill_worker | 2 |
| 3 | 582.7 | kill_scheduler | 4 |
| 3 | 805.7 | kill_worker_tree | 5 |
| 3 | 993.7 | kill_worker | 7 |
| 3 | 2684.0 | kill_scoring | 30 |

### Findings

* **No answer and no score changed** in 18 crashes. The baseline itself also equals the 2026-12-09 run: 30/30 answers, 30/30 scores, 20/30 correct.
* **One difference from the baseline: the reasoning text of the judge gpt-oss-20b.** It was identical on 9/9 judged answers in seed 1, but on only 4/9 in seeds 2 and 3. Crashes are not needed to explain it: two uninterrupted runs (2026-12-09 and this baseline) also agree on only 4/9. Its verdicts were the same 9/9 every time. The text of the other judge, Qwen3.8-27B, was identical 9/9 in every run. The script does not compare judge text; this was checked separately from the stored judge files.
* **Orphans:** a killed worker's bridge, and any llama-server it had running, were gone 0.06 to 0.16 s after `kill_worker` and `kill_scoring`. The 3 deliberate orphans were stopped by the next load.
* **Process marker:** a separate probe read GPU 1 every 2 s. All 29 processes it saw there carried this test's marker, never more than one at a time, judges included.
* **GPU memory release was not timed.** The script checks that a killed process is gone, not when its GPU memory is free. In one `kill_worker` crash the probe read 20,614 MiB in the same second as the kill, which does not show whether the process was still running then; its next logged reading, 3 s later, was 14 MiB. No attempt failed for any reason other than a crash, so no load or scoring attempt was refused because of a busy GPU.

### Limitations

* One model, 30 questions, one GPU, one worker, three trials: single measurements, not averages.
* Every crash before scoring hit while a question was being generated. None hit during a model load.
* Not tested: a reboot or power cut, stopping PostgreSQL, killing only the bridge or only llama-server, several models in one run, and reloading without the SHA-256 check (`verify_gguf: false`), which leaves less time between a kill and the check that the GPU is free.
* The research runner already resumes per question on its own, so *kept* is not a gain over that runner.
