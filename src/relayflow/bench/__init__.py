"""LLM benchmark runs on RelayFlow (spec section 12).

One benchmark run = one RelayFlow run. One generation step = one (model, item) pair; a
final `score` step depends on every generation step. Raw outputs are written to
`bench_results` in the same transaction that marks the step succeeded, keyed by
(run_id, model, item_id). Benchmark questions, answer keys and model answers live only in
PostgreSQL and in the operator's data directory, never in this repository.
"""
