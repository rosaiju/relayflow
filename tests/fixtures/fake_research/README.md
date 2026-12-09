Synthetic stand-in for a research harness, for testing `relayflow.bench.research`.
It has the module and function names the bridge calls (panel_common, run_panel,
judge_panel, score_panel), but none of the research code, prompts, questions or answers.
Everything it reads comes from the directory in `FAKE_RESEARCH_ROOT`, which the tests
create. Items carry a `fake` field that scripts the behavior (answer, sleep, crash,
infrastructure failure).
