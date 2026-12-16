# Documentation index

- [architecture.md](architecture.md): the specification of the engine, data model, state machines, worker, HTTP API, configuration and benchmark runs, which the code must match.
- [browser-demo.md](browser-demo.md): a five-minute dashboard demo script covering a normal run, a killed worker, a duplicate-safe notification, a failure with manual retry, and a cancel.
- [correctness.md](correctness.md): a map from each guarantee or invariant in the specification to the tests that check it, plus what is explicitly not guaranteed or tested.
- [spec-review.md](spec-review.md): the test agent's review of version 1.0 of the specification, listing the discrepancies, ambiguities and gaps it found.
- [test-interfaces.md](test-interfaces.md): the contract between the engine and the test suites, naming the fixtures, functions and helpers that tests may use.
