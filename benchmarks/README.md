# Cost and accuracy benchmark

Seven questions modelled on the ABS study "What it costs to answer ABS data questions with AI"
(December 2026), asked through one or more gateway checkouts with Claude models.

```bash
python3 benchmarks/run.py --suite spc --out OUT --cache CACHE --model claude-haiku-5-5 --reps 3 \
    old=/path/to/other/checkout new=.
python3 benchmarks/run.py ... --env SDMX_TOOL_PROFILE=core core=.   # the short tool list
python3 benchmarks/report.py OUT --by-question    # trips, tokens, cost
python3 benchmarks/score.py OUT                   # accuracy and provenance (spc suite)
python3 benchmarks/show.py OUT/<run>.jsonl        # one transcript
```

- Models run through the Claude Code CLI, so the runs use its login and quota.
- Each checkout needs its own `.venv`. Labels must not contain `__`.
- `cached_server.py` stores provider answers in CACHE, so all versions see the same data. Delete the
  cache, and refresh `EXPECTED` in `score.py`, to test against current data.
- Suites: `spc`; `oecd` (OECD limits requests, so warm the cache slowly); `abs`, the original
  questions, for when the ABS API is available.
- Costs use the ABS report's prices (AWS Bedrock Sydney). They are not comparable with its figures
  unless the `abs` suite is run, since the data and some of the questions differ.
- A label is a name for the folder and its settings; use a new OUT, or a new label, after changing the code.
- Three runs per question show large differences only.
