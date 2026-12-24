"""Score the SPC answers for accuracy and provenance: python benchmarks/score.py DIR...

The expected figures were read from the provider by hand, not through the
gateway, on 2026-12-24. They belong to the cached provider answers of that day;
refresh both together. r2 has two valid series (DF_EMPRATES and the newer SDG
indicator): "r2 newest" counts answers that found the newer one, by its figure
for Kiribati in 2023 or Fiji in 2024. "source" means the answer names
the dataflow id or links the query; "link" means it links the query.
"""

import sys
from collections import defaultdict
from pathlib import Path

from report import load

EXPECTED = {
    # latest value and its month
    "r1": lambda a: "123.2" in a and any(m in a for m in ("November 2026", "2026-11", "Nov 2026")),
    # a ten-year span ending in 2025 or 2026, exact or rounded
    "r3": lambda a: any(
        all(any(v in a for v in value) for value in span)
        for span in (
            (("919176", "919200", "919000"), ("935285", "935300", "935000")),
            (("918594", "918600"), ("931024", "931000")),
        )
    ),
    "r2": lambda a: any(v in a for v in ("2.79", "2.8%", "5.36", "5.4%")) and "202" in a,
    # Fiji's published inflation rate, 2021 to 2025
    "c1": lambda a: all(v in a for v in ("1.5", "6.1", "2.9", "3.9", "-1.4")),
}


def main() -> None:
    rows = [load(p) for d in sys.argv[1:] for p in sorted(Path(d).glob("spc__*.jsonl"))]
    groups = defaultdict(list)
    for r in rows:
        if r["question"][0] in "rc":
            groups[(r["model"], r["label"])].append(r)
    print("| model | gateway | r1 right | r3 right | r2 newest | c1 right | source | link |")
    print("|---" * 8 + "|")
    for (model, label), rs in sorted(groups.items()):
        cells = [model, label]
        for question, check in EXPECTED.items():
            answers = [r["answer"] for r in rs if r["question"] == question]
            plain = [a.replace(",", "").replace("\u2212", "-").replace("\u2013", "-") for a in answers]
            cells.append(str(sum(map(check, plain))) + "/" + str(len(plain)))
        linked = [r for r in rs if "/rest/data/" in r["answer"]]
        named = [r for r in rs if "DF_" in r["answer"] or r in linked]
        cells += [str(len(named)) + "/" + str(len(rs)), str(len(linked)) + "/" + str(len(rs))]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
