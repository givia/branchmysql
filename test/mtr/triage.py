#!/usr/bin/env python3
"""Classify the first divergence of each mysqltest run (see run.sh).

mysqltest stops at the first unexpected error or output difference, so a
FAIL only tells about the *first* blocker. This prints, per test and mode,
where it stopped and why, in categories:

  refused      BranchMySQL refused a feature on a branched table (error 1235)
  parser-gap   the TiDB parser does not know the syntax (refused when it
               touches a branched table)
  plan/stats   EXPLAIN output, optimizer notes, handler/status counters: the
               rewritten query has a different plan, not different rows
  metadata     SHOW CREATE TABLE / information_schema show the branch columns
  environment  connection over a Unix socket, missing privileges, files...
  result-diff  query output differs: NEEDS REVIEW (possible bug)
  error-N      an unexpected MySQL error N
  same as direct  the branch run diverged exactly like the direct run
"""
import os
import re
import sys

root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
modes = ["direct", "pass", "branch"]

PLAN = re.compile(r"(^-?\+?(id\tselect_type|EXPLAIN|-> |Note\t1003|Handler_|Created_tmp|Select_|Sort_|Last_query_cost|"
                  r"rows\tfiltered|.*\t(ALL|ref|range|index|eq_ref|const)\t)|optimizer|Using (where|index|temporary|filesort))")
META = re.compile(r"(CREATE TABLE `|branch_id|revision|is_deleted|_bm_|KEY `)")
ENV = re.compile(r"(socket|Access denied|command denied|secure-file-priv|errno: 2\b|No such file|plugin|have_)", re.I)


def classify(log):
    lines = log.splitlines()
    stop = next((l for l in lines if l.startswith("mysqltest: At line")), "")
    m = re.match(r"mysqltest: At line (\d+)", stop)
    at = int(m.group(1)) if m else None
    err = next((l for l in lines if l.startswith("ERROR ")), "")
    if "1235" in err:
        if "parser:" in err:
            return at, "parser-gap", err[err.find("support") + 8:][:90]
        return at, "refused", err[err.find("support") + 8:][:90]
    if err:
        if ENV.search(err):
            return at, "environment", err[:90]
        code = re.search(r"ERROR (\d+)", err)
        return at, "error-" + (code.group(1) if code else "?"), err[:90]
    if stop and not any(l.startswith(("+", "-")) for l in lines):
        return at, "environment" if ENV.search(stop) else "other", stop[:90]
    diff = [l for l in lines if l[:1] in ("+", "-") and not l.startswith(("+++", "---"))]
    if not diff:
        return at, "other", (stop or lines[-1] if lines else "")[:90]
    if all(PLAN.search(l) for l in diff[:6]):
        return at, "plan/stats", diff[0][:90]
    if META.search(diff[0]):
        return at, "metadata", diff[0][:90]
    return at, "result-diff", diff[0][:90]


def same_as_direct(log, direct):
    """The same divergence as the direct run (environment, server
    configuration): nothing the proxy changed."""
    def norm(x):
        return [l for l in x.splitlines() if not l.startswith(("---", "+++", "Warnings from")) and "[::1]:" not in l]
    return bool(direct) and norm(log) == norm(direct)


# Authoritative outcomes (mysqltest exit codes) recorded by run.sh.
outcomes = {}
for l in open(os.path.join(root, "summary.md")):
    cells = [c.strip() for c in l.strip().strip("|").split("|")]
    if len(cells) == 4 and cells[0] not in ("test", "---"):
        outcomes[cells[0]] = dict(zip(modes, cells[1:]))


tests = list(outcomes)
if len(sys.argv) > 1:
    tests = sys.argv[1:]
total_lines = {}
lp = os.path.join(os.path.dirname(root), "lines.txt")
if os.path.exists(lp):
    for l in open(lp):
        n, c = l.split()
        total_lines[n] = c
print("| test | lines | direct | pass | branch: stopped at | branch: first blocker | detail |")
print("|---|---|---|---|---|---|---|")
for t in tests:
    res = {}
    for m in modes:
        p = os.path.join(root, m, t + ".log")
        res[m] = open(p, errors="replace").read() if os.path.exists(p) else ""
    st = outcomes.get(t, {m: "-" for m in modes})
    if st["branch"] == "pass":
        at, cat, detail = None, "-", ""
    elif same_as_direct(res["branch"], res["direct"]):
        at, cat, detail = None, "same as direct", ""
    else:
        at, cat, detail = classify(res["branch"])
    pcat = ""
    if st["pass"] != st["direct"]:
        _, pc, pd = classify(res["pass"])
        pcat = f" (pass: {pc}: {pd})"
    detail = detail.replace("|", "\\|")
    print(f"| {t} | {total_lines.get(t, '')} | {st['direct']} | {st['pass']}{pcat} | {at or ''} | {cat} | `{detail}` |")
