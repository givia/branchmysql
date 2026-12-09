#!/usr/bin/env python3
"""Mutation testing of the trace PoC (spec §19).

Each mutant is a set of source edits that introduces a known class of bug.
For every mutant the script applies the edits, runs the trace test suites
and restores the sources. A mutant is "killed" if a suite fails (a failing
build also counts, but none of these should fail to build). Every mutant
must be killed.

  GO=go BM_TEST_BACKEND='root:root@tcp(127.0.0.1:13306)/' scripts/trace-mutants.py [name...]

Environment: GO (go command, default "go"), MUTANT_CASES (differential cases
per mutant, default 150), MUTANT_REPORT (default trace-mutants.json).
"""
import json, os, pathlib, subprocess, sys, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
PROXY, TRACE = "internal/proxy/trace.go", "internal/trace/trace.go"

MUTANTS = {
    # Legacy validation
    "compare-row-counts-only": [
        (PROXY, "\t\tfor k, va := range wa {\n\t\t\tvb, ok := wb[k]", "\t\tfor k, va := range map[string][2]string{} {\n\t\t\tvb, ok := wb[k]"),
        (PROXY, "\tfor i := range ra {\n\t\tif ra[i] != rb[i] {", "\tfor i := range ra[:0] {\n\t\tif ra[i] != rb[i] {"),
    ],
    "ignore-row-identities": [
        # Values without their key columns, compared as multisets.
        (PROXY, '\t\t\trows[strings.Join(k, "\\x00")] = strings.Join(vals, "\\x00")',
         '\t\t\tfor _, j := range pkIdx {\n\t\t\t\tvals[j] = ""\n\t\t\t}\n\t\t\trows[strings.Join(k, "\\x00")] = strings.Join(vals, "\\x00")'),
        (PROXY, "\t\tfor k, va := range wa {\n\t\t\tvb, ok := wb[k]",
         "\t\tvar xa, xb []string\n\t\tfor _, v := range wa {\n\t\t\txa = append(xa, v[0]+\"->\"+v[1])\n\t\t}\n"
         "\t\tfor _, v := range wb {\n\t\t\txb = append(xb, v[0]+\"->\"+v[1])\n\t\t}\n\t\tsort.Strings(xa)\n\t\tsort.Strings(xb)\n"
         "\t\tif strings.Join(xa, \";\") != strings.Join(xb, \";\") {\n\t\t\treturn \"write set differs\"\n\t\t}\n"
         "\t\tfor k, va := range map[string][2]string{} {\n\t\t\tvb, ok := wb[k]"),
    ],
    "skip-read-validation": [
        (PROXY, "func equivalent(st ast.StmtNode, a, b *outcome) string {\n",
         "func equivalent(st ast.StmtNode, a, b *outcome) string {\n\tif _, ok := st.(*ast.SelectStmt); ok {\n\t\treturn \"\"\n\t}\n"),
    ],
    "skip-write-set-validation": [
        (PROXY, "\tif why := sameWrites(a.writes, b.writes); why != \"\" {", "\tif why := sameWrites(a.writes, a.writes); why != \"\" {"),
    ],
    "ignore-constraint-mismatch": [
        (PROXY, "\tif a.code() != b.code() {\n\t\treturn fmt.Sprintf(\"outcome differs",
         "\tif a.code() != b.code() && a.code() != 1062 && b.code() != 1062 && a.code() != 1452 && b.code() != 1452 && a.code() != 1451 && b.code() != 1451 {\n\t\treturn fmt.Sprintf(\"outcome differs"),
        (PROXY, "\tif a.err != nil {\n\t\treturn \"\" // the same error", "\tif a.err != nil || b.err != nil {\n\t\treturn \"\" // the same error"),
    ],
    # Coordinator
    "publish-after-abort": [
        (TRACE, "\tif err != nil || t == nil || t.State != Preparing {\n\t\treturn t, err\n\t}\n\tif err := hook(\"finalize.after-prepare\")",
         "\tif err != nil || t == nil || (t.State != Preparing && t.State != Aborted) {\n\t\treturn t, err\n\t}\n\tif err := hook(\"finalize.after-prepare\")"),
        (TRACE, "\tt := scanTrace(r)\n\tif t == nil || t.State != Preparing {\n\t\trollback(conn)",
         "\tt := scanTrace(r)\n\tif t == nil || (t.State != Preparing && t.State != Aborted) {\n\t\trollback(conn)"),
        (TRACE, "\tif reason != \"\" {\n\t\treturn abort(reason)\n\t}", "\tif false && reason != \"\" {\n\t\treturn abort(reason)\n\t}"),
    ],
    "publish-one-table-at-a-time": [
        (TRACE, "\t\trows += n\n",
         "\t\trows += n\n\t\tif _, err := conn.Execute(\"COMMIT\"); err != nil {\n\t\t\treturn nil, err\n\t\t}\n"
         "\t\tif err := begin(conn); err != nil {\n\t\t\treturn nil, err\n\t\t}\n"),
    ],
    "skip-head-check": [
        (TRACE, "head_revision = head_revision + 1 WHERE id = %d AND head_revision = %d AND",
         "head_revision = head_revision + 1 WHERE id = %d AND head_revision >= %d AND"),
    ],
    "ignore-running-participant": [
        # Neither preparation nor publication waits for the trace lock.
        (TRACE, "\tr, err := conn.Execute(fmt.Sprintf(\"SELECT %s FROM %s WHERE trace_id = %s FOR UPDATE\", traceCols, c.Cat.T(TracesTable), q(traceID)))\n\tif err != nil {\n\t\trollback(conn)\n\t\tif isLockTimeout(err) {\n\t\t\t// A participant",
         "\tr, err := conn.Execute(fmt.Sprintf(\"SELECT %s FROM %s WHERE trace_id = %s\", traceCols, c.Cat.T(TracesTable), q(traceID)))\n\tif err != nil {\n\t\trollback(conn)\n\t\tif isLockTimeout(err) {\n\t\t\t// A participant"),
        (TRACE, "\tfail := func(err error) (*Trace, error) { rollback(conn); return nil, err }\n\tr, err := conn.Execute(fmt.Sprintf(\"SELECT %s FROM %s WHERE trace_id = %s FOR UPDATE\"",
         "\tfail := func(err error) (*Trace, error) { rollback(conn); return nil, err }\n\tr, err := conn.Execute(fmt.Sprintf(\"SELECT %s FROM %s WHERE trace_id = %s\""),
    ],
    "publish-legacy-workspace": [
        (TRACE, "publishTable(conn, c.Cat, tb, t.TargetWS, wsHead,", "publishTable(conn, c.Cat, tb, t.LegacyWS, wsHead,"),
    ],
    # Proxy
    "leak-context-through-pool": [
        (PROXY, "\tif s.tr == nil || s.tr.home == nil || s.branch == s.tr.home {\n\t\treturn nil\n\t}\n\treturn s.setBranch(s.tr.home, -1)",
         "\tif true {\n\t\treturn nil\n\t}\n\treturn s.setBranch(s.tr.home, -1)"),
    ],
    "no-crash-guard": [
        (TRACE, '"INSERT INTO %s (trace, reason, stopped) VALUES (%d, %s, 1)"', '"DO 0 /* %s %d %s */"'),
        (TRACE, "\tguard, _ := r.GetInt(0, 0)\n", "\tguard, _ := r.GetInt(0, 0)\n\tguard = -1\n"),
    ],
    "late-arrival-not-aborted": [
        (TRACE, "\tcase Preparing:\n\t\treturn nil, lateArrival(conn, c, traceID, participant)",
         "\tcase Preparing:\n\t\treturn nil, &GateError{ErrTraceInactive, \"inactive\"}"),
        (TRACE, "\tcase Preparing:\n\t\trollback(conn)\n\t\treturn nil, lateArrival(conn, c, traceID, participant)",
         "\tcase Preparing:\n\t\trollback(conn)\n\t\treturn nil, &GateError{ErrTraceInactive, \"inactive\"}"),
    ],
    "no-commit-check": [
        (PROXY, "\treason, err := s.tr.gate.Check()", "\treason, err := \"\", error(nil)"),
    ],
    "untraced-statement-joins-transaction": [
        (PROXY, "\t\t\treturn false, s.traceAbort(\"statement without trace context inside a traced local transaction\")",
         "\t\t\treturn true, nil"),
    ],
}

SUITES = [
    ("integration", ["test", "./test/integration/", "-run", "TestTrace", "-count=1", "-timeout", "15m"], {}),
    ("differential", ["test", "./test/trace/", "-run", "TestTraceDifferential$", "-count=1", "-timeout", "30m"], {"TRACE_CASES": os.environ.get("MUTANT_CASES", "150")}),
]


def run(suite):
    name, args, env = suite
    e = dict(os.environ, **env)
    go = os.environ.get("GO", "go").split()
    t0 = time.time()
    p = subprocess.run(go + args, cwd=ROOT, env=e, capture_output=True, text=True)
    out = p.stdout + p.stderr
    fails = [l.strip() for l in out.splitlines() if l.strip().startswith("--- FAIL")]
    return {"suite": name, "failed": p.returncode != 0, "seconds": round(time.time() - t0, 1), "failures": fails[:8],
            "tail": out.splitlines()[-6:] if p.returncode != 0 and not fails else []}


def main():
    names = sys.argv[1:] or list(MUTANTS)
    report = []
    for name in names:
        edits = MUTANTS[name]
        saved = {}
        try:
            for f, old, new in edits:
                path = ROOT / f
                src = saved.setdefault(f, path.read_text()) if f not in saved else path.read_text()
                if src.count(old) != 1:
                    raise SystemExit(f"{name}: edit site in {f} found {src.count(old)} times")
                path.write_text(src.replace(old, new, 1))
            results = [run(s) for s in SUITES]
        finally:
            for f, src in saved.items():
                (ROOT / f).write_text(src)
        killed = any(r["failed"] for r in results)
        report.append({"mutant": name, "killed": killed, "results": results})
        by = ", ".join(f"{r['suite']}{'' if r['failed'] else ' (survived)'}" for r in results)
        print(f"{'KILLED  ' if killed else 'SURVIVED'} {name}: {by}", flush=True)
        for r in results:
            for f in r["failures"]:
                print(f"           {r['suite']}: {f}", flush=True)
    out = os.environ.get("MUTANT_REPORT", str(ROOT / "trace-mutants.json"))
    pathlib.Path(out).write_text(json.dumps(report, indent=1))
    survivors = [r["mutant"] for r in report if not r["killed"]]
    print(f"{len(report) - len(survivors)}/{len(report)} mutants killed" + (f"; survivors: {survivors}" if survivors else ""))
    sys.exit(1 if survivors else 0)


if __name__ == "__main__":
    main()
