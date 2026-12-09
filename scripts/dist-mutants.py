#!/usr/bin/env python3
"""Mutation testing of the distributed trace implementation.

Each mutant removes or weakens one essential protocol rule
(docs/DIST_PROTOCOL.md) in the real implementation. For each mutant the
script applies the edits, runs the distributed failure tests and the
differential harness, then restores the sources. A mutant is "killed" if a
suite fails. Every mutant must be killed; a survivor is either a redundant
rule (to be argued in the report) or a gap in the validation.

  GO=scripts/go.sh scripts/dist-mutants.py [name...]

Environment: GO (go command, default scripts/go.sh), MUTANT_CASES
(differential cases per variant, default 60), MUTANT_REPORT (default
dist-results/mutants.json).
"""
import json, os, pathlib, subprocess, sys, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
PART, COORD, PROXY = "internal/dtrace/part.go", "internal/dtrace/coord.go", "internal/proxy/dist.go"

MUTANTS = {
    # Snapshot reads (§4.4): stale visibility information.
    "snapshot-read-unbounded-by-head": [
        (PROXY, "\tif (rr || snap >= 0) && (c[0].Bound", "\tif rr && (c[0].Bound"),
    ],
    "overlay-ignores-snapshot": [
        (PART, "visible := d.State == Committed && (s < 0 || d.G <= s) &&", "visible := d.State == Committed &&"),
    ],
    "committed-invisible-until-materialized": [
        (PART, "\tvisible := d.State == Committed", "\tvisible := false && d.State == Committed"),
    ],
    "stale-decision-cache": [
        (PART, "\tif d.Decided() || (s >= 0 && s <= d.W) {", "\tif d.Decided() || s <= d.W {"),
    ],
    # Store fencing (§4.5).
    "no-watermark-fence": [
        (PART, "\tif w < maxG {", "\tif false && w < maxG {"),
    ],
    "no-cluster-binding": [
        (PART, "\tif clusterID != bound {", "\tif false && clusterID != bound {"),
    ],
    # Ordinary writes (§4.6): missing fencing of ordinary commits.
    "no-epoch-check-at-commit": [
        (PROXY, '\treturn fmt.Sprintf(" AND dist_pending = 0 AND dist_epoch = %d", s.distEpoch)', '\treturn ""'),
    ],
    # Validation (§4.2): first committer wins, doom.
    "no-first-committer-validation": [
        (PART, "\t\tif pending != 0 || head-s.fork != num(r, 0, 0) {", "\t\tif pending != 0 {"),
    ],
    "no-doom-check": [
        (PART, "\t\t\tif r.RowNumber() > 0 {\n\t\t\t\trollback(conn)\n\t\t\t\treturn refuse(mysql.ER_UNKNOWN_ERROR, \"trace %s aborted: trace %s committed",
         "\t\t\tif false && r.RowNumber() > 0 {\n\t\t\t\trollback(conn)\n\t\t\t\treturn refuse(mysql.ER_UNKNOWN_ERROR, \"trace %s aborted: trace %s committed"),
    ],
    # Admission freeze (§4.1): statements after preparation.
    "statements-after-prepare": [
        (PART, "\tswitch s0.state {\n\tcase SubPrepared:", "\tswitch s0.state {\n\tcase \"x\":"),
        (PART, "\tswitch s.state {\n\tcase SubPrepared:\n\t\trollback(conn)", "\tswitch s.state {\n\tcase \"x\":\n\t\trollback(conn)"),
    ],
    "ignore-dead-guard": [
        (PART, "WHERE sub = %d AND stopped = 1 ORDER BY id LIMIT 1 FOR SHARE SKIP LOCKED", "WHERE sub = %d AND stopped = 2 ORDER BY id LIMIT 1 FOR SHARE SKIP LOCKED"),
    ],
    "ignore-abort-requests": [
        (PART, "\t\treason, err := p.pendingAbort(conn, s.pk, true)\n\t\tif err != nil {\n\t\t\treturn fail(err)\n\t\t}\n\t\tif reason != \"\" {",
         "\t\treason, err := p.pendingAbort(conn, s.pk, true)\n\t\tif err != nil {\n\t\t\treturn fail(err)\n\t\t}\n\t\tif false && reason != \"\" {"),
        (COORD, "\t\tif r.RowNumber() > 0 {\n\t\t\treason = str(r, 0, 0)\n\t\t}", "\t\tif false && r.RowNumber() > 0 {\n\t\t\treason = str(r, 0, 0)\n\t\t}"),
    ],
    # Decision (§4.3): incomplete preparation, non-single decision.
    "decide-without-all-votes": [
        (COORD, '\t\t\t\tif st := str(r, i, 1); st != "PREPARED" {', '\t\t\t\tif st := str(r, i, 1); st == "REFUSED" {'),
    ],
    "decision-not-final": [
        (COORD, "\t\tif t == nil || t.state != Preparing {\n\t\t\trollback(conn)\n\t\t\treturn nil\n\t\t}\n\t\tr, err := conn.Execute(fmt.Sprintf(\"SELECT reason FROM daborts",
         "\t\tif t == nil {\n\t\t\trollback(conn)\n\t\t\treturn nil\n\t\t}\n\t\tr, err := conn.Execute(fmt.Sprintf(\"SELECT reason FROM daborts"),
        (COORD, "decided_at = NOW(6) WHERE id = %d AND state = 'PREPARING'\", num(r, 0, 0), t.pk)", "decided_at = NOW(6) WHERE id = %d\", num(r, 0, 0), t.pk)"),
    ],
    "no-state-check-at-acquire": [
        (PART, "\tif d.State != Active {\n\t\treason = fmt.Sprintf(\"an operation arrived", "\tif false && d.State != Active {\n\t\treason = fmt.Sprintf(\"an operation arrived"),
    ],
    # Reservation (§4.2) and materialization (§4.3).
    "prepare-without-reservation": [
        (PART, "\t\tif _, err := conn.Execute(fmt.Sprintf(\"UPDATE %s SET head_revision = %d, dist_pending = %d, dist_epoch = dist_epoch + 1 WHERE id = %d\",\n\t\t\tp.Cat.T(catalog.BranchesTable), rev, rev, s.target)); err != nil {",
         "\t\tif _, err := conn.Execute(fmt.Sprintf(\"UPDATE %s SET head_revision = %d, dist_pending = %d, dist_epoch = dist_epoch WHERE id = %d AND 1=0\",\n\t\t\tp.Cat.T(catalog.BranchesTable), rev, rev, s.target)); err != nil {"),
    ],
    "premature-cleanup": [
        (PART, "\t\tif s.state != SubCommitted && s.state != SubAborted {\n\t\t\treturn fmt.Errorf(\"sub-trace %s on %s is %s: not resolved",
         "\t\tif false {\n\t\t\treturn fmt.Errorf(\"sub-trace %s on %s is %s: not resolved"),
        (COORD, "\t\t\t\tif err != nil || (st != SubCommitted && st != SubAborted) {\n\t\t\t\t\treturn\n\t\t\t\t}",
         "\t\t\t\tif err != nil || (st != SubCommitted && st != SubAborted) {\n\t\t\t\t}"),
    ],
    "materialize-without-reservation-check": [
        (PART, "\t\tif r.RowNumber() == 0 || num(r, 0, 0) != s.reserved {", "\t\tif r.RowNumber() == 0 {"),
        (PART, "\t\tif s.state != SubPrepared {\n\t\t\treturn fail(fmt.Errorf(\"protocol violation", "\t\tif false {\n\t\t\treturn fail(fmt.Errorf(\"protocol violation"),
    ],
}

SUITES = [
    ("failure", ["test", "./test/dist/", "-run", "TestDist[^DB]|TestDistDuplicated", "-count=1", "-timeout", "20m"], {}),
] + [
    (f"diff-{v}", ["test", "./test/dist/", "-run", "TestDistDifferential$", "-count=1", "-timeout", "30m"],
     {"DIST_CASES": os.environ.get("MUTANT_CASES", "60"), "DIST_VARIANT": v, "DIST_SEED": "7001"})
    for v in ("default", "conflict", "faults")
]


def run(suite):
    name, args, env = suite
    e = dict(os.environ, **env)
    go = os.environ.get("GO", str(ROOT / "scripts/go.sh")).split()
    t0 = time.time()
    p = subprocess.run(go + args, cwd=ROOT, env=e, capture_output=True, text=True)
    out = p.stdout + p.stderr
    fails = [l.strip() for l in out.splitlines() if l.strip().startswith("--- FAIL")]
    disc = [l.strip() for l in out.splitlines() if "discrepancies" in l and "map[" in l]
    return {"suite": name, "failed": p.returncode != 0, "seconds": round(time.time() - t0, 1), "failures": fails[:8] + disc[:2],
            "tail": out.splitlines()[-8:] if p.returncode != 0 and not fails else []}


def main():
    names = sys.argv[1:] or list(MUTANTS)
    report = []
    for name in names:
        saved = {}
        try:
            for f, old, new in MUTANTS[name]:
                path = ROOT / f
                if f not in saved:
                    saved[f] = path.read_text()
                src = path.read_text()
                if src.count(old) != 1:
                    raise SystemExit(f"{name}: edit site in {f} found {src.count(old)} times")
                path.write_text(src.replace(old, new, 1))
            results = []
            for s in SUITES:  # stop at the first suite that kills it
                results.append(run(s))
                if results[-1]["failed"]:
                    break
        finally:
            for f, src in saved.items():
                (ROOT / f).write_text(src)
        killed = any(r["failed"] for r in results)
        report.append({"mutant": name, "killed": killed, "results": results})
        by = ", ".join(f"{r['suite']}{' KILLS' if r['failed'] else ' (survived)'}" for r in results)
        print(f"{'KILLED  ' if killed else 'SURVIVED'} {name}: {by}", flush=True)
        for r in results:
            for f in r["failures"] + r["tail"]:
                print(f"           {r['suite']}: {f}", flush=True)
    out = os.environ.get("MUTANT_REPORT", str(ROOT / "dist-results/mutants.json"))
    pathlib.Path(out).write_text(json.dumps(report, indent=1))
    survivors = [r["mutant"] for r in report if not r["killed"]]
    print(f"{len(report) - len(survivors)}/{len(report)} mutants killed" + (f"; survivors: {survivors}" if survivors else ""))
    sys.exit(1 if survivors else 0)


if __name__ == "__main__":
    main()
