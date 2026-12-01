// Package rewrite turns application SQL into branch-aware SQL.
//
// The core idea: every reference to a managed table in a read position is
// replaced by a derived table that yields exactly the logically visible rows
// of the session's branch, with only the application columns. Because the
// substitution happens at the table-reference level, JOINs, subqueries, CTE
// bodies, aggregations, GROUP BY/ORDER BY/LIMIT and set operations need no
// special treatment: MySQL evaluates them over the visible rows.
package rewrite

import (
	"fmt"
	"strings"

	"github.com/givia/branchmysql/internal/catalog"
)

// Strategy selects how the visible-row derived table is expressed.
type Strategy string

const (
	// NotExists keeps a candidate version when no better version exists in
	// the chain. It contains no window function or aggregate, so MySQL can
	// merge it into the outer query and use the application predicate on the
	// metadata-prefixed secondary indexes.
	NotExists Strategy = "notexists"
	// Window ranks all versions of each key with ROW_NUMBER(). Simple and
	// obviously correct; used as the reference implementation.
	Window Strategy = "window"
	// Latest keeps a candidate version only if it is the newest eligible
	// version of its key in its own branch (one backward index dive,
	// ORDER BY revision DESC LIMIT 1) and no nearer level has any eligible
	// version (one index dive per nearer level). Mergeable like NotExists,
	// but the per-candidate cost no longer depends on the key's history.
	Latest Strategy = "latest"
)

// Options tune rewriting.
type Options struct {
	Strategy Strategy
	// PointLookups enables the per-level ORDER BY revision DESC LIMIT 1 form
	// when the enclosing query fixes every logical PK column to a constant.
	PointLookups bool
}

// View describes the visible rows of one table for one chain.
type View struct {
	Table *catalog.Table
	Chain []catalog.Level
	// Meta adds _bm_branch and _bm_rev (source version of each row).
	Meta bool
	// Point, when non-nil, holds one SQL constant per PK column.
	Point []string
	// RowID adds the primary key again as _rowid.
	RowID bool
	// HiddenKey exposes the invisible row id of a table without a primary key.
	HiddenKey bool
}

func q(s string) string { return catalog.QuoteIdent(s) }

func (v *View) cols(alias string) []string {
	var out []string
	for _, c := range v.Table.Columns {
		out = append(out, alias+"."+q(c))
	}
	if v.HiddenKey {
		out = append(out, alias+"."+q(catalog.HiddenPK))
	} else if v.RowID {
		out = append(out, alias+"."+q(v.Table.PK[0])+" AS `_rowid`")
	}
	return out
}

// revBound restricts alias's revisions to what level l may see ("" if all).
func revBound(alias string, l catalog.Level) string {
	if l.Bound == catalog.Unbounded {
		return ""
	}
	if l.Temp != 0 {
		return fmt.Sprintf("(%s.%s <= %d OR %s.%s = %d)", alias, q(catalog.ColRevision), l.Bound, alias, q(catalog.ColRevision), l.Temp)
	}
	return fmt.Sprintf("%s.%s <= %d", alias, q(catalog.ColRevision), l.Bound)
}

func levelFilter(alias string, l catalog.Level) string {
	if l.Bound == catalog.Unbounded {
		return fmt.Sprintf("%s.%s = %d", alias, q(catalog.ColBranch), l.Branch)
	}
	return fmt.Sprintf("(%s.%s = %d AND %s)", alias, q(catalog.ColBranch), l.Branch, revBound(alias, l))
}

// live is a cheap pre-filter for candidates of level l: a version superseded
// within what l may see is never the visible one. "" when unknown.
func (v *View) live(alias string, l catalog.Level) string {
	if !v.Table.HasSuperseded {
		return ""
	}
	sup := alias + "." + q(catalog.ColSuperseded)
	if l.Bound == catalog.Unbounded {
		return fmt.Sprintf(" AND %s = 0", sup)
	}
	return fmt.Sprintf(" AND (%s = 0 OR %s > %d)", sup, sup, l.Bound)
}

// levelFilterLive is levelFilter plus the live pre-filter.
func (v *View) levelFilterLive(alias string, l catalog.Level) string {
	if v.live(alias, l) == "" {
		return levelFilter(alias, l)
	}
	return "(" + levelFilter(alias, l) + v.live(alias, l) + ")"
}

// SQL renders the view as a SELECT statement.
func (v *View) SQL(opts Options) string {
	if v.Point != nil && opts.PointLookups {
		return v.pointSQL()
	}
	switch opts.Strategy {
	case Window:
		return v.windowSQL()
	case NotExists:
		return v.notExistsSQL()
	}
	return v.latestSQL()
}

func (v *View) pkMatch(inner, outer string) string {
	var c []string
	for _, p := range v.Table.PK {
		c = append(c, fmt.Sprintf("%s.%s = %s.%s", inner, q(p), outer, q(p)))
	}
	return strings.Join(c, " AND ")
}

// indexOrder is the physical PK order (branch, pk..., revision DESC).
func (v *View) indexOrder(alias string) string {
	o := []string{alias + "." + q(catalog.ColBranch)}
	for _, p := range v.Table.PK {
		o = append(o, alias+"."+q(p))
	}
	return strings.Join(append(o, alias+"."+q(catalog.ColRevision)+" DESC"), ", ")
}

func (v *View) latestSQL() string {
	t := v.Table
	rev := q(catalog.ColRevision)
	br := q(catalog.ColBranch)
	bound := func(alias string, l catalog.Level) string {
		if l.Bound == catalog.Unbounded {
			return ""
		}
		return " AND " + revBound(alias, l)
	}
	var disj []string
	for i, l := range v.Chain {
		var d strings.Builder
		// ORDER BY the whole index prefix: MySQL then reads the PK in index
		// order and stops after one row; ORDER BY revision alone makes it
		// sort all versions of the key (measured, see docs/BENCHMARKS.md).
		fmt.Fprintf(&d, "(`_bm_t`.%s = %d%s%s AND `_bm_t`.%s = (SELECT `_bm_n`.%s FROM %s AS `_bm_n` WHERE `_bm_n`.%s = %d AND %s%s ORDER BY %s LIMIT 1)",
			br, l.Branch, bound("`_bm_t`", l), v.live("`_bm_t`", l), rev, rev, q(t.Name), br, l.Branch, v.pkMatch("`_bm_n`", "`_bm_t`"), bound("`_bm_n`", l), v.indexOrder("`_bm_n`"))
		for _, near := range v.Chain[:i] {
			fmt.Fprintf(&d, " AND NOT EXISTS (SELECT 1 FROM %s AS `_bm_x` WHERE `_bm_x`.%s = %d AND %s%s)",
				q(t.Name), br, near.Branch, v.pkMatch("`_bm_x`", "`_bm_t`"), bound("`_bm_x`", near))
		}
		d.WriteString(")")
		disj = append(disj, d.String())
	}
	return fmt.Sprintf("SELECT %s%s FROM %s AS `_bm_t` WHERE (%s) AND `_bm_t`.%s = 0",
		strings.Join(v.cols("`_bm_t`"), ", "), v.metaCols("`_bm_t`"), q(t.Name), strings.Join(disj, " OR "), q(catalog.ColDeleted))
}

func (v *View) metaCols(alias string) string {
	if !v.Meta {
		return ""
	}
	return fmt.Sprintf(", %s.%s AS `_bm_branch`, %s.%s AS `_bm_rev`", alias, q(catalog.ColBranch), alias, q(catalog.ColRevision))
}

func (v *View) notExistsSQL() string {
	t := v.Table
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s%s FROM %s AS `_bm_t` WHERE (", strings.Join(v.cols("`_bm_t`"), ", "), v.metaCols("`_bm_t`"), q(t.Name))
	for i, l := range v.Chain {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString(v.levelFilterLive("`_bm_t`", l))
	}
	b.WriteString(")")
	// For a candidate at level i, a better version is (a) any version at a
	// nearer level j < i within that level's bound, or (b) a newer version in
	// the candidate's own branch within its bound. One NOT EXISTS per level j
	// keeps each probe a single PK range: (branch_id = Bj, pk = t.pk,
	// revision in (lo, bound]).
	for j, l := range v.Chain {
		fmt.Fprintf(&b, " AND NOT EXISTS (SELECT 1 FROM %s AS `_bm_n` WHERE `_bm_n`.%s = %d", q(t.Name), q(catalog.ColBranch), l.Branch)
		for _, p := range t.PK {
			fmt.Fprintf(&b, " AND `_bm_n`.%s = `_bm_t`.%s", q(p), q(p))
		}
		fmt.Fprintf(&b, " AND `_bm_n`.%s > IF(`_bm_t`.%s = %d, `_bm_t`.%s, -1)", q(catalog.ColRevision), q(catalog.ColBranch), l.Branch, q(catalog.ColRevision))
		if l.Bound != catalog.Unbounded {
			b.WriteString(" AND " + revBound("`_bm_n`", l))
		}
		if j > 0 {
			// Only candidates at level >= j can be beaten by level j.
			var ids []string
			for _, ll := range v.Chain[j:] {
				ids = append(ids, fmt.Sprint(ll.Branch))
			}
			fmt.Fprintf(&b, " AND `_bm_t`.%s IN (%s)", q(catalog.ColBranch), strings.Join(ids, ", "))
		}
		b.WriteString(")")
	}
	fmt.Fprintf(&b, " AND `_bm_t`.%s = 0", q(catalog.ColDeleted))
	return b.String()
}

func (v *View) windowSQL() string {
	t := v.Table
	var pk []string
	for _, p := range t.PK {
		pk = append(pk, "`_bm_t`."+q(p))
	}
	var prio strings.Builder
	prio.WriteString("CASE `_bm_t`." + q(catalog.ColBranch))
	for i, l := range v.Chain {
		fmt.Fprintf(&prio, " WHEN %d THEN %d", l.Branch, i)
	}
	prio.WriteString(" END")
	var filter []string
	for _, l := range v.Chain {
		filter = append(filter, v.levelFilterLive("`_bm_t`", l))
	}
	inner := fmt.Sprintf("SELECT `_bm_t`.*, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s, `_bm_t`.%s DESC) AS `_bm_rn` FROM %s AS `_bm_t` WHERE %s",
		strings.Join(pk, ", "), prio.String(), q(catalog.ColRevision), q(t.Name), strings.Join(filter, " OR "))
	return fmt.Sprintf("SELECT %s%s FROM (%s) AS `_bm_v` WHERE `_bm_v`.`_bm_rn` = 1 AND `_bm_v`.%s = 0",
		strings.Join(v.cols("`_bm_v`"), ", "), v.metaCols("`_bm_v`"), inner, q(catalog.ColDeleted))
}

// pointSQL: for a fully specified key, take the newest eligible version at
// each level with an index dive (ORDER BY revision DESC LIMIT 1), then the
// nearest level. Cost is O(depth * log n) regardless of history length.
func (v *View) pointSQL() string {
	t := v.Table
	var parts []string
	for i, l := range v.Chain {
		var conds []string
		conds = append(conds, fmt.Sprintf("`_bm_t`.%s = %d", q(catalog.ColBranch), l.Branch))
		for k, p := range t.PK {
			conds = append(conds, fmt.Sprintf("`_bm_t`.%s = %s", q(p), v.Point[k]))
		}
		if l.Bound != catalog.Unbounded {
			conds = append(conds, revBound("`_bm_t`", l))
		}
		parts = append(parts, fmt.Sprintf("(SELECT %s, `_bm_t`.%s, `_bm_t`.%s AS `_bm_branch`, `_bm_t`.%s AS `_bm_rev`, %d AS `_bm_lvl` FROM %s AS `_bm_t` WHERE %s ORDER BY %s LIMIT 1)",
			strings.Join(v.cols("`_bm_t`"), ", "), q(catalog.ColDeleted), q(catalog.ColBranch), q(catalog.ColRevision), i, q(t.Name), strings.Join(conds, " AND "), v.indexOrder("`_bm_t`")))
	}
	union := strings.Join(parts, " UNION ALL ") + " ORDER BY `_bm_lvl` LIMIT 1"
	meta := ""
	if v.Meta {
		meta = ", `_bm_p`.`_bm_branch`, `_bm_p`.`_bm_rev`"
	}
	return fmt.Sprintf("SELECT %s%s FROM (%s) AS `_bm_p` WHERE `_bm_p`.%s = 0", strings.Join(v.cols("`_bm_p`"), ", "), meta, union, q(catalog.ColDeleted))
}
