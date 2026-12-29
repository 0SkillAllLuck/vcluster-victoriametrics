package main

import (
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	mq "github.com/VictoriaMetrics/metricsql"
)

// VictoriaMetrics rejects longer queries unless -search.maxQueryLen is raised.
const maxQueryLen = 16 << 10

var errQueryTooLarge = errors.New("metrics query too large after pod name translation")

type podIdentity struct {
	Host, Namespace, Pod string
}

type podIndex []podIdentity

// Match the virtual selectors against the syncer's actual mappings. Long
// Kubernetes names may be hashed and "-x-" is legal in both names.
func (pods podIndex) selectPods(filters []mq.LabelFilter) (podIndex, error) {
	selected := pods
	for _, f := range filters {
		if f.Label != "pod" && f.Label != "namespace" {
			continue
		}
		var re *regexp.Regexp
		if f.IsRegexp {
			var err error
			re, err = regexp.Compile("^(?:" + f.Value + ")$")
			if err != nil {
				return nil, err
			}
		}
		var matches podIndex
		for _, p := range selected {
			value := p.Pod
			if f.Label == "namespace" {
				value = p.Namespace
			}
			match := value == f.Value
			if re != nil {
				match = re.MatchString(value)
			}
			if match != f.IsNegative {
				matches = append(matches, p)
			}
		}
		selected = matches
	}
	return selected, nil
}

func (pods podIndex) selector(m *mq.MetricExpr) (podIndex, error) {
	var selected podIndex
	for i, filters := range m.LabelFilterss {
		matches, err := pods.selectPods(filters)
		if err != nil {
			return nil, err
		}
		selected = append(selected, matches...)
		names := make([]string, 0, len(matches))
		for _, p := range matches {
			names = append(names, regexp.QuoteMeta(p.Host))
		}
		pattern := strings.Join(names, "|")
		if len(names) == 0 {
			pattern = "a^" // Never match, including absent labels.
		}
		keep := slices.DeleteFunc(filters, func(f mq.LabelFilter) bool { return f.Label == "namespace" || f.Label == "pod" })
		m.LabelFilterss[i] = append(keep, mq.LabelFilter{Label: "pod", IsRegexp: true, Value: pattern})
	}
	return selected, nil
}

func labelFunc(fn string, input mq.Expr, args ...string) mq.Expr {
	f := &mq.FuncExpr{Name: fn, Args: []mq.Expr{input}}
	for _, s := range args {
		f.Args = append(f.Args, &mq.StringExpr{S: s})
	}
	return f
}

// rewriter collects WITH definitions so that a pod list used by several
// selectors is only sent once.
type rewriter struct {
	pods   podIndex
	inline bool // Translate names in the query instead of in the response.
	hosts  []string
	names  []string
}

func define(defs *[]string, name, body string) string {
	i := slices.Index(*defs, body)
	if i < 0 {
		i = len(*defs)
		*defs = append(*defs, body)
	}
	return name + strconv.Itoa(i)
}

func (rw *rewriter) translate(input mq.Expr, m *mq.MetricExpr) (mq.Expr, error) {
	matched, err := rw.pods.selector(m)
	if err != nil || len(matched) == 0 {
		return input, err
	}
	for _, filters := range m.LabelFilterss {
		// selector dropped every caller-supplied pod filter and appended its own.
		f := &filters[len(filters)-1]
		f.Value = define(&rw.hosts, "lens_hosts_", f.Value)
	}
	if !rw.inline {
		return input, nil
	}
	// Restore both labels together before grouping or joining. Slash cannot
	// occur in a Kubernetes object name, so the intermediate pair is unambiguous.
	args := []string{"pod"}
	for _, p := range matched {
		args = append(args, p.Host, p.Namespace+"/"+p.Pod)
	}
	pair := labelFunc("label_map", &mq.MetricExpr{LabelFilterss: [][]mq.LabelFilter{{{Label: "__name__", Value: "q"}}}}, args...)
	ns := labelFunc("label_replace", pair, "namespace", "$1", "pod", "([^/]+)/.*")
	body := labelFunc("label_replace", ns, "pod", "$1", "pod", ".*/(.*)")
	name := define(&rw.names, "lens_names_", string(body.AppendString(nil)))
	return &mq.FuncExpr{Name: name, Args: []mq.Expr{input}}, nil
}

func (rw *rewriter) rewrite(e mq.Expr) (mq.Expr, error) {
	var args []mq.Expr
	var err error
	switch x := e.(type) {
	case *mq.MetricExpr:
		return rw.translate(x, x)
	case *mq.AggrFuncExpr:
		args = x.Args
	case *mq.BinaryOpExpr:
		x.Left, err = rw.rewrite(x.Left)
		if err == nil {
			x.Right, err = rw.rewrite(x.Right)
		}
	case *mq.RollupExpr:
		if m, ok := x.Expr.(*mq.MetricExpr); ok {
			return rw.translate(e, m)
		}
		x.Expr, err = rw.rewrite(x.Expr)
	case *mq.FuncExpr:
		// Keep rate(counter[5m]) on the raw samples. Wrapping the counter
		// itself would turn the range selector into a resampled subquery.
		idx, metric := rollupMetric(x)
		if metric != nil {
			for i, a := range x.Args {
				if i == idx {
					continue
				}
				x.Args[i], err = rw.rewrite(a)
				if err != nil {
					return nil, err
				}
			}
			return rw.translate(x, metric)
		}
		args = x.Args
	}
	for i, a := range args {
		args[i], err = rw.rewrite(a)
		if err != nil {
			return nil, err
		}
	}
	return e, err
}

// query returns the upstream query and whether the names in its response
// still have to be translated.
func (pods podIndex) query(q string) (string, bool, error) {
	e, err := mq.Parse(q)
	if err != nil {
		return "", false, err
	}
	rw := rewriter{pods: pods, inline: !pods.deferrable(e)}
	e, err = rw.rewrite(e)
	if err != nil {
		return "", false, err
	}
	out := string(e.AppendString(nil))
	var defs []string
	for i, pattern := range rw.hosts {
		name := "lens_hosts_" + strconv.Itoa(i)
		// Quotes in caller strings are escaped, so this only matches our filters.
		out = strings.ReplaceAll(out, `pod=~"`+name+`"`, "pod=~"+name)
		defs = append(defs, name+"="+strconv.Quote(pattern))
	}
	for i, body := range rw.names {
		defs = append(defs, "lens_names_"+strconv.Itoa(i)+"(q)="+body)
	}
	if len(defs) > 0 {
		out = "WITH (" + strings.Join(defs, ",") + ") " + out
	}
	if len(out) > maxQueryLen {
		return "", false, errQueryTooLarge
	}
	return out, !rw.inline, nil
}

// deferrable reports whether evaluating e on host names and translating the
// response gives the same result as translating first. Host pod names are
// unique within a tenant, so they can stand in for a namespace and pod pair,
// but the host namespace alone says nothing about the virtual one.
func (pods podIndex) deferrable(e mq.Expr) bool {
	names := make(map[string]struct{}, len(pods))
	for _, p := range pods {
		names[p.Pod] = struct{}{}
	}
	unique := len(names) == len(pods)
	ok := true
	mq.VisitAll(e, func(e mq.Expr) {
		switch x := e.(type) {
		case *mq.AggrFuncExpr:
			ok = ok && pairs(x.Modifier, unique)
		case *mq.BinaryOpExpr:
			ok = ok && pairs(x.GroupModifier, unique) && pairs(x.JoinModifier, false) && x.JoinModifierPrefix == nil
		case *mq.FuncExpr:
			ok = ok && !strings.EqualFold(x.Name, "drop_common_labels")
		case *mq.StringExpr:
			// Label functions name the labels they read or write.
			ok = ok && x.S != "pod" && x.S != "namespace"
		}
	})
	return ok
}

// pairs reports whether a modifier keeps or drops namespace and pod together.
// Keeping only pod is equivalent when no two namespaces share a pod name.
func pairs(m mq.ModifierExpr, unique bool) bool {
	pod, ns := slices.Contains(m.Args, "pod"), slices.Contains(m.Args, "namespace")
	if op := strings.ToLower(m.Op); op == "without" || op == "ignoring" {
		pod, ns = !pod, !ns
	}
	return pod == ns || pod && unique
}

func rollupMetric(f *mq.FuncExpr) (int, *mq.MetricExpr) {
	idx := mq.GetRollupArgIdx(f)
	if idx < 0 || idx >= len(f.Args) {
		return -1, nil
	}
	raw := f.Args[idx]
	if roll, ok := raw.(*mq.RollupExpr); ok && !roll.ForSubquery() {
		raw = roll.Expr
	}
	m, _ := raw.(*mq.MetricExpr)
	return idx, m
}
