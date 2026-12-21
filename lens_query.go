package main

import (
	"errors"
	"regexp"
	"slices"
	"strings"

	mq "github.com/VictoriaMetrics/metricsql"
)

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

// Restore both labels together before grouping or joining. Slash cannot
// occur in a Kubernetes object name, so the intermediate pair is unambiguous.
func (pods podIndex) translate(input mq.Expr, m *mq.MetricExpr) (mq.Expr, error) {
	matched, err := pods.selector(m)
	if err != nil || len(matched) == 0 {
		return input, err
	}
	args := []string{"pod"}
	for _, p := range matched {
		args = append(args, p.Host, p.Namespace+"/"+p.Pod)
	}
	pair := labelFunc("label_map", input, args...)
	ns := labelFunc("label_replace", pair, "namespace", "$1", "pod", "([^/]+)/.*")
	return labelFunc("label_replace", ns, "pod", "$1", "pod", ".*/(.*)"), nil
}

func (pods podIndex) rewrite(e mq.Expr) (mq.Expr, error) {
	var args []mq.Expr
	var err error
	switch x := e.(type) {
	case *mq.MetricExpr:
		return pods.translate(x, x)
	case *mq.AggrFuncExpr:
		args = x.Args
	case *mq.BinaryOpExpr:
		x.Left, err = pods.rewrite(x.Left)
		if err == nil {
			x.Right, err = pods.rewrite(x.Right)
		}
	case *mq.RollupExpr:
		if m, ok := x.Expr.(*mq.MetricExpr); ok {
			return pods.translate(e, m)
		}
		x.Expr, err = pods.rewrite(x.Expr)
	case *mq.FuncExpr:
		// Keep rate(counter[5m]) on the raw samples. Wrapping the counter
		// itself would turn the range selector into a resampled subquery.
		idx, metric := rollupMetric(x)
		if metric != nil {
			for i, a := range x.Args {
				if i == idx {
					continue
				}
				x.Args[i], err = pods.rewrite(a)
				if err != nil {
					return nil, err
				}
			}
			return pods.translate(x, metric)
		}
		args = x.Args
	}
	for i, a := range args {
		args[i], err = pods.rewrite(a)
		if err != nil {
			return nil, err
		}
	}
	return e, err
}

func (pods podIndex) query(q string) (string, error) {
	e, err := mq.Parse(q)
	if err != nil {
		return "", err
	}
	e, err = pods.rewrite(e)
	if err != nil {
		return "", err
	}
	out := e.AppendString(nil)
	if len(out) > 256<<10 {
		return "", errors.New("query too large")
	}
	return string(out), nil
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
