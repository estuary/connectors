package main

import (
	"errors"
	"fmt"
	"html"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

// What the connector says is read by people who run pipelines and have not
// read this code. Its latest status is the task's status line in the
// dashboard, and every log line shows in the task's logs. So each one says
// what happened, to which prefix, table or account, and what to change if
// there is something to change, in words that need none of this package's
// vocabulary. A log line carries its cause in its text: the dashboard shows
// the message first and the fields only on request.

// tables counts tables for a sentence.
func tables(n int) string {
	if n == 1 {
		return "1 table"
	}
	return fmt.Sprintf("%d tables", n)
}

// polls counts polls for a sentence.
func polls(n int) string {
	if n == 1 {
		return "poll"
	}
	return fmt.Sprintf("%d polls", n)
}

// again says how long a failure has been going on, if it is more than once.
func again(n int) string {
	if n < 2 {
		return ""
	}
	return fmt.Sprintf(" It has failed on %d polls in a row.", n)
}

// span writes a wait the way it is said.
func span(d time.Duration) string {
	switch {
	case d >= time.Hour && d%time.Hour == 0:
		if d == time.Hour {
			return "an hour"
		}
		return fmt.Sprintf("%d hours", d/time.Hour)
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return d.String()
}

// listed joins names for a sentence, giving the first few and counting the
// rest.
func listed(names []string) string {
	const shown = 3
	quoted := make([]string, 0, shown)
	for _, n := range names[:min(shown, len(names))] {
		quoted = append(quoted, "`"+n+"`")
	}
	switch more := len(names) - len(quoted); {
	case more > 0:
		return fmt.Sprintf("%s and %d more", strings.Join(quoted, ", "), more)
	case len(quoted) > 1:
		return strings.Join(quoted[:len(quoted)-1], ", ") + " and " + quoted[len(quoted)-1]
	}
	return strings.Join(quoted, "")
}

// inline writes an error for the middle of a sentence: on one line, and
// without a full stop of its own.
func inline(err error) string {
	return strings.TrimRight(strings.Join(strings.Fields(err.Error()), " "), ".")
}

// short is a cause cut to fit a status line.
func short(err error) string {
	const limit = 500
	text := inline(err)
	if runes := []rune(text); len(runes) > limit {
		text = string(runes[:limit]) + "…"
	}
	return text
}

// label names a dataset that is one end of a lineage edge.
func label(d datasetID) string {
	return fmt.Sprintf("%s (%s)", d.Name, d.Namespace)
}

// under names the configured prefixes.
func (e *engine) under() string {
	names := make([]string, len(e.scopes))
	for i, sc := range e.scopes {
		names[i] = sc.prefix
	}
	return "under " + listed(names)
}

// starting is the task's status until its first poll has finished.
func (e *engine) starting() string {
	if len(e.scopes) == 0 {
		return fmt.Sprintf("Starting: reading the lineage this task has published to %s.", e.dest.describe())
	}
	return fmt.Sprintf("Starting: reading the catalog %s and the lineage this task has published to %s.", e.under(), e.dest.describe())
}

// name is the target's table as the destination shows it, which is how every
// status and log line spells it.
func (t *target) name() string { return t.shown }

// summarize is the task's status after a reconcile: what is published, what
// is not and why, and what to do about it.
func (e *engine) summarize(p *pass, work []*target) string {
	var retrying, skipped []string
	var first error
	var waiting, removals int
	for _, t := range work {
		switch {
		case t.ev == nil && t.cause != nil && !t.parked:
			removals++
		case t.ev == nil:
		case t.cause != nil && t.parked:
			skipped = append(skipped, t.name())
		case t.cause != nil:
			if retrying = append(retrying, t.name()); first == nil {
				first = t.cause
			}
		case t.skipped:
			waiting++
		}
	}
	dest := e.dest.describe()
	published := p.asserted - len(retrying) - len(skipped) - waiting

	var out []string
	switch {
	case len(e.scopes) == 0:
		return "No catalog prefixes are configured, so this task publishes no lineage. Add a prefix to its endpoint config to publish the lineage of the tables materialized under it."
	case p.asserted == 0:
		out = append(out, "Publishing nothing.")
	case published == p.asserted:
		out = append(out, fmt.Sprintf("Lineage for %s %s is published to %s.", tables(p.asserted), e.under(), dest))
	default:
		out = append(out, fmt.Sprintf("Lineage for %d of %s %s is published to %s.", published, tables(p.asserted), e.under(), dest))
	}
	if waiting > 0 {
		out = append(out, fmt.Sprintf("%s did not fit in this poll's time and will be published on the next.", tables(waiting)))
	}
	if len(retrying) == 1 {
		out = append(out, fmt.Sprintf("Table %s could not be published and will be retried on the next poll: %s.", listed(retrying), short(first)))
	} else if len(retrying) > 1 {
		out = append(out, fmt.Sprintf("%s could not be published and will be retried on the next poll: %s. The first failed with: %s.",
			tables(len(retrying)), listed(retrying), short(first)))
	}
	if len(skipped) > 0 {
		out = append(out, fmt.Sprintf("Skipped %s whose binding is disabled and which %s cannot find: %s.", tables(len(skipped)), dest, listed(skipped)))
	}
	if removals > 0 {
		out = append(out, fmt.Sprintf("Lineage for %s no longer in your catalog could not be removed and will be retried on the next poll.", tables(removals)))
	}

	// Why less is published than the reader may expect: a prefix with nothing
	// under it, or tables the destination does not take as its own.
	notes := slices.DeleteFunc(slices.Collect(maps.Values(e.advisory)), func(n string) bool { return n == "" })
	sort.Strings(notes)
	if e.note != "" {
		notes = append(notes, e.note)
	}
	out = append(out, notes...)
	if p.kept > 0 {
		out = append(out, fmt.Sprintf("Lineage already published for %s was left untouched.", tables(p.kept)))
	}
	return strings.Join(out, " ")
}

var (
	htmlTitle = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
	htmlTag   = regexp.MustCompile(`(?s)<[^>]*>?`)
)

// plainSnippet reduces an answer that is not Snowflake's JSON to something
// short enough to put in an error. A wrong host answers with a page of HTML,
// of which the title says all there is to say.
func plainSnippet(body string) string {
	if title := htmlTitle.FindStringSubmatch(body); title != nil {
		body = title[1]
	}
	text := strings.Join(strings.Fields(html.UnescapeString(htmlTag.ReplaceAllString(body, " "))), " ")
	if runes := []rune(text); len(runes) > 200 {
		text = string(runes[:200]) + "…"
	}
	return text
}

// snowflakeMaxResult bounds one page of a statement's result.
const snowflakeMaxResult = 64 * 1024 * 1024

// withoutURL drops the URL a failed request's error carries. The message
// around it names the host, which is all of the URL that is the reader's to
// act on.
func withoutURL(err error) error {
	var failed *url.Error
	if errors.As(err, &failed) {
		return failed.Err
	}
	return err
}
