package route

import (
	"fmt"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Pattern matches one string value.
//
//	/re/     regular expression
//	=text    exactly this text
//	a*b?     wildcards; the whole value has to match. Only * and ? are special,
//	         so "[expired]*" means what it looks like.
//	text     exact match in message fields, substring in text, titles and
//	         keywords
//
// Everything except a regular expression ignores case in "contains" fields.
type Pattern struct {
	src string
	re  *regexp.Regexp
	lit string
}

func (p *Pattern) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: a pattern must be a string", n.Line)
	}
	out, err := parsePattern(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*p = out
	return nil
}

func parsePattern(s string) (Pattern, error) {
	p := Pattern{src: s}
	switch {
	case s == "" || s == "=":
		return p, fmt.Errorf("empty pattern")
	case len(s) > 2 && s[0] == '/' && s[len(s)-1] == '/':
		re, err := regexp.Compile(s[1 : len(s)-1])
		if err != nil {
			return p, fmt.Errorf("pattern %q: %w", s, err)
		}
		p.re = re
	case s[0] == '=':
		p.lit = s[1:]
	case strings.ContainsAny(s, "*?"):
		q := regexp.QuoteMeta(s)
		q = strings.ReplaceAll(strings.ReplaceAll(q, `\*`, ".*"), `\?`, ".")
		p.re = regexp.MustCompile("(?s)^(?:" + q + ")$")
	}
	return p, nil
}

// Match compares a message field: a plain pattern has to equal the value.
func (p Pattern) Match(v string) bool {
	switch {
	case p.re != nil:
		return p.re.MatchString(v)
	case p.lit != "":
		return v == p.lit
	}
	return v == p.src
}

// Contains compares free text: a plain pattern may appear anywhere.
func (p Pattern) Contains(v string) bool {
	if p.re != nil || p.lit != "" {
		return p.Match(v)
	}
	return strings.Contains(strings.ToLower(v), strings.ToLower(p.src))
}

// Patterns is a list of alternatives; YAML accepts a single value as well.
type Patterns []Pattern

func (l *Patterns) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.SequenceNode {
		var v []Pattern
		if err := n.Decode(&v); err != nil {
			return err
		}
		if len(v) == 0 {
			return fmt.Errorf("line %d: empty pattern list", n.Line)
		}
		*l = v
		return nil
	}
	var p Pattern
	if err := n.Decode(&p); err != nil {
		return err
	}
	*l = Patterns{p}
	return nil
}

func (l Patterns) match(v string) bool {
	for _, p := range l {
		if p.Match(v) {
			return true
		}
	}
	return false
}

func (l Patterns) contains(v string) bool {
	for _, p := range l {
		if p.Contains(v) {
			return true
		}
	}
	return false
}

// Strings is a list of strings that also accepts a single value.
type Strings []string

func (l *Strings) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*l = Strings{n.Value}
		return nil
	}
	var v []string
	if err := n.Decode(&v); err != nil {
		return err
	}
	*l = v
	return nil
}
