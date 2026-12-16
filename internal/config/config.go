// Package config loads gateway configuration.
//
// Every setting is settable through both an environment variable and a CLI
// flag, with the precedence CLI flag > environment variable > default
// (CONFIG-1, CONFIG-2, CONFIG-3). Secret settings additionally accept a
// companion "-file" flag and environment variable so that values do not have to
// appear in the process list (CONFIG-4).
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

// Source names where a resolved value came from.
type Source string

// Value sources, in precedence order.
const (
	SourceFlag     Source = "flag"
	SourceFlagFile Source = "flag-file"
	SourceEnv      Source = "env"
	SourceEnvFile  Source = "env-file"
	SourceDefault  Source = "default"
)

// Kind is the flag type of a setting.
type Kind int

// Flag kinds.
const (
	KindString Kind = iota
	KindBool
)

// Setting describes one configuration item.
type Setting struct {
	// Name is the kebab-case flag name, e.g. "wait-max".
	Name string
	// Default is the value used when neither flag nor environment is set.
	Default string
	// Secret marks values that must never be printed.
	Secret bool
	// File marks settings that also accept a "-file" companion option.
	File bool
	// Help is the one-line help text.
	Help string
	// Kind is the flag type; the zero value is a string flag.
	Kind Kind
}

// LookupFunc is an environment lookup function, usually os.LookupEnv.
type LookupFunc func(string) (string, bool)

// Resolver resolves settings from a flag set and the environment.
type Resolver struct {
	prefix   string
	settings []Setting
	values   map[string]*string
	bools    map[string]*bool
	files    map[string]*string
	fs       *flag.FlagSet
	lookup   LookupFunc
}

// NewResolver builds a resolver and registers the flags on fs. prefix is the
// environment prefix without the trailing underscore, e.g. "AIBUS".
func NewResolver(prefix string, fs *flag.FlagSet, settings []Setting, lookup LookupFunc, out io.Writer) *Resolver {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	r := &Resolver{
		prefix:   prefix,
		settings: settings,
		values:   make(map[string]*string, len(settings)),
		bools:    make(map[string]*bool),
		files:    make(map[string]*string),
		fs:       fs,
		lookup:   lookup,
	}
	fs.SetOutput(out)
	for _, s := range settings {
		if s.Kind == KindBool {
			def, _ := ParseBool(s.Default)
			r.bools[s.Name] = fs.Bool(s.Name, def, s.Help)
			continue
		}
		r.values[s.Name] = fs.String(s.Name, s.Default, s.Help)
		if s.File {
			r.files[s.Name] = fs.String(s.Name+"-file", "", "read the "+s.Name+" value from this file")
		}
	}
	return r
}

// EnvName returns the environment variable name of a setting.
func (r *Resolver) EnvName(name string) string {
	return r.prefix + "_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

// FlagSet exposes the underlying flag set.
func (r *Resolver) FlagSet() *flag.FlagSet { return r.fs }

// LookupSetting returns the setting with the given flag name.
func (r *Resolver) LookupSetting(name string) (Setting, bool) {
	for _, s := range r.settings {
		if s.Name == name {
			return s, true
		}
	}
	return Setting{}, false
}

// Resolve returns the effective value of a setting and where it came from.
//
// Order: --flag, --flag-file, ENV, ENV_FILE, default.
func (r *Resolver) Resolve(name string) (string, Source, error) {
	setting, ok := r.LookupSetting(name)
	if !ok {
		return "", "", fmt.Errorf("unknown setting %q", name)
	}
	if r.isSet(name) {
		if b, ok := r.bools[name]; ok {
			return strconv.FormatBool(*b), SourceFlag, nil
		}
		return *r.values[name], SourceFlag, nil
	}
	if fv, ok := r.files[name]; ok && r.isSet(name+"-file") {
		v, err := readSecretFile(*fv)
		if err != nil {
			return "", "", describe(setting, "--"+name+"-file", err)
		}
		return v, SourceFlagFile, nil
	}
	envName := r.EnvName(name)
	if v, ok := r.lookup(envName); ok {
		return v, SourceEnv, nil
	}
	if _, ok := r.files[name]; ok {
		if path, ok := r.lookup(envName + "_FILE"); ok && path != "" {
			v, err := readSecretFile(path)
			if err != nil {
				return "", "", describe(setting, envName+"_FILE", err)
			}
			return v, SourceEnvFile, nil
		}
	}
	if _, ok := r.bools[name]; ok {
		return setting.Default, SourceDefault, nil
	}
	return *r.values[name], SourceDefault, nil
}

func (r *Resolver) isSet(name string) bool {
	set := false
	r.fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			set = true
		}
	})
	return set
}

func describe(_ Setting, where string, err error) error {
	return fmt.Errorf("%s: %v", where, err)
}

func readSecretFile(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("empty file path")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		// The error from os.ReadFile contains the path only; never a value.
		return "", fmt.Errorf("cannot read secret file: %w", err)
	}
	return strings.TrimRight(string(b), "\r\n \t"), nil
}

// String resolves a string setting.
func (r *Resolver) String(name string) (string, Source, error) { return r.Resolve(name) }

// Bool resolves a boolean setting.
func (r *Resolver) Bool(name string) (bool, Source, error) {
	v, src, err := r.Resolve(name)
	if err != nil {
		return false, src, err
	}
	b, perr := ParseBool(v)
	if perr != nil {
		s, _ := r.LookupSetting(name)
		return false, src, invalidValue(s, r, v)
	}
	return b, src, nil
}

// Duration resolves a duration setting. A bare number is read as seconds.
func (r *Resolver) Duration(name string) (time.Duration, Source, error) {
	v, src, err := r.Resolve(name)
	if err != nil {
		return 0, src, err
	}
	d, perr := ParseDuration(v)
	if perr != nil {
		s, _ := r.LookupSetting(name)
		return 0, src, invalidValue(s, r, v)
	}
	return d, src, nil
}

// Int resolves an integer setting.
func (r *Resolver) Int(name string) (int, Source, error) {
	v, src, err := r.Resolve(name)
	if err != nil {
		return 0, src, err
	}
	n, perr := strconv.Atoi(strings.TrimSpace(v))
	if perr != nil {
		s, _ := r.LookupSetting(name)
		return 0, src, invalidValue(s, r, v)
	}
	return n, src, nil
}

// Float resolves a float setting.
func (r *Resolver) Float(name string) (float64, Source, error) {
	v, src, err := r.Resolve(name)
	if err != nil {
		return 0, src, err
	}
	f, perr := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if perr != nil {
		s, _ := r.LookupSetting(name)
		return 0, src, invalidValue(s, r, v)
	}
	return f, src, nil
}

// invalidValue builds an error that names the setting and its options without
// echoing secret values.
func invalidValue(s Setting, r *Resolver, value string) error {
	envName := r.EnvName(s.Name)
	if s.Secret {
		return fmt.Errorf("invalid value for --%s (%s): not a valid value", s.Name, envName)
	}
	return fmt.Errorf("invalid value %q for --%s (%s)", value, s.Name, envName)
}

// ParseBool accepts the usual textual booleans.
func ParseBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "t", "true", "yes", "y", "on":
		return true, nil
	case "0", "f", "false", "no", "n", "off":
		return false, nil
	case "":
		return false, errors.New("empty value")
	default:
		return false, fmt.Errorf("not a boolean")
	}
}

// ParseDuration parses a duration, treating a bare number as seconds.
func ParseDuration(v string) (time.Duration, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, errors.New("empty value")
	}
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		return time.Duration(n * float64(time.Second)), nil
	}
	return time.ParseDuration(v)
}
