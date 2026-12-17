// Package config reads a binary's settings from command-line flags and
// environment variables, the same way for every service in the pipeline.
package config

import (
	"errors"
	"flag"
	"fmt"
	"strings"
)

// Load fills in the flags of fs from args and the environment.
//
// Every flag can also be set with an environment variable named prefix plus
// the flag's name in capitals with underscores. For example, with the prefix
// "COLLECTOR_" the flag -database-url is also COLLECTOR_DATABASE_URL. Use the
// environment for secrets, which would otherwise show in the process list. A
// flag overrides the variable, because the environment is applied first.
//
// An invalid value in the environment is reported with the variable's name.
func Load(fs *flag.FlagSet, prefix string, args []string, getenv func(string) string) error {
	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		name := prefix + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v := getenv(name); v != "" {
			if err := fs.Set(f.Name, v); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s: %w", name, err))
			}
		}
	})
	if envErr != nil {
		return envErr
	}
	return fs.Parse(args)
}
