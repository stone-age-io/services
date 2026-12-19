// Package keeperdirs makes the directories a service's own credential keeper
// writes into.
//
// The kit's keeper writes only into a directory that exists, because a
// directory it made could have the wrong owner. That is right for the
// creds-keeper binary, which writes credentials for another program to read.
// A service that keeps its own credentials, such as history or the watchdog,
// is that owner, so it makes the directories itself before it starts the
// keeper, as accessd does. Without them the keeper retries every 30 seconds
// with "no such file or directory" and the service never connects.
package keeperdirs

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/stone-age-io/kit/credskeeper"
)

// Make creates the directories of cfg's creds file and session file, 0700,
// as the user the service runs as. A directory that exists is left as it is.
// The seed file of a device-held key goes beside the creds file, so its
// directory is the creds file's.
func Make(cfg credskeeper.Config) error {
	for _, f := range []string{cfg.CredsFile, cfg.SessionFile} {
		if f == "" {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(f), 0o700); err != nil {
			return fmt.Errorf("make the directory for %s: %w", f, err)
		}
	}
	return nil
}
