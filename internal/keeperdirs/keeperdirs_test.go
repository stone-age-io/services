package keeperdirs

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stone-age-io/kit/credskeeper"
)

// The platform demo's history service started with NATS_CREDS in a directory
// nobody had made, and its keeper retried for ever without connecting.
func TestMakeCreatesBothDirectoriesPrivate(t *testing.T) {
	root := t.TempDir()
	cfg := credskeeper.Config{
		CredsFile:   filepath.Join(root, "creds", "history.creds"),
		SessionFile: filepath.Join(root, "session", "platform-session.json"),
	}
	if err := Make(cfg); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{filepath.Join(root, "creds"), filepath.Join(root, "session")} {
		fi, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("%s was not made: %v", dir, err)
		}
		// Windows has no Unix mode bits to check.
		if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o700 {
			t.Errorf("%s is %v, want 0700: it holds the Thing's credential and session", dir, fi.Mode().Perm())
		}
	}
}

// A directory that exists, such as a mounted volume, keeps its mode.
func TestMakeLeavesAnExistingDirectoryAlone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no Unix mode bits")
	}
	dir := filepath.Join(t.TempDir(), "creds")
	if err := os.Mkdir(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := Make(credskeeper.Config{CredsFile: filepath.Join(dir, "x.creds")}); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(dir)
	if fi.Mode().Perm() != 0o750 {
		t.Errorf("mode changed to %v", fi.Mode().Perm())
	}
}

// No session file named: the kit puts it beside the creds file.
func TestMakeWithOnlyACredsFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b")
	if err := Make(credskeeper.Config{CredsFile: filepath.Join(dir, "x.creds")}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("%s was not made: %v", dir, err)
	}
}
