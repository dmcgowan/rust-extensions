//go:build darwin || freebsd || linux || netbsd

/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package library

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
)

func TestTrusted(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := trusted(dir); err != nil {
		t.Errorf("trusted(%s, 0755) = %v, want nil", dir, err)
	}
	for _, mode := range []os.FileMode{0o775, 0o757, 0o777} {
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
		if err := trusted(dir); !errors.Is(err, errdefs.ErrPermissionDenied) {
			t.Errorf("trusted(%s, %v) = %v, want permission denied", dir, mode, err)
		}
	}
	if os.Geteuid() != 0 {
		// A file another user owns, when there is one.
		if err := trusted("/"); err != nil {
			t.Errorf("trusted(/) = %v, want nil: root owns it", err)
		}
	}
}

func TestDiscoverSkips(t *testing.T) {
	logger := logrus.New()
	hook := test.NewLocal(logger)
	ctx := log.WithLogger(context.Background(), logrus.NewEntry(logger))
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, mode os.FileMode) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("not a library"), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(filepath.Join(dir, name), mode); err != nil {
			t.Fatal(err)
		}
	}
	write("other.so", 0o644)
	write("libcontainerd_bogus"+Pattern()[len("libcontainerd_*"):], 0o644)
	write("libcontainerd_writable"+Pattern()[len("libcontainerd_*"):], 0o666)
	if err := Discover(ctx, dir, nil); err != nil {
		t.Fatalf("Discover() = %v", err)
	}
	skipped := map[string]bool{}
	for _, e := range hook.AllEntries() {
		if e.Message == "skipping plugin library" {
			skipped[filepath.Base(e.Data["library"].(string))] = true
		}
	}
	if len(skipped) != 2 || skipped["other.so"] {
		t.Errorf("Discover() skipped %v, want the two libcontainerd_ files", skipped)
	}

	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	if err := Discover(ctx, dir, nil); !errors.Is(err, errdefs.ErrPermissionDenied) {
		t.Errorf("Discover() of a directory others can write = %v, want permission denied", err)
	}
}
