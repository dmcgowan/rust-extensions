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

package discover

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"

	"github.com/containerd/rust-extensions/crates/content/containerd/library"
)

// TestRegistersLibrariesWhenImported checks that importing the package
// registers the plugins of the libraries in the directory the environment
// names. The package registers them when the process starts, so the check
// runs in a process of its own.
func TestRegistersLibrariesWhenImported(t *testing.T) {
	if os.Getenv("DISCOVER_CHILD") == "1" {
		for _, r := range registry.Graph(func(*plugin.Registration) bool { return false }) {
			if r.URI() == "io.containerd.content.v1.shared" {
				return
			}
		}
		t.Fatal("io.containerd.content.v1.shared is not registered")
	}
	path := os.Getenv("CONTENT_LIBRARY")
	if path == "" {
		t.Skip("CONTENT_LIBRARY is not set")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, filepath.Join(dir, strings.Replace(library.Pattern(), "*", "content", 1))); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRegistersLibrariesWhenImported$")
	cmd.Env = append(os.Environ(), "DISCOVER_CHILD=1", library.EnvDir+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("discovering %s: %v\n%s", dir, err, out)
	}
}
