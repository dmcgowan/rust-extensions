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

package clients

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	bolt "go.etcd.io/bbolt"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/content/testsuite"
	"github.com/containerd/containerd/v2/core/metadata"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/plugins"

	"github.com/containerd/rust-extensions/crates/content/containerd/library"
)

// contentLibrary is the library CONTENT_LIBRARY names, the content store's.
func contentLibrary(t testing.TB) *library.Library {
	t.Helper()
	path := os.Getenv("CONTENT_LIBRARY")
	if path == "" {
		t.Skip("CONTENT_LIBRARY is not set")
	}
	l, err := library.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// openStore initializes a content plugin with its store in root, and
// returns the content store containerd uses for it.
func openStore(t testing.TB, root string) (content.Store, *library.Plugin) {
	t.Helper()
	p, err := contentLibrary(t).Init(plugins.ContentPlugin, map[string]any{"root": root, "worker_threads": 2})
	if err != nil {
		t.Fatal(err)
	}
	cs, err := NewContentStore(p)
	if err != nil {
		p.Close()
		t.Fatal(err)
	}
	return cs, p
}

func closeStore(t testing.TB, cs content.Store) {
	t.Helper()
	if err := cs.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}
}

// TestContentSuite runs containerd's content test suite against the store
// behind containerd's metadata store, as containerd uses it.
func TestContentSuite(t *testing.T) {
	testsuite.ContentSuite(t, "shared", func(ctx context.Context, root string) (context.Context, content.Store, func() error, error) {
		cs, _ := openStore(t, filepath.Join(root, "store"))
		db, err := bolt.Open(filepath.Join(root, "metadata.db"), 0o660, nil)
		if err != nil {
			cs.(io.Closer).Close()
			return ctx, nil, nil, err
		}
		var n atomic.Uint64
		name := testsuite.Name(ctx)
		ctx = testsuite.SetContextWrapper(ctx, func(ctx context.Context, _ bool) (context.Context, func(context.Context) error, error) {
			ctx = namespaces.WithNamespace(ctx, fmt.Sprintf("%s-n%d", name, n.Add(1)))
			return ctx, func(context.Context) error { return nil }, nil
		})
		return ctx, metadata.NewDB(db, cs, nil).ContentStore(), func() error {
			db.Close()
			return cs.(io.Closer).Close()
		}, nil
	})
}

// TestDiscover registers the content store from a library in a directory,
// as containerd does, and initializes it through its registration: the
// store goes in the plugin's root directory.
func TestDiscover(t *testing.T) {
	contentLibrary(t)
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(os.Getenv("CONTENT_LIBRARY"))
	if err != nil {
		t.Fatal(err)
	}
	name := strings.Replace(library.Pattern(), "*", "content", 1)
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := library.Discover(ctx, dir, Default); err != nil {
		t.Fatal(err)
	}
	var r *plugin.Registration
	for _, g := range registry.Graph(func(*plugin.Registration) bool { return false }) {
		if g.URI() == "io.containerd.content.v1.shared" {
			r = &g
		}
	}
	if r == nil {
		t.Fatal("io.containerd.content.v1.shared is not registered")
	}

	root := filepath.Join(t.TempDir(), r.URI())
	ic := plugin.NewContext(ctx, plugin.NewPluginSet(), map[string]string{
		plugins.PropertyRootDir:  root,
		plugins.PropertyStateDir: filepath.Join(t.TempDir(), r.URI()),
	})
	ic.Config = &library.Config{"worker_threads": 2}
	p := r.Init(ic)
	instance, err := p.Instance()
	if err != nil {
		t.Fatal(err)
	}
	cs, ok := instance.(content.Store)
	if !ok {
		t.Fatalf("the plugin is a %T, want a content.Store", instance)
	}
	defer closeStore(t, cs)

	blobs := filepath.Join(root, "root", "blobs")
	if got := p.Meta.Exports["blobs"]; got != blobs {
		t.Errorf("exported blobs = %q, want %q", got, blobs)
	}
	data = []byte("through the plugin")
	desc := ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
	if err := content.WriteBlob(ctx, cs, "ref", bytes.NewReader(data), desc); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(blobs, "sha256", desc.Digest.Encoded())); err != nil {
		t.Errorf("the blob in the exported blobs directory: %v", err)
	}
}

func TestReadsBlobsDirectly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cs, p := openStore(t, root)
	data := []byte("read from the blobs directory")
	desc := ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
	if err := content.WriteBlob(ctx, cs, "ref", bytes.NewReader(data), desc); err != nil {
		t.Fatal(err)
	}
	blobs := p.Exports["blobs"]
	if want := filepath.Join(root, "root", "blobs"); blobs != want {
		t.Fatalf("exported blobs = %q, want %q", blobs, want)
	}
	onDisk, err := os.ReadFile(filepath.Join(blobs, "sha256", desc.Digest.Encoded()))
	if err != nil || !bytes.Equal(onDisk, data) {
		t.Fatalf("blob on disk %q, %v", onDisk, err)
	}
	got, err := content.ReadBlob(ctx, cs, desc)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read %q, %v", got, err)
	}
	closeStore(t, cs)

	// The store opens again after a clean close, with its content.
	cs, _ = openStore(t, root)
	defer closeStore(t, cs)
	if _, err := cs.Info(ctx, desc.Digest); err != nil {
		t.Fatal(err)
	}
}

// TestGarbageCollectionReleasesContent checks that containerd's garbage
// collection reaches the store's Cleanup: content it collects is gone from
// disk when the collection returns.
func TestGarbageCollectionReleasesContent(t *testing.T) {
	root := t.TempDir()
	cs, _ := openStore(t, root)
	defer closeStore(t, cs)
	if _, ok := cs.(*store).Store.(interface{ Cleanup(context.Context) error }); !ok {
		t.Skip("containerd's content proxy does not have Cleanup")
	}
	db, err := bolt.Open(filepath.Join(t.TempDir(), "metadata.db"), 0o660, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := namespaces.WithNamespace(context.Background(), "gc")
	mdb := metadata.NewDB(db, cs, nil)
	if err := mdb.Init(ctx); err != nil {
		t.Fatal(err)
	}

	// Nothing refers to the content, so the collection removes it.
	data := []byte("collected")
	desc := ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
	if err := content.WriteBlob(ctx, mdb.ContentStore(), "ref", bytes.NewReader(data), desc); err != nil {
		t.Fatal(err)
	}
	stored := filepath.Join(root, "blobs", "sha256", desc.Digest.Encoded())
	if _, err := os.Stat(stored); err != nil {
		t.Fatalf("%s after its commit: %v", desc.Digest, err)
	}
	if _, err := mdb.GarbageCollect(ctx); err != nil {
		t.Fatalf("GarbageCollect() = %v", err)
	}
	if _, err := os.Stat(stored); !os.IsNotExist(err) {
		t.Errorf("%s after GarbageCollect: %v, want it removed", desc.Digest, err)
	}
}

func TestInitFailures(t *testing.T) {
	root := t.TempDir()
	cs, _ := openStore(t, root)
	defer closeStore(t, cs)
	l := contentLibrary(t)
	// One process per store.
	if _, err := l.Init(plugins.ContentPlugin, map[string]any{"root": root}); !errdefs.IsUnavailable(err) {
		t.Errorf("Init() of a store which is open = %v, want unavailable", err)
	}
	if _, err := l.Init(plugins.ContentPlugin, map[string]any{"root": t.TempDir(), "unknown": true}); !errdefs.IsInvalidArgument(err) {
		t.Errorf("Init() with an unknown option = %v, want invalid argument", err)
	}
}
