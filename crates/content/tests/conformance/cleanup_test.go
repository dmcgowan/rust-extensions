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

package conformance

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	bolt "go.etcd.io/bbolt"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/metadata"
	"github.com/containerd/containerd/v2/pkg/namespaces"
)

// cleaner is containerd's content.Cleaner, which only a containerd with
// Cleanup in its content service has.
type cleaner interface {
	Cleanup(ctx context.Context) error
}

// proxyCleaner returns the Cleanup of containerd's content proxy behind cs,
// and skips the test when this containerd's proxy does not have one.
func proxyCleaner(t *testing.T, cs content.Store) cleaner {
	t.Helper()
	if s, ok := cs.(ttrpcStore); ok {
		cs = s.Store
	}
	c, ok := cs.(cleaner)
	if !ok {
		t.Skip("containerd's content proxy does not have Cleanup")
	}
	return c
}

func blob(text string) ([]byte, ocispec.Descriptor) {
	data := []byte(text)
	return data, ocispec.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
}

// storedBlob is the path of a blob in the store under root, which is there
// until the blob's resources are released.
func storedBlob(root string, dgst digest.Digest) string {
	return filepath.Join(root, "state", "blobs", dgst.Algorithm().String(), dgst.Encoded())
}

func isStored(t *testing.T, path string) bool {
	t.Helper()
	_, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return err == nil
}

// cleanupSuite checks the contract of Cleanup in containerd's content
// service against the plugin p, through containerd's content proxy.
func cleanupSuite(t *testing.T, p plugin) {
	// Deleted content is gone from the store at once, and from disk when
	// Cleanup returns.
	t.Run("Releases", func(t *testing.T) {
		root := t.TempDir()
		cs, stop, err := p(root, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		c := proxyCleaner(t, cs)
		ctx := context.Background()

		data, desc := blob("released by cleanup")
		if err := content.WriteBlob(ctx, cs, "released", bytes.NewReader(data), desc); err != nil {
			t.Fatal(err)
		}
		path := storedBlob(root, desc.Digest)
		if !isStored(t, path) {
			t.Fatalf("%s is not stored after its commit", desc.Digest)
		}
		if err := cs.Delete(ctx, desc.Digest); err != nil {
			t.Fatalf("Delete(%s) = %v", desc.Digest, err)
		}
		if _, err := cs.Info(ctx, desc.Digest); !errdefs.IsNotFound(err) {
			t.Errorf("Info(%s) after Delete = %v, want not found", desc.Digest, err)
		}
		if err := c.Cleanup(ctx); err != nil {
			t.Fatalf("Cleanup() = %v", err)
		}
		if isStored(t, path) {
			t.Errorf("%s is still stored after Cleanup", desc.Digest)
		}
	})

	// Deleted content written again before Cleanup is new content: neither
	// Writer nor Commit reports it as existing, and Cleanup keeps it.
	t.Run("WrittenAgain", func(t *testing.T) {
		root := t.TempDir()
		cs, stop, err := p(root, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		c := proxyCleaner(t, cs)
		ctx := context.Background()

		data, desc := blob("written again")
		if err := content.WriteBlob(ctx, cs, "first", bytes.NewReader(data), desc); err != nil {
			t.Fatal(err)
		}
		if err := cs.Delete(ctx, desc.Digest); err != nil {
			t.Fatalf("Delete(%s) = %v", desc.Digest, err)
		}
		w, err := cs.Writer(ctx, content.WithRef("again"), content.WithDescriptor(desc))
		if err != nil {
			t.Fatalf("Writer(%s) after Delete = %v", desc.Digest, err)
		}
		defer w.Close()
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Commit(ctx, desc.Size, desc.Digest); err != nil {
			t.Fatalf("Commit(%s) after Delete = %v", desc.Digest, err)
		}
		if err := c.Cleanup(ctx); err != nil {
			t.Fatalf("Cleanup() = %v", err)
		}
		if _, err := cs.Info(ctx, desc.Digest); err != nil {
			t.Errorf("Info(%s) after Cleanup = %v", desc.Digest, err)
		}
		if !isStored(t, storedBlob(root, desc.Digest)) {
			t.Errorf("%s is not stored after Cleanup", desc.Digest)
		}
	})

	// containerd's garbage collection calls Cleanup, so unreferenced
	// content is gone from disk when a collection returns.
	t.Run("GarbageCollection", func(t *testing.T) {
		root := t.TempDir()
		cs, stop, err := p(root, false)
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		proxyCleaner(t, cs)
		db, err := bolt.Open(filepath.Join(root, "metadata.db"), 0o660, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := namespaces.WithNamespace(context.Background(), "cleanup")
		mdb := metadata.NewDB(db, cs, nil)
		if err := mdb.Init(ctx); err != nil {
			t.Fatal(err)
		}

		// Nothing refers to the content, so the collection removes it.
		data, desc := blob("collected")
		if err := content.WriteBlob(ctx, mdb.ContentStore(), "collected", bytes.NewReader(data), desc); err != nil {
			t.Fatal(err)
		}
		path := storedBlob(root, desc.Digest)
		if !isStored(t, path) {
			t.Fatalf("%s is not stored after its commit", desc.Digest)
		}
		if _, err := mdb.GarbageCollect(ctx); err != nil {
			t.Fatalf("GarbageCollect() = %v", err)
		}
		if isStored(t, path) {
			t.Errorf("%s is still stored after GarbageCollect", desc.Digest)
		}
	})
}

func TestCleanup(t *testing.T) {
	requirePlugin(t)
	cleanupSuite(t, overGRPC(start))
}

func TestLibraryCleanup(t *testing.T) {
	requireLibrary(t)
	cleanupSuite(t, inLibrary(""))
}
