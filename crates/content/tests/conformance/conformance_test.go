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

// Package conformance runs containerd's content store test suite against
// containerd-content, through containerd's content proxy.
//
// CONTENT_PLUGIN names the binary. It is started for every test case as
// `<binary> --address <socket> --state <dir>`.
package conformance

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/content/testsuite"
	"github.com/containerd/containerd/v2/core/metadata"
	"github.com/containerd/containerd/v2/defaults"
	"github.com/containerd/containerd/v2/pkg/labels"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// plugin starts the store for one test case, with its state under root, and
// returns containerd's proxy store for it, reading blobs directly when
// localBlobs is set. The returned function stops it.
type plugin func(root string, localBlobs bool) (content.Store, func(), error)

// server starts a store serving GRPC on a socket.
type server func(root string) (address string, blobs string, stop func(), err error)

// start runs CONTENT_PLUGIN with its state under root and serves the root
// endpoint.
func start(root string) (string, string, func(), error) {
	state := filepath.Join(root, "state")
	address := filepath.Join(root, "content.sock")
	cmd := exec.Command(os.Getenv("CONTENT_PLUGIN"), "--address", address, "--state", state)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return "", "", nil, err
	}
	stop := func() {
		cmd.Process.Kill()
		cmd.Wait()
	}
	if err := waitForSocket(address); err != nil {
		stop()
		return "", "", nil, err
	}
	return address, filepath.Join(state, "root", "blobs"), stop, nil
}

func waitForSocket(address string) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(address); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s was not created", address)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// overGRPC connects containerd's proxy to a server over GRPC.
func overGRPC(start server) plugin {
	return func(root string, localBlobs bool) (content.Store, func(), error) {
		return connect(start, root, localBlobs)
	}
}

func connect(start server, root string, localBlobs bool) (content.Store, func(), error) {
	address, blobs, stop, err := start(root)
	if err != nil {
		return nil, nil, err
	}
	conn, err := grpc.NewClient("unix://"+address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(defaults.DefaultMaxRecvMsgSize),
			grpc.MaxCallSendMsgSize(defaults.DefaultMaxSendMsgSize),
		))
	if err != nil {
		stop()
		return nil, nil, err
	}
	if !localBlobs {
		blobs = ""
	}
	return newProxy(conn, blobs), func() {
		conn.Close()
		stop()
	}, nil
}

func proxyStore(p plugin, localBlobs bool) testsuite.StoreInitFn {
	return func(ctx context.Context, root string) (context.Context, content.Store, func() error, error) {
		cs, stop, err := p(root, localBlobs)
		if err != nil {
			return nil, nil, nil, err
		}
		return ctx, cs, func() error { stop(); return nil }, nil
	}
}

// metadataStore puts containerd's metadata store in front of the plugin, as
// containerd does when the plugin replaces the built-in content store.
func metadataStore(p plugin, localBlobs bool, opts ...metadata.DBOpt) testsuite.StoreInitFn {
	return func(ctx context.Context, root string) (context.Context, content.Store, func() error, error) {
		cs, stop, err := p(root, localBlobs)
		if err != nil {
			return nil, nil, nil, err
		}
		db, err := bolt.Open(filepath.Join(root, "metadata.db"), 0o660, nil)
		if err != nil {
			stop()
			return nil, nil, nil, err
		}
		var count atomic.Uint64
		name := testsuite.Name(ctx)
		ctx = testsuite.SetContextWrapper(ctx, func(ctx context.Context, sharedNS bool) (context.Context, func(context.Context) error, error) {
			ctx2 := namespaces.WithNamespace(ctx, fmt.Sprintf("%s-n%d", name, count.Add(1)))
			if sharedNS {
				if err := db.Update(func(tx *bolt.Tx) error {
					ns, err := namespaces.NamespaceRequired(ctx2)
					if err != nil {
						return err
					}
					return metadata.NewNamespaceStore(tx).SetLabel(ctx2, ns, labels.LabelSharedNamespace, "true")
				}); err != nil {
					return nil, nil, err
				}
			}
			return ctx2, func(context.Context) error { return nil }, nil
		})
		return ctx, metadata.NewDB(db, cs, nil, opts...).ContentStore(), func() error {
			db.Close()
			stop()
			return nil
		}, nil
	}
}

func requirePlugin(t *testing.T) {
	t.Helper()
	if os.Getenv("CONTENT_PLUGIN") == "" {
		t.Skip("CONTENT_PLUGIN is not set")
	}
}

// suites runs every suite against the plugin p, directly and behind
// containerd's metadata store.
func suites(t *testing.T, p plugin) {
	for _, local := range localBlobsVariants {
		t.Run(fmt.Sprintf("LocalBlobs=%v", local), func(t *testing.T) {
			t.Run("Proxy", func(t *testing.T) {
				testsuite.ContentSuite(t, "proxy", proxyStore(p, local))
			})
			t.Run("Metadata", func(t *testing.T) {
				testsuite.ContentSuite(t, "metadata", metadataStore(p, local))
				testsuite.ContentCrossNSSharedSuite(t, "metadata", metadataStore(p, local))
				testsuite.ContentCrossNSIsolatedSuite(t, "metadata", metadataStore(p, local, metadata.WithPolicyIsolated))
				testsuite.ContentSharedNSIsolatedSuite(t, "metadata", metadataStore(p, local, metadata.WithPolicyIsolated))
			})
		})
	}
}

func TestRootEndpoint(t *testing.T) {
	requirePlugin(t)
	suites(t, overGRPC(start))
}

// startChild serves the root endpoint and creates a child of it through the
// Admin API, returning the child.
func startChild(root string) (string, string, func(), error) {
	rootAddress, _, stop, err := start(root)
	if err != nil {
		return "", "", nil, err
	}
	address := filepath.Join(root, "child.sock")
	if err := createEndpoint(rootAddress, "child", address); err != nil {
		stop()
		return "", "", nil, err
	}
	return address, filepath.Join(root, "state", "root", "endpoints", "child", "blobs"), stop, nil
}

func TestChildEndpoint(t *testing.T) {
	requirePlugin(t)
	suites(t, overGRPC(startChild))
}

// rawCodec passes encoded messages through, so the harness needs no
// generated bindings for the Admin API.
type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) { return *v.(*[]byte), nil }

func (rawCodec) Unmarshal(data []byte, v any) error {
	*v.(*[]byte) = append([]byte(nil), data...)
	return nil
}

func (rawCodec) Name() string { return "proto" }

// field encodes a length-delimited protobuf field.
func field(num int, value string) []byte {
	out := []byte{byte(num<<3 | 2)}
	n := len(value)
	for n >= 0x80 {
		out = append(out, byte(n)|0x80)
		n >>= 7
	}
	out = append(out, byte(n))
	return append(out, value...)
}

// createEndpoint calls Admin.CreateEndpoint{path, address} on the root
// endpoint.
func createEndpoint(rootAddress, path, address string) error {
	conn, err := grpc.NewClient("unix://"+rootAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	req := append(field(1, path), field(4, address)...)
	var resp []byte
	return conn.Invoke(context.Background(), "/containerd.contentstore.admin.v1.Admin/CreateEndpoint", &req, &resp, grpc.ForceCodec(rawCodec{}))
}
