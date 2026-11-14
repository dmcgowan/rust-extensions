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
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	contentapi "github.com/containerd/containerd/api/services/content/v1"
	"github.com/containerd/ttrpc"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/content/proxy"
	"github.com/containerd/containerd/v2/defaults"
	"github.com/containerd/containerd/v2/plugins/content/local"
	"github.com/containerd/containerd/v2/plugins/services/content/contentserver"
)

// The benchmarks compare containerd's local content store with
// containerd-content, used as containerd uses each: the local store in
// process, and the Rust store through containerd's content proxy, over TTRPC
// to the library loaded in process and over GRPC to the daemon, reading blobs
// from the endpoint's directory. CONTENT_LIBRARY and CONTENT_DAEMON name the
// library and the daemon binary; stores whose file is not named are skipped.
// The stores live under TMPDIR.

type benchStore struct {
	name string
	open func(b *testing.B, dir string) content.Store
}

func benchStores() []benchStore {
	return []benchStore{
		{"local", func(b *testing.B, dir string) content.Store {
			cs, err := local.NewStore(dir)
			if err != nil {
				b.Fatal(err)
			}
			return cs
		}},
		{"local-ttrpc", func(b *testing.B, dir string) content.Store {
			// containerd's own content service over ttrpc on a socket pair,
			// the cost of the proxy and protocol alone.
			backend, err := local.NewStore(dir)
			if err != nil {
				b.Fatal(err)
			}
			srv, err := ttrpc.NewServer()
			if err != nil {
				b.Fatal(err)
			}
			contentapi.RegisterTTRPCContentService(srv, ttrpcContentServer{grpc: contentserver.New(backend)})
			fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
			if err != nil {
				b.Fatal(err)
			}
			serverConn, _ := net.FileConn(os.NewFile(uintptr(fds[1]), "server"))
			clientConn, _ := net.FileConn(os.NewFile(uintptr(fds[0]), "client"))
			go srv.Serve(context.Background(), &oneConn{conn: serverConn, done: make(chan struct{})})
			client := ttrpc.NewClient(clientConn)
			b.Cleanup(func() { client.Close(); srv.Close() })
			return proxy.NewContentStore(client, proxy.WithLocalBlobs(filepath.Join(dir, "blobs")))
		}},
		{"rust-ttrpc", func(b *testing.B, dir string) content.Store {
			cs, _ := openStore(b, dir)
			b.Cleanup(func() { cs.(io.Closer).Close() })
			return cs
		}},
		{"rust-grpc", func(b *testing.B, dir string) content.Store {
			daemon := os.Getenv("CONTENT_DAEMON")
			if daemon == "" {
				b.Skip("CONTENT_DAEMON is not set")
			}
			sockDir, err := os.MkdirTemp("", "ccbench-")
			if err != nil {
				b.Fatal(err)
			}
			address := filepath.Join(sockDir, "content.sock")
			cmd := exec.Command(daemon, "--address", address, "--state", dir, "--log-level", "error")
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				cmd.Process.Signal(os.Interrupt)
				cmd.Wait()
				os.RemoveAll(sockDir)
			})
			for deadline := time.Now().Add(10 * time.Second); ; {
				if _, err := os.Stat(address); err == nil {
					break
				}
				if time.Now().After(deadline) {
					b.Fatal("the daemon did not start")
				}
				time.Sleep(5 * time.Millisecond)
			}
			conn, err := grpc.NewClient("unix://"+address,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(
					grpc.MaxCallRecvMsgSize(defaults.DefaultMaxRecvMsgSize),
					grpc.MaxCallSendMsgSize(defaults.DefaultMaxSendMsgSize),
				))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { conn.Close() })
			return proxy.NewContentStore(conn, proxy.WithLocalBlobs(filepath.Join(dir, "root", "blobs")))
		}},
	}
}

// oneConn is a listener which accepts one connection.
type oneConn struct {
	conn net.Conn
	once sync.Once
	done chan struct{}
}

func (l *oneConn) Accept() (net.Conn, error) {
	var c net.Conn
	l.once.Do(func() { c = l.conn })
	if c != nil {
		return c, nil
	}
	<-l.done
	return nil, net.ErrClosed
}

func (l *oneConn) Close() error {
	select {
	case <-l.done:
	default:
		close(l.done)
	}
	return nil
}

func (l *oneConn) Addr() net.Addr { return l.conn.LocalAddr() }

// ttrpcContentServer serves containerd's content service over ttrpc.
type ttrpcContentServer struct {
	grpc contentapi.ContentServer
}

func (s ttrpcContentServer) Info(ctx context.Context, req *contentapi.InfoRequest) (*contentapi.InfoResponse, error) {
	return s.grpc.Info(ctx, req)
}

func (s ttrpcContentServer) Update(ctx context.Context, req *contentapi.UpdateRequest) (*contentapi.UpdateResponse, error) {
	return s.grpc.Update(ctx, req)
}

func (s ttrpcContentServer) List(ctx context.Context, req *contentapi.ListContentRequest, srv contentapi.TTRPCContent_ListServer) error {
	return s.grpc.List(req, grpcStream[contentapi.ListContentResponse, struct{}]{ctx: ctx, send: srv.Send})
}

func (s ttrpcContentServer) Delete(ctx context.Context, req *contentapi.DeleteContentRequest) (*emptypb.Empty, error) {
	return s.grpc.Delete(ctx, req)
}

func (s ttrpcContentServer) Read(ctx context.Context, req *contentapi.ReadContentRequest, srv contentapi.TTRPCContent_ReadServer) error {
	return s.grpc.Read(req, grpcStream[contentapi.ReadContentResponse, struct{}]{ctx: ctx, send: srv.Send})
}

func (s ttrpcContentServer) Status(ctx context.Context, req *contentapi.StatusRequest) (*contentapi.StatusResponse, error) {
	return s.grpc.Status(ctx, req)
}

func (s ttrpcContentServer) ListStatuses(ctx context.Context, req *contentapi.ListStatusesRequest) (*contentapi.ListStatusesResponse, error) {
	return s.grpc.ListStatuses(ctx, req)
}

func (s ttrpcContentServer) Write(ctx context.Context, srv contentapi.TTRPCContent_WriteServer) error {
	return s.grpc.Write(grpcStream[contentapi.WriteContentResponse, contentapi.WriteContentRequest]{ctx: ctx, send: srv.Send, recv: srv.Recv})
}

func (s ttrpcContentServer) Abort(ctx context.Context, req *contentapi.AbortRequest) (*emptypb.Empty, error) {
	return s.grpc.Abort(ctx, req)
}

func (s ttrpcContentServer) Cleanup(ctx context.Context, req *contentapi.CleanupRequest) (*emptypb.Empty, error) {
	return s.grpc.Cleanup(ctx, req)
}

type grpcStream[Resp, Req any] struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*Resp) error
	recv func() (*Req, error)
}

func (s grpcStream[Resp, Req]) Context() context.Context { return s.ctx }
func (s grpcStream[Resp, Req]) Send(m *Resp) error       { return s.send(m) }
func (s grpcStream[Resp, Req]) Recv() (*Req, error)      { return s.recv() }

var seq atomic.Uint64

// blob returns size bytes unique to this call.
func blob(size int) ([]byte, ocispec.Descriptor) {
	b := make([]byte, size)
	rand.Read(b[:min(size, 4096)])
	binary.LittleEndian.PutUint64(b, seq.Add(1))
	return b, ocispec.Descriptor{Digest: digest.FromBytes(b), Size: int64(size)}
}

// write commits b as containerd's fetch does: content.Copy with a 1MiB
// buffer.
func write(ctx context.Context, b testing.TB, cs content.Store, data []byte, desc ocispec.Descriptor) {
	ref := fmt.Sprintf("ref-%d", seq.Add(1))
	if err := content.WriteBlob(ctx, cs, ref, bytes.NewReader(data), desc); err != nil {
		b.Fatal(err)
	}
}

func forEachStore(b *testing.B, fn func(b *testing.B, cs content.Store)) {
	for _, s := range benchStores() {
		b.Run(s.name, func(b *testing.B) {
			fn(b, s.open(b, b.TempDir()))
		})
	}
}

func BenchmarkWrite(b *testing.B) {
	ctx := context.Background()
	for _, size := range []int{4 << 10, 1 << 20, 64 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			forEachStore(b, func(b *testing.B, cs content.Store) {
				b.SetBytes(int64(size))
				for b.Loop() {
					b.StopTimer()
					data, desc := blob(size)
					b.StartTimer()
					write(ctx, b, cs, data, desc)
				}
			})
		})
	}
}

func BenchmarkInfo(b *testing.B) {
	ctx := context.Background()
	forEachStore(b, func(b *testing.B, cs content.Store) {
		data, desc := blob(1024)
		write(ctx, b, cs, data, desc)
		for b.Loop() {
			if _, err := cs.Info(ctx, desc.Digest); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkReadSmall reads a manifest-sized blob whole, as ReadBlob does.
func BenchmarkReadSmall(b *testing.B) {
	ctx := context.Background()
	forEachStore(b, func(b *testing.B, cs content.Store) {
		data, desc := blob(2048)
		write(ctx, b, cs, data, desc)
		for b.Loop() {
			if _, err := content.ReadBlob(ctx, cs, desc); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkReadLayer reads a layer sequentially with a 32KiB buffer, as
// decompression does.
func BenchmarkReadLayer(b *testing.B) {
	ctx := context.Background()
	const size = 64 << 20
	forEachStore(b, func(b *testing.B, cs content.Store) {
		data, desc := blob(size)
		write(ctx, b, cs, data, desc)
		buf := make([]byte, 32<<10)
		b.SetBytes(size)
		for b.Loop() {
			ra, err := cs.ReaderAt(ctx, desc)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{content.NewReader(ra)}, buf); err != nil {
				b.Fatal(err)
			}
			ra.Close()
		}
	})
}

// BenchmarkDelete deletes 1KiB blobs; for a store which defers removal the
// time includes its Cleanup, as containerd's GC calls it.
func BenchmarkDelete(b *testing.B) {
	ctx := context.Background()
	forEachStore(b, func(b *testing.B, cs content.Store) {
		const batch = 100
		for b.Loop() {
			b.StopTimer()
			descs := make([]ocispec.Descriptor, batch)
			for i := range descs {
				var data []byte
				data, descs[i] = blob(1024)
				write(ctx, b, cs, data, descs[i])
			}
			b.StartTimer()
			for _, d := range descs {
				if err := cs.Delete(ctx, d.Digest); err != nil {
					b.Fatal(err)
				}
			}
			if c, ok := cs.(interface{ Cleanup(context.Context) error }); ok {
				c.Cleanup(ctx)
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batch), "ns/delete")
	})
}

// BenchmarkWalk lists 1000 blobs, as containerd's GC walks the store.
func BenchmarkWalk(b *testing.B) {
	ctx := context.Background()
	forEachStore(b, func(b *testing.B, cs content.Store) {
		for range 1000 {
			data, desc := blob(256)
			write(ctx, b, cs, data, desc)
		}
		for b.Loop() {
			n := 0
			if err := cs.Walk(ctx, func(content.Info) error { n++; return nil }); err != nil {
				b.Fatal(err)
			}
			if n != 1000 {
				b.Fatalf("walked %d", n)
			}
		}
	})
}
