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
	"context"
	"slices"

	"github.com/containerd/errdefs"
	"github.com/opencontainers/go-digest"

	"github.com/containerd/containerd/v2/core/content"
)

// ttrpcChunk is the most content one write sends, well within TTRPC's 4MiB
// message limit. containerd's client for the plugin, in containerd/clients,
// sends up to 4MiB less 64KiB.
const ttrpcChunk = 2 << 20

// ttrpcStore is containerd's content proxy over TTRPC, with its writers kept
// within TTRPC's limits as containerd's client for the plugin keeps them.
type ttrpcStore struct {
	content.Store
}

func (s ttrpcStore) Writer(ctx context.Context, opts ...content.WriterOpt) (content.Writer, error) {
	w, err := s.Store.Writer(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &ttrpcWriter{Writer: w}, nil
}

// Cleanup lets containerd's garbage collection reach the proxy's Cleanup,
// when this containerd's proxy has one.
func (s ttrpcStore) Cleanup(ctx context.Context) error {
	if c, ok := s.Store.(cleaner); ok {
		return c.Cleanup(ctx)
	}
	return errdefs.ErrNotImplemented
}

// ttrpcWriter keeps a writer of containerd's content proxy within TTRPC's
// limits. The proxy sends writes in chunks sized for GRPC, and its Commit
// closes the stream, which a TTRPC stream reports as an error when Close
// closes it again.
type ttrpcWriter struct {
	content.Writer
	closed bool
}

func (w *ttrpcWriter) Write(p []byte) (int, error) {
	var n int
	for chunk := range slices.Chunk(p, ttrpcChunk) {
		m, err := w.Writer.Write(chunk)
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (w *ttrpcWriter) Commit(ctx context.Context, size int64, expected digest.Digest, opts ...content.Opt) error {
	w.closed = true
	return w.Writer.Commit(ctx, size, expected, opts...)
}

func (w *ttrpcWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.Writer.Close()
}
