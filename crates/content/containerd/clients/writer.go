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
	"context"
	"slices"

	"github.com/opencontainers/go-digest"

	"github.com/containerd/containerd/v2/core/content"
)

// ttrpcChunk is the most content one write sends: a TTRPC message is
// limited to 4MiB, which leaves room for the rest of the write request.
const ttrpcChunk = 4<<20 - 64<<10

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
