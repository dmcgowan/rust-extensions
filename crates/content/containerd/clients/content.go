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

// Package clients builds containerd's plugins from the plugins of shared
// libraries, with containerd's proxies: a library's content store becomes
// containerd's content proxy over a connection to it.
package clients

import (
	"context"
	"sync"

	"github.com/containerd/errdefs"
	"github.com/containerd/plugin"
	"github.com/containerd/ttrpc"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/content/proxy"
	"github.com/containerd/containerd/v2/plugins"

	"github.com/containerd/rust-extensions/crates/content/containerd/library"
)

// Default are the clients of the plugin types containerd has proxies for.
var Default = map[plugin.Type]library.Client{
	plugins.ContentPlugin: Content,
}

// Content builds a content store: containerd's content proxy over a TTRPC
// connection to the plugin's default target, reading committed content
// from the directory the plugin exports as blobs.
var Content = library.Client{
	Protocols: []string{library.ProtocolTTRPC},
	New: func(_ *plugin.InitContext, p *library.Plugin) (any, error) {
		return NewContentStore(p)
	},
}

// NewContentStore connects to the content plugin p. The store owns p, and
// closes it when it is closed.
func NewContentStore(p *library.Plugin) (content.Store, error) {
	conn, err := p.Connect("")
	if err != nil {
		return nil, err
	}
	client := ttrpc.NewClient(conn)
	var opts []proxy.Opt
	if blobs := p.Exports["blobs"]; blobs != "" {
		opts = append(opts, proxy.WithLocalBlobs(blobs))
	}
	return &store{
		Store:  proxy.NewContentStore(client, opts...),
		client: client,
		plugin: p,
	}, nil
}

// store is containerd's content proxy over a TTRPC connection to a library's
// content plugin.
type store struct {
	content.Store
	client *ttrpc.Client
	plugin *library.Plugin
	once   sync.Once
	err    error
}

// Close closes the connection and the plugin, which releases the store's
// state cleanly. containerd calls it at shutdown.
func (s *store) Close() error {
	s.once.Do(func() {
		s.client.Close()
		s.err = s.plugin.Close()
	})
	return s.err
}

// Writer opens a writer which keeps its writes within TTRPC's limits.
func (s *store) Writer(ctx context.Context, opts ...content.WriterOpt) (content.Writer, error) {
	w, err := s.Store.Writer(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &ttrpcWriter{Writer: w}, nil
}

// WalkStatusRefs lets garbage collection walk ingest refs, through the proxy
// when it can, otherwise by listing statuses.
func (s *store) WalkStatusRefs(ctx context.Context, fn func(string) error) error {
	if w, ok := s.Store.(interface {
		WalkStatusRefs(context.Context, func(string) error) error
	}); ok {
		return w.WalkStatusRefs(ctx, fn)
	}
	statuses, err := s.Store.ListStatuses(ctx)
	if err != nil {
		return err
	}
	for _, st := range statuses {
		if err := fn(st.Ref); err != nil {
			return err
		}
	}
	return nil
}

// Cleanup releases deleted content, as containerd's garbage collection
// asks, when containerd's proxy has Cleanup. With a proxy that does not, the
// store releases it in the background.
func (s *store) Cleanup(ctx context.Context) error {
	if c, ok := s.Store.(interface{ Cleanup(context.Context) error }); ok {
		return c.Cleanup(ctx)
	}
	return errdefs.ErrNotImplemented
}
