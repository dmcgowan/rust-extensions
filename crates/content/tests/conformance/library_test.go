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
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/ttrpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/plugins"

	"github.com/containerd/rust-extensions/crates/content/containerd/library"
)

// createEndpointOver calls Admin.CreateEndpoint{path} on the root endpoint,
// over TTRPC. TTRPC's codec takes protobuf messages, so the encoded request
// travels as the unknown fields of an empty one.
func createEndpointOver(p *library.Plugin, path string) error {
	conn, err := p.Connect("")
	if err != nil {
		return err
	}
	root := ttrpc.NewClient(conn)
	defer root.Close()
	req := &emptypb.Empty{}
	req.ProtoReflect().SetUnknown(field(1, path))
	return root.Call(context.Background(), "containerd.contentstore.admin.v1.Admin", "CreateEndpoint", req, &emptypb.Empty{})
}

// inLibrary initializes the content plugin of the library CONTENT_LIBRARY
// names, through the plugin library loader, and connects containerd's proxy
// to the endpoint at path over TTRPC. An endpoint other than the root is
// created first, through the Admin API.
func inLibrary(path string) plugin {
	return func(root string, localBlobs bool) (content.Store, func(), error) {
		l, err := library.Load(os.Getenv("CONTENT_LIBRARY"))
		if err != nil {
			return nil, nil, err
		}
		p, err := l.Init(plugins.ContentPlugin, map[string]any{"root": filepath.Join(root, "state"), "worker_threads": 2})
		if err != nil {
			return nil, nil, err
		}
		blobs := p.Exports["blobs"]
		if path != "" {
			if err := createEndpointOver(p, path); err != nil {
				p.Close()
				return nil, nil, err
			}
			blobs = filepath.Join(root, "state", "root", "endpoints", path, "blobs")
		}
		conn, err := p.Connect(path)
		if err != nil {
			p.Close()
			return nil, nil, err
		}
		client := ttrpc.NewClient(conn)
		if !localBlobs {
			blobs = ""
		}
		return ttrpcStore{newProxy(client, blobs)}, func() {
			client.Close()
			p.Close()
		}, nil
	}
}

func requireLibrary(t *testing.T) {
	t.Helper()
	if os.Getenv("CONTENT_LIBRARY") == "" {
		t.Skip("CONTENT_LIBRARY is not set")
	}
}

func TestLibraryRootEndpoint(t *testing.T) {
	requireLibrary(t)
	suites(t, inLibrary(""))
}

func TestLibraryChildEndpoint(t *testing.T) {
	requireLibrary(t)
	suites(t, inLibrary("child"))
}
