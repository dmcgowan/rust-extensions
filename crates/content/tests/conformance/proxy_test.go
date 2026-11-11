//go:build !localblobs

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
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/content/proxy"
	"google.golang.org/grpc"
)

// localBlobsVariants is only false: this containerd's proxy cannot read
// blobs directly. Build with the localblobs tag against a containerd with
// proxy.WithLocalBlobs.
var localBlobsVariants = []bool{false}

func newProxy(conn *grpc.ClientConn, _ string) content.Store {
	return proxy.NewContentStore(conn)
}
