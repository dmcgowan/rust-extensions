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

// Package discover registers the plugins of the shared libraries in
// containerd's plugin library directory, imported for its effect:
//
//	import _ "github.com/containerd/rust-extensions/crates/content/containerd/discover"
//
// The directory is the one CONTAINERD_PLUGIN_LIBRARIES names, or else
// containerd's executable's. A plugin is registered when containerd has a
// client for its type.
package discover

import (
	"context"

	"github.com/containerd/log"

	"github.com/containerd/rust-extensions/crates/content/containerd/clients"
	"github.com/containerd/rust-extensions/crates/content/containerd/library"
)

func init() {
	dir, err := library.Dir()
	if err != nil {
		log.L.WithError(err).Error("finding the plugin library directory")
		return
	}
	if err := library.Discover(context.Background(), dir, clients.Default); err != nil {
		log.L.WithError(err).WithField("dir", dir).Error("discovering plugin libraries")
	}
}
