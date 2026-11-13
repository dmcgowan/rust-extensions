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

package library

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"
)

// The properties containerd gives a plugin's init: its directories.
const (
	propertyRootDir  = "io.containerd.plugin.root"
	propertyStateDir = "io.containerd.plugin.state"
)

// Client builds the plugin containerd uses for a type from a library's
// plugin of that type.
type Client struct {
	// Protocols are the protocols the client speaks.
	Protocols []string
	// New builds the plugin, such as a content store from containerd's
	// content proxy over a TTRPC client of p.Connect(""). The plugin it
	// returns owns p, and closes it when containerd closes the plugin at
	// shutdown.
	New func(ic *plugin.InitContext, p *Plugin) (any, error)
}

// Config is a library plugin's configuration: its table in containerd's
// configuration, passed to the library as JSON with root and state.
type Config map[string]any

// Register registers a containerd plugin for each type the library
// describes, with the client in clients for the type when it speaks the
// library's protocol. A type without such a client is skipped, with a
// warning logged. When a plugin it would register is already registered,
// it registers none.
func Register(l *Library, clients map[plugin.Type]Client) error {
	d := l.description
	registered := map[string]bool{}
	for _, r := range registry.Graph(func(*plugin.Registration) bool { return false }) {
		registered[r.URI()] = true
	}
	var registrations []*plugin.Registration
	for _, t := range d.Types {
		client, ok := clients[t]
		if !ok || !slices.Contains(client.Protocols, d.Protocol) {
			log.L.WithFields(log.Fields{"library": l.path, "type": t, "protocol": d.Protocol}).
				Warn("skipping a library plugin without a client for its type and protocol")
			continue
		}
		r := registration(l, t, client)
		if registered[r.URI()] {
			return fmt.Errorf("%s: %s: %w", l.path, r.URI(), plugin.ErrIDRegistered)
		}
		registrations = append(registrations, r)
	}
	for _, r := range registrations {
		registry.Register(r)
	}
	return nil
}

func registration(l *Library, t plugin.Type, client Client) *plugin.Registration {
	return &plugin.Registration{
		Type:   t,
		ID:     l.description.ID,
		Config: &Config{},
		InitFn: func(ic *plugin.InitContext) (any, error) {
			config := map[string]any{}
			if c, ok := ic.Config.(*Config); ok && c != nil {
				maps.Copy(config, *c)
			}
			for key, property := range map[string]string{"root": propertyRootDir, "state": propertyStateDir} {
				if _, ok := config[key]; !ok && ic.Properties[property] != "" {
					config[key] = ic.Properties[property]
				}
			}
			if err := l.Log(ic.Context, log.GetLevel()); err != nil && !errors.Is(err, errdefs.ErrFailedPrecondition) {
				return nil, err
			}
			p, err := l.Init(t, config)
			if err != nil {
				return nil, err
			}
			instance, err := client.New(ic, p)
			if err != nil {
				p.Close()
				return nil, err
			}
			if ic.Meta != nil {
				if ic.Meta.Exports == nil {
					ic.Meta.Exports = map[string]string{}
				}
				maps.Copy(ic.Meta.Exports, p.Exports)
			}
			return instance, nil
		},
	}
}
