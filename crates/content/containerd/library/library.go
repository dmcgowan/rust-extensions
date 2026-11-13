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

// Package library loads containerd plugins from shared libraries, through
// the C ABI of crates/content/docs/plugin-abi.md in containerd's
// rust-extensions.
//
// A library describes its plugins: their types, their ID and the protocol
// of their connections. [Register] registers a containerd plugin for each
// type with a [Client], which builds the plugin containerd uses, such as a
// content store from containerd's content proxy, over connections to the
// library's plugin. [Discover] does so for every library in a directory.
//
// The package depends on no containerd plugin type, so the clients come
// from the caller.
package library

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"

	"github.com/containerd/errdefs"
	"github.com/containerd/plugin"
	"github.com/ebitengine/purego"
)

// ABIVersion is the version of the ABI the package implements.
const ABIVersion = 1

// The protocols of a library's connections.
const (
	ProtocolTTRPC = "ttrpc"
	ProtocolGRPC  = "grpc"
)

// Description is what a library describes of its plugins.
type Description struct {
	// ID is the ID of each of the library's plugins.
	ID string `json:"id"`
	// Types are the plugin types the library provides, one plugin each.
	Types []plugin.Type `json:"types"`
	// Protocol is the protocol of every connection, ProtocolTTRPC or
	// ProtocolGRPC.
	Protocol string `json:"protocol"`
}

// Library is a loaded plugin library.
type Library struct {
	path        string
	description Description
	fn          functions

	logOnce sync.Once
	logErr  error
}

// functions are the library's C functions.
type functions struct {
	abi      func() uint32
	describe func(info *byte, infoLen *uintptr, err *byte, errLen uintptr) int32
	log      func(log uintptr, level string, err *byte, errLen uintptr) int32
	init     func(pluginType, config string, out *uintptr, exports *byte, exportsLen *uintptr, err *byte, errLen uintptr) int32
	connect  func(plugin, conn uintptr, target string, err *byte, errLen uintptr) int32
	close    func(plugin uintptr, err *byte, errLen uintptr) int32
}

var (
	loaded   = map[string]*Library{}
	loadedMu sync.Mutex
)

// Load loads the library at path once per process, checks its ABI version
// and reads its description. A library is never unloaded.
func Load(path string) (*Library, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	loadedMu.Lock()
	defer loadedMu.Unlock()
	if l, ok := loaded[path]; ok {
		return l, nil
	}
	handle, err := open(path)
	if err != nil {
		return nil, fmt.Errorf("loading %s: %w", path, err)
	}
	l := &Library{path: path}
	for _, f := range []struct {
		fn   any
		name string
	}{
		{&l.fn.abi, "containerd_plugin_abi"},
		{&l.fn.describe, "containerd_plugin_describe"},
		{&l.fn.log, "containerd_plugin_log"},
		{&l.fn.init, "containerd_plugin_init"},
		{&l.fn.connect, "containerd_plugin_connect"},
		{&l.fn.close, "containerd_plugin_close"},
	} {
		addr, err := lookup(handle, f.name)
		if err != nil {
			return nil, fmt.Errorf("%s: %s: %w", path, f.name, err)
		}
		purego.RegisterFunc(f.fn, addr)
	}
	if v := l.fn.abi(); v != ABIVersion {
		return nil, fmt.Errorf("%s implements ABI version %d, not %d: %w", path, v, ABIVersion, errdefs.ErrNotImplemented)
	}
	info, err := callOut(4096, func(out *byte, outLen *uintptr, eb *errBuf) int32 {
		return l.fn.describe(out, outLen, &eb[0], uintptr(len(eb)))
	})
	if err != nil {
		return nil, fmt.Errorf("describing %s: %w", path, err)
	}
	if err := json.Unmarshal(info, &l.description); err != nil {
		return nil, fmt.Errorf("describing %s: %w", path, err)
	}
	d := l.description
	if d.ID == "" || len(d.Types) == 0 || (d.Protocol != ProtocolTTRPC && d.Protocol != ProtocolGRPC) {
		return nil, fmt.Errorf("%s describes %s: %w", path, info, errdefs.ErrInvalidArgument)
	}
	loaded[path] = l
	return l, nil
}

// Path is the library's path.
func (l *Library) Path() string {
	return l.path
}

// Description is what the library describes of its plugins.
func (l *Library) Description() Description {
	d := l.description
	d.Types = append([]plugin.Type(nil), d.Types...)
	return d
}

// Init initializes the library's plugin of type t with config, a JSON
// object: root, state and the plugin's options.
func (l *Library) Init(t plugin.Type, config map[string]any) (*Plugin, error) {
	encoded, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	var handle uintptr
	exported, err := callOut(4096, func(out *byte, outLen *uintptr, eb *errBuf) int32 {
		return l.fn.init(string(t), string(encoded), &handle, out, outLen, &eb[0], uintptr(len(eb)))
	})
	if err != nil {
		return nil, fmt.Errorf("initializing %s.%s: %w", t, l.description.ID, err)
	}
	p := &Plugin{
		Type:     t,
		ID:       l.description.ID,
		Protocol: l.description.Protocol,
		lib:      l,
		handle:   handle,
	}
	if err := json.Unmarshal(exported, &p.Exports); err != nil {
		p.Close()
		return nil, fmt.Errorf("exports of %s.%s: %w", t, l.description.ID, err)
	}
	return p, nil
}

// Plugin is an initialized plugin of a library.
type Plugin struct {
	Type     plugin.Type
	ID       string
	Protocol string
	// Exports are the plugin's exports.
	Exports map[string]string

	lib    *Library
	mu     sync.RWMutex
	handle uintptr
}

// Connect makes a connection, connects the plugin's end to target, and
// returns the host's end. Every connection carries Protocol.
func (p *Plugin) Connect(target string) (net.Conn, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.handle == 0 {
		return nil, fmt.Errorf("%s.%s is closed: %w", p.Type, p.ID, errdefs.ErrFailedPrecondition)
	}
	host, end, err := newConn()
	if err != nil {
		return nil, fmt.Errorf("connecting to %s.%s: %w", p.Type, p.ID, err)
	}
	var eb errBuf
	// The library owns its end from here on, even when the call fails.
	if rc := p.lib.fn.connect(p.handle, end, target, &eb[0], uintptr(len(eb))); rc != 0 {
		host.Close()
		return nil, fmt.Errorf("connecting to %s.%s: %w", p.Type, p.ID, eb.err(rc))
	}
	return host, nil
}

// Close stops the plugin's connections and releases it. Later calls do
// nothing.
func (p *Plugin) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.handle == 0 {
		return nil
	}
	var eb errBuf
	rc := p.lib.fn.close(p.handle, &eb[0], uintptr(len(eb)))
	p.handle = 0
	if rc != 0 {
		return fmt.Errorf("closing %s.%s: %w", p.Type, p.ID, eb.err(rc))
	}
	return nil
}

// errBuf receives a function's error message.
type errBuf [1024]byte

// err is the error of a call which returned the status code rc, as an
// errdefs error.
func (b *errBuf) err(rc int32) error {
	msg := b[:]
	if i := bytes.IndexByte(msg, 0); i >= 0 {
		msg = msg[:i]
	}
	return codeError(rc, string(msg))
}

// codeError maps a gRPC status code to an errdefs error, as errgrpc does.
func codeError(code int32, msg string) error {
	var cls error
	switch code {
	case 1: // Canceled
		cls = context.Canceled
	case 3: // InvalidArgument
		cls = errdefs.ErrInvalidArgument
	case 4: // DeadlineExceeded
		cls = context.DeadlineExceeded
	case 5: // NotFound
		cls = errdefs.ErrNotFound
	case 6: // AlreadyExists
		cls = errdefs.ErrAlreadyExists
	case 7: // PermissionDenied
		cls = errdefs.ErrPermissionDenied
	case 8: // ResourceExhausted
		cls = errdefs.ErrResourceExhausted
	case 9: // FailedPrecondition
		cls = errdefs.ErrFailedPrecondition
	case 10: // Aborted
		cls = errdefs.ErrAborted
	case 11: // OutOfRange
		cls = errdefs.ErrOutOfRange
	case 12: // Unimplemented
		cls = errdefs.ErrNotImplemented
	case 13: // Internal
		cls = errdefs.ErrInternal
	case 14: // Unavailable
		cls = errdefs.ErrUnavailable
	case 15: // DataLoss
		cls = errdefs.ErrDataLoss
	case 16: // Unauthenticated
		cls = errdefs.ErrUnauthenticated
	default:
		cls = errdefs.ErrUnknown
	}
	if msg == "" {
		return cls
	}
	return fmt.Errorf("%s: %w", msg, cls)
}

// callOut calls f with an output buffer of size bytes, and again with a
// larger one when f returns OutOfRange with the length it needs.
func callOut(size uintptr, f func(out *byte, outLen *uintptr, eb *errBuf) int32) ([]byte, error) {
	for range 2 {
		out := make([]byte, size)
		n := size
		var eb errBuf
		rc := f(&out[0], &n, &eb)
		if rc == 0 {
			return out[:n], nil
		}
		if err := eb.err(rc); !errors.Is(err, errdefs.ErrOutOfRange) || n <= size {
			return nil, err
		}
		size = n
	}
	return nil, fmt.Errorf("output keeps growing: %w", errdefs.ErrOutOfRange)
}
