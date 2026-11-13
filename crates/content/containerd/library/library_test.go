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
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
)

func TestCodeError(t *testing.T) {
	tests := []struct {
		code int32
		is   error
	}{
		{1, context.Canceled},
		{3, errdefs.ErrInvalidArgument},
		{4, context.DeadlineExceeded},
		{5, errdefs.ErrNotFound},
		{6, errdefs.ErrAlreadyExists},
		{7, errdefs.ErrPermissionDenied},
		{8, errdefs.ErrResourceExhausted},
		{9, errdefs.ErrFailedPrecondition},
		{10, errdefs.ErrAborted},
		{11, errdefs.ErrOutOfRange},
		{12, errdefs.ErrNotImplemented},
		{13, errdefs.ErrInternal},
		{14, errdefs.ErrUnavailable},
		{15, errdefs.ErrDataLoss},
		{16, errdefs.ErrUnauthenticated},
		{2, errdefs.ErrUnknown},
		{99, errdefs.ErrUnknown},
	}
	for _, tt := range tests {
		err := codeError(tt.code, "message")
		if !errors.Is(err, tt.is) {
			t.Errorf("codeError(%d) = %v, want %v", tt.code, err, tt.is)
		}
		if !strings.HasPrefix(err.Error(), "message: ") {
			t.Errorf("codeError(%d) = %q, want the message first", tt.code, err)
		}
	}
}

func TestRecord(t *testing.T) {
	logger := logrus.NewEntry(logrus.New())
	tests := []struct {
		name   string
		line   string
		level  log.Level
		msg    string
		time   time.Time
		fields log.Fields
	}{
		{
			name:   "Record",
			line:   `{"time":"2026-12-06T10:00:00.123456789Z","level":"warn","msg":"two\nlines","module":"m","extra":1}` + "\n",
			level:  log.WarnLevel,
			msg:    "two\nlines",
			time:   time.Date(2026, 12, 6, 10, 0, 0, 123456789, time.UTC),
			fields: log.Fields{"module": "m", "extra": float64(1)},
		},
		{name: "Trace", line: `{"level":"trace","msg":"x"}`, level: log.TraceLevel, msg: "x", fields: log.Fields{}},
		{name: "UnknownLevel", line: `{"level":"fatal","msg":"x"}`, level: log.InfoLevel, msg: "x", fields: log.Fields{}},
		{name: "NotJSON", line: "not a record\n", level: log.InfoLevel, msg: "not a record\n", fields: log.Fields{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry, level, msg := record(logger, []byte(tt.line))
			if level != tt.level || msg != tt.msg {
				t.Errorf("record(%q) = %v, %q, want %v, %q", tt.line, level, msg, tt.level, tt.msg)
			}
			if !entry.Time.Equal(tt.time) {
				t.Errorf("record(%q) time = %v, want %v", tt.line, entry.Time, tt.time)
			}
			if len(entry.Data) != len(tt.fields) {
				t.Errorf("record(%q) fields = %v, want %v", tt.line, entry.Data, tt.fields)
			}
			for k, v := range tt.fields {
				if entry.Data[k] != v {
					t.Errorf("record(%q) field %s = %v, want %v", tt.line, k, entry.Data[k], v)
				}
			}
		})
	}
}

func TestLevelName(t *testing.T) {
	tests := map[log.Level]string{
		log.TraceLevel: "trace",
		log.DebugLevel: "debug",
		log.InfoLevel:  "info",
		log.WarnLevel:  "warn",
		log.ErrorLevel: "error",
		log.FatalLevel: "error",
		log.PanicLevel: "error",
	}
	for level, want := range tests {
		if got := levelName(level); got != want {
			t.Errorf("levelName(%v) = %q, want %q", level, got, want)
		}
	}
}

func TestPattern(t *testing.T) {
	want := map[string]string{"darwin": ".dylib", "windows": ".dll"}[runtime.GOOS]
	if want == "" {
		want = ".so"
	}
	if got := Pattern(); got != "libcontainerd_*"+want {
		t.Errorf("Pattern() = %q, want libcontainerd_*%s", got, want)
	}
}

func TestDir(t *testing.T) {
	t.Setenv(EnvDir, "")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	exe, err = filepath.EvalSymlinks(exe)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Dir(); err != nil || got != filepath.Dir(exe) {
		t.Errorf("Dir() = %q, %v, want %q", got, err, filepath.Dir(exe))
	}
	t.Setenv(EnvDir, "/elsewhere")
	if got, err := Dir(); err != nil || got != "/elsewhere" {
		t.Errorf("Dir() with %s set = %q, %v, want /elsewhere", EnvDir, got, err)
	}
}

func TestDiscoverMissingDirectory(t *testing.T) {
	if err := Discover(context.Background(), filepath.Join(t.TempDir(), "missing"), nil); err != nil {
		t.Errorf("Discover(missing) = %v, want nil", err)
	}
}

// requireLibrary returns the library CONTENT_LIBRARY names, a library
// implementing the ABI.
func requireLibrary(t *testing.T) *Library {
	t.Helper()
	path := os.Getenv("CONTENT_LIBRARY")
	if path == "" {
		t.Skip("CONTENT_LIBRARY is not set")
	}
	l, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// orphan makes the store under root log a warning when it opens: an
// endpoint directory without its record.
func orphan(t *testing.T, root string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(root, "root", "endpoints", "orphan"), 0o700); err != nil {
		t.Fatal(err)
	}
}

func TestLoad(t *testing.T) {
	l := requireLibrary(t)
	again, err := Load(l.Path())
	if err != nil || again != l {
		t.Errorf("Load(%s) again = %p, %v, want the loaded library %p", l.Path(), again, err, l)
	}
	d := l.Description()
	if d.ID == "" || len(d.Types) == 0 || d.Protocol != ProtocolTTRPC {
		t.Errorf("Description() = %+v, want an ID, types and the ttrpc protocol", d)
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.so")); err == nil {
		t.Error("Load(missing) succeeded, want an error")
	}
}

func TestInitConnectClose(t *testing.T) {
	l := requireLibrary(t)
	pluginType := l.Description().Types[0]
	if _, err := l.Init("io.containerd.unknown.v1", map[string]any{"root": t.TempDir()}); !errdefs.IsNotFound(err) {
		t.Errorf("Init(unknown type) = %v, want not found", err)
	}
	if _, err := l.Init(pluginType, map[string]any{"root": t.TempDir(), "misspelled": 1}); !errdefs.IsInvalidArgument(err) {
		t.Errorf("Init(unknown option) = %v, want invalid argument", err)
	}

	root := t.TempDir()
	p, err := l.Init(pluginType, map[string]any{"root": root, "worker_threads": 2})
	if err != nil {
		t.Fatal(err)
	}
	if p.Type != pluginType || p.ID != l.Description().ID || len(p.Exports) == 0 {
		t.Errorf("Init() = %+v, want the type, the library's ID and exports", p)
	}
	if _, err := l.Init(pluginType, map[string]any{"root": root}); !errdefs.IsUnavailable(err) {
		t.Errorf("Init() of a root in use = %v, want unavailable", err)
	}
	if _, err := p.Connect("missing"); !errdefs.IsNotFound(err) {
		t.Errorf("Connect(missing) = %v, want not found", err)
	}
	conn, err := p.Connect("")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := p.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	// The library closes its end of every connection.
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("Read() after Close() = %v, want EOF", err)
	}
	if _, err := p.Connect(""); !errdefs.IsFailedPrecondition(err) {
		t.Errorf("Connect() after Close() = %v, want failed precondition", err)
	}
	if err := p.Close(); err != nil {
		t.Errorf("Close() again = %v, want nil", err)
	}
}

func TestRegister(t *testing.T) {
	l := requireLibrary(t)
	d := l.Description()
	logger := logrus.New()
	logger.SetLevel(logrus.TraceLevel)
	hook := test.NewLocal(logger)
	ctx := log.WithLogger(context.Background(), logrus.NewEntry(logger))

	// A type without a client is skipped.
	if err := Register(l, nil); err != nil {
		t.Fatalf("Register() without clients = %v", err)
	}
	var built []*Plugin
	clients := map[plugin.Type]Client{
		d.Types[0]: {
			Protocols: []string{d.Protocol},
			New: func(ic *plugin.InitContext, p *Plugin) (any, error) {
				built = append(built, p)
				return p, nil
			},
		},
	}
	if err := Register(l, clients); err != nil {
		t.Fatalf("Register() = %v", err)
	}
	if err := Register(l, clients); !errors.Is(err, plugin.ErrIDRegistered) {
		t.Errorf("Register() again = %v, want %v", err, plugin.ErrIDRegistered)
	}
	var r *plugin.Registration
	for _, g := range registry.Graph(func(*plugin.Registration) bool { return false }) {
		if g.Type == d.Types[0] && g.ID == d.ID {
			r = &g
		}
	}
	if r == nil {
		t.Fatalf("%s.%s is not registered", d.Types[0], d.ID)
	}

	root := filepath.Join(t.TempDir(), r.URI())
	orphan(t, root)
	ic := plugin.NewContext(ctx, plugin.NewPluginSet(), map[string]string{
		propertyRootDir:  root,
		propertyStateDir: filepath.Join(t.TempDir(), r.URI()),
	})
	ic.Config = &Config{"worker_threads": 2}
	instance, err := r.Init(ic).Instance()
	if err != nil {
		t.Fatal(err)
	}
	p := instance.(*Plugin)
	defer p.Close()
	if len(built) != 1 || built[0] != p {
		t.Errorf("the client built %v, want the registered plugin", built)
	}
	if len(ic.Meta.Exports) == 0 || ic.Meta.Exports["blobs"] != p.Exports["blobs"] {
		t.Errorf("exports = %v, want the plugin's %v", ic.Meta.Exports, p.Exports)
	}

	// The library's log reaches the logger of the first init.
	deadline := time.Now().Add(10 * time.Second)
	for {
		for _, e := range hook.AllEntries() {
			if strings.Contains(e.Message, "removing incomplete endpoint") {
				if e.Level != log.WarnLevel || e.Data["library"] != d.ID || e.Data["module"] == nil || e.Time.IsZero() {
					t.Errorf("the record = %v %q %v, want a warning with the library, module and time", e.Level, e.Message, e.Data)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("the library's record did not reach the logger")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLogReaderClosed checks that the library logging after the host closed
// its end of the log does not end the process. The Go runtime ends it on a
// SIGPIPE raised on a thread it did not create, so the check runs in a
// process of its own.
func TestLogReaderClosed(t *testing.T) {
	l := requireLibrary(t)
	if os.Getenv("LIBRARY_LOG_CLOSED") == "1" {
		records, w, err := newPipe()
		if err != nil {
			t.Fatal(err)
		}
		var eb errBuf
		if rc := l.fn.log(w, "info", &eb[0], uintptr(len(eb))); rc != 0 {
			t.Fatal(eb.err(rc))
		}
		records.Close()
		root := t.TempDir()
		orphan(t, root)
		p, err := l.Init(l.Description().Types[0], map[string]any{"root": root})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
		p.Close()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestLogReaderClosed$")
	cmd.Env = append(os.Environ(), "LIBRARY_LOG_CLOSED=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("logging to a closed reader: %v\n%s", err, out)
	}
}
