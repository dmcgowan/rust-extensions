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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"

	"github.com/containerd/errdefs"
	"github.com/containerd/log"
	"github.com/containerd/plugin"
)

// EnvDir names the directory Dir returns, when set.
const EnvDir = "CONTAINERD_PLUGIN_LIBRARIES"

// Dir is the directory to discover libraries in: the one EnvDir names, or
// else the directory of the running executable, with symlinks resolved.
func Dir() (string, error) {
	if dir := os.Getenv(EnvDir); dir != "" {
		return dir, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return "", err
	}
	return filepath.Dir(exe), nil
}

// Pattern matches the file names of libraries: libcontainerd_* with the
// platform's extension.
func Pattern() string {
	switch runtime.GOOS {
	case "darwin":
		return "libcontainerd_*.dylib"
	case "windows":
		return "libcontainerd_*.dll"
	default:
		return "libcontainerd_*.so"
	}
}

// Discover loads every library in dir whose name matches Pattern, in lexical
// order, and registers its plugins with Register. It loads a library only
// when no one but containerd's administrators can change the library or
// its directory. A library which fails is skipped, with an error logged. A
// missing directory has no libraries.
func Discover(ctx context.Context, dir string, clients map[plugin.Type]Client) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := trusted(dir); err != nil {
		return fmt.Errorf("plugin library directory: %w", err)
	}
	for _, entry := range entries {
		if ok, _ := filepath.Match(Pattern(), entry.Name()); !ok {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		logger := log.G(ctx).WithField("library", path)
		if err := discover(path, clients); err != nil {
			logger.WithError(err).Error("skipping plugin library")
			continue
		}
		logger.Debug("registered plugin library")
	}
	return nil
}

func discover(path string, clients map[plugin.Type]Client) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	fi, err := os.Stat(resolved)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file: %w", resolved, errdefs.ErrInvalidArgument)
	}
	for _, p := range []string{resolved, filepath.Dir(resolved)} {
		if err := trusted(p); err != nil {
			return err
		}
	}
	l, err := Load(resolved)
	if err != nil {
		return err
	}
	return Register(l, clients)
}
