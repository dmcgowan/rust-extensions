//go:build darwin || freebsd || linux || netbsd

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
	"fmt"
	"os"
	"syscall"

	"github.com/containerd/errdefs"
)

// trusted checks that no one but containerd's administrators can change
// path: it is owned by root or by the user containerd runs as, and only its
// owner can write to it.
func trusted(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("%s has no owner: %w", path, errdefs.ErrPermissionDenied)
	}
	if st.Uid != 0 && int(st.Uid) != os.Geteuid() {
		return fmt.Errorf("%s is owned by uid %d: %w", path, st.Uid, errdefs.ErrPermissionDenied)
	}
	if fi.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("%s is writable by others than its owner (%v): %w", path, fi.Mode().Perm(), errdefs.ErrPermissionDenied)
	}
	return nil
}
