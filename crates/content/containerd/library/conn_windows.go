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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"time"
	"unsafe"

	winio "github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

// newConn makes a connection, a named pipe with a random name which only
// containerd's account can open and no remote client can reach, and returns
// the host's end and the handle of the library's, the server end. Neither
// is inheritable.
func newConn() (net.Conn, uintptr, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, 0, err
	}
	name := `\\.\pipe\containerd-plugin-` + hex.EncodeToString(random[:])
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, 0, err
	}
	sd, err := windows.SecurityDescriptorFromString(fmt.Sprintf("D:P(A;;GA;;;%s)", user.User.Sid))
	if err != nil {
		return nil, 0, err
	}
	sa := windows.SecurityAttributes{
		Length:             uint32(unsafe.Sizeof(windows.SecurityAttributes{})),
		SecurityDescriptor: sd,
	}
	name16, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, 0, err
	}
	server, err := windows.CreateNamedPipe(name16,
		windows.PIPE_ACCESS_DUPLEX|windows.FILE_FLAG_OVERLAPPED|windows.FILE_FLAG_FIRST_PIPE_INSTANCE,
		windows.PIPE_TYPE_BYTE|windows.PIPE_READMODE_BYTE|windows.PIPE_WAIT|windows.PIPE_REJECT_REMOTE_CLIENTS,
		1, 64<<10, 64<<10, 0, &sa)
	if err != nil {
		return nil, 0, fmt.Errorf("creating %s: %w", name, err)
	}
	timeout := 10 * time.Second
	conn, err := winio.DialPipe(name, &timeout)
	if err != nil {
		windows.CloseHandle(server)
		return nil, 0, err
	}
	return conn, uintptr(server), nil
}
