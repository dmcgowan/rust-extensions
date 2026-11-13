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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/containerd/log"
)

// Log sends the library's log at level to the logger of ctx, until the
// process ends. The library's log belongs to the process: the first call
// sets it, and later calls return the first call's result.
func (l *Library) Log(ctx context.Context, level log.Level) error {
	l.logOnce.Do(func() {
		l.logErr = l.setLog(ctx, level)
	})
	return l.logErr
}

func (l *Library) setLog(ctx context.Context, level log.Level) error {
	records, w, err := newPipe()
	if err != nil {
		return err
	}
	var eb errBuf
	// The library owns the writing end from here on, even when the call
	// fails.
	if rc := l.fn.log(w, levelName(level), &eb[0], uintptr(len(eb))); rc != 0 {
		records.Close()
		return fmt.Errorf("setting the log of %s: %w", l.path, eb.err(rc))
	}
	logger := log.G(ctx).WithField("library", l.description.ID)
	go forward(logger, records)
	return nil
}

// levelName is the library's name for a level of containerd's log.
func levelName(level log.Level) string {
	switch level {
	case log.TraceLevel:
		return "trace"
	case log.DebugLevel:
		return "debug"
	case log.InfoLevel:
		return "info"
	case log.WarnLevel:
		return "warn"
	default:
		return "error"
	}
}

var recordLevels = map[string]log.Level{
	"error": log.ErrorLevel,
	"warn":  log.WarnLevel,
	"info":  log.InfoLevel,
	"debug": log.DebugLevel,
	"trace": log.TraceLevel,
}

// forward writes the library's records to logger, each at its level and
// time, with its other keys as fields. It reads until the library closes its
// end, and keeps reading whatever the records hold: a host which stops
// reading stalls the library's logging.
func forward(logger *log.Entry, records io.ReadCloser) {
	defer records.Close()
	r := bufio.NewReader(records)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			entry, level, msg := record(logger, line)
			entry.Log(level, msg)
		}
		if err != nil {
			return
		}
	}
}

// record parses a line of the library's log. A line which is not a record is
// a message at the info level.
func record(logger *log.Entry, line []byte) (*log.Entry, log.Level, string) {
	var fields map[string]any
	if err := json.Unmarshal(line, &fields); err != nil {
		return logger, log.InfoLevel, string(line)
	}
	msg, _ := fields["msg"].(string)
	name, _ := fields["level"].(string)
	level, ok := recordLevels[name]
	if !ok {
		level = log.InfoLevel
	}
	entry := logger
	if t, ok := fields["time"].(string); ok {
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			entry = entry.WithTime(parsed)
		}
	}
	delete(fields, "msg")
	delete(fields, "level")
	delete(fields, "time")
	return entry.WithFields(fields), level, msg
}
