package siteagent

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// The agent keeps its own log, in its directory, so that what it did can be
// read later however it was started: in a terminal, under nohup or by a
// service manager. The file is the agent's alone to read (it names jobs and
// the site's errors), and is bounded: at maxLogBytes it becomes agent.log.1,
// replacing the one before, and a new one is begun.

const maxLogBytes = 10 << 20

// LogPath is where an agent's log is kept.
func LogPath(dir string) string { return filepath.Join(dir, "agent.log") }

// LogFile is an agent's log file. It is safe for use by several goroutines.
type LogFile struct {
	mu   sync.Mutex
	path string
	f    *os.File
	size int64
}

// OpenLog opens (creating it if need be) the log of the agent in dir.
func OpenLog(dir string) (*LogFile, error) {
	l := &LogFile{path: LogPath(dir)}
	return l, l.open()
}

func (l *LogFile) open() error {
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	l.f, l.size = f, st.Size()
	return nil
}

// Write appends, turning the file over first when it is full. A log that
// cannot be written never stops the agent: the error goes to the caller,
// which is a logger and drops it.
func (l *LogFile) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		if err := l.open(); err != nil {
			return 0, err
		}
	}
	if l.size+int64(len(p)) > maxLogBytes && l.size > 0 {
		l.f.Close()
		l.f = nil
		_ = os.Rename(l.path, l.path+".1")
		if err := l.open(); err != nil {
			return 0, err
		}
	}
	n, err := l.f.Write(p)
	l.size += int64(n)
	return n, err
}

func (l *LogFile) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}

// LogTail is the last n lines of the agent's log, reaching back into the
// file before it when the current one is short.
func LogTail(dir string, n int) ([]string, error) {
	var lines []string
	cur, err := os.ReadFile(LogPath(dir))
	if err != nil {
		return nil, err
	}
	lines = strings.Split(strings.TrimRight(string(cur), "\n"), "\n")
	if len(cur) == 0 {
		lines = nil
	}
	if len(lines) < n {
		if old, err := os.ReadFile(LogPath(dir) + ".1"); err == nil && len(old) > 0 {
			lines = append(strings.Split(strings.TrimRight(string(old), "\n"), "\n"), lines...)
		}
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines, nil
}
