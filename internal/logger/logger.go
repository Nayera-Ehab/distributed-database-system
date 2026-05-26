// Package logger provides structured logging to both console and disk.
package logger

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Level string

const (
	INFO  Level = "INFO"
	WARN  Level = "WARN"
	ERROR Level = "ERROR"
	REPL  Level = "REPL"
	QUERY Level = "QUERY"
	SHARD Level = "SHARD"
	NLP   Level = "NLP"
	ELECT Level = "ELECT"
)

type Logger struct {
	mu      sync.Mutex
	file    *os.File
	nodeID  string
	logPath string
}

func New(logDir, nodeID string) (*Logger, error) {
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, fmt.Errorf("cannot create log dir: %w", err)
	}
	logPath := filepath.Join(logDir, nodeID+".log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("cannot open log file: %w", err)
	}
	l := &Logger{file: f, nodeID: nodeID, logPath: logPath}
	l.write(INFO, "=== Logger started — node: "+nodeID+" ===")
	return l, nil
}

func (l *Logger) Info(msg string)  { l.write(INFO, msg) }
func (l *Logger) Warn(msg string)  { l.write(WARN, msg) }
func (l *Logger) Error(msg string) { l.write(ERROR, msg) }
func (l *Logger) Repl(msg string)  { l.write(REPL, msg) }
func (l *Logger) Shard(msg string) { l.write(SHARD, msg) }
func (l *Logger) Elect(msg string) { l.write(ELECT, msg) }

func (l *Logger) Query(query, result string, ms int64) {
	l.write(QUERY, fmt.Sprintf("[%dms] %s → %s", ms, query, result))
}

func (l *Logger) NLPLog(input, output string) {
	l.write(NLP, fmt.Sprintf("%q → %s", input, output))
}

func (l *Logger) LogPath() string { return l.logPath }

func (l *Logger) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		l.file.Close()
	}
}

func (l *Logger) write(level Level, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ts := time.Now().Format("2006-01-02 15:04:05.000")
	line := fmt.Sprintf("[%s] [%-5s] [%s] %s\n", ts, level, l.nodeID, msg)
	if l.file != nil {
		l.file.WriteString(line)
	}
	color := colorFor(level)
	fmt.Printf("%s%s\033[0m", color, line)
}

func colorFor(level Level) string {
	switch level {
	case INFO:  return "\033[36m"
	case WARN:  return "\033[33m"
	case ERROR: return "\033[31m"
	case REPL:  return "\033[35m"
	case QUERY: return "\033[32m"
	case SHARD: return "\033[34m"
	case NLP:   return "\033[96m"
	case ELECT: return "\033[93m"
	default:    return "\033[0m"
	}
}
