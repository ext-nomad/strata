package logging

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var isDebugEnabled atomic.Bool

type defaultOutBox struct {
	w io.Writer
}

var defaultOut atomic.Value

func getDefaultOutput() io.Writer {
	if v := defaultOut.Load(); v != nil {
		if box, ok := v.(defaultOutBox); ok && box.w != nil {
			return box.w
		}
	}
	return os.Stdout
}

// SetDefaultOutput sets the output writer used by loggers created without an
// explicit writer. Passing nil restores os.Stdout. Returns the previous writer.
func SetDefaultOutput(w io.Writer) io.Writer {
	prev := getDefaultOutput()
	if w == nil {
		w = os.Stdout
	}
	defaultOut.Store(defaultOutBox{w: w})
	return prev
}

// SetDebug toggles verbose debug logging across all subsystems.
func SetDebug(debug bool) {
	isDebugEnabled.Store(debug)
}

// IsDebug reports whether verbose debug logging is enabled.
func IsDebug() bool {
	return isDebugEnabled.Load()
}

// SetLevel sets the active logging level ("debug", "info", "warn", "error").
func SetLevel(level string) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		SetDebug(true)
	default:
		SetDebug(false)
	}
}

// ShouldDrop reports whether a log line should be dropped based on log_level
// and subsystem-specific verbosity rules:
//   - When debug is disabled (!IsDebug()):
//   - [TailHedge]: Sent hedges ("Hedging piece=...") are dropped.
//     Circuit breaker events ("Circuit breaker tripped...", "Circuit breaker cooldown...")
//     are always preserved.
//   - [RaCache]: Evictions with (reason: budget) are dropped.
//     Evictions with other reasons (stale, other-path, etc.) are always preserved.
//   - Generic debug markers ("[DEBUG]") are dropped.
func ShouldDrop(line string) bool {
	if IsDebug() {
		return false
	}

	// 1. [TailHedge] rules:
	// - Circuit breaker events are always logged
	// - Individual hedge dispatches are only logged in debug
	if strings.Contains(line, "[TailHedge]") || strings.Contains(line, "TailHedge") {
		isCircuitBreaker := strings.Contains(line, "Circuit breaker") || strings.Contains(line, "circuit breaker")
		if !isCircuitBreaker {
			isHedge := strings.Contains(line, "Hedging") || strings.Contains(line, "hedging")
			if isHedge {
				return true
			}
		}
	}

	// 2. [RaCache] rules:
	// - Evicted with (reason: budget) only logged in debug
	// - Deviating/other Evicted reasons (reason: stale, reason: other-path, etc.) always logged
	if strings.Contains(line, "[RaCache]") && strings.Contains(line, "Evicted") {
		if strings.Contains(line, "reason: budget") || strings.Contains(line, "reason:budget") {
			return true
		}
	}

	// 3. Generic [DEBUG] marker: only logged in debug
	if strings.Contains(line, "[DEBUG]") || strings.Contains(line, "[debug]") {
		return true
	}

	return false
}

// ModulePadLength is the fixed character length inside brackets: [1234567890]
const ModulePadLength = 10

// TimestampFormat defines the unified timestamp: dd/mm/yy-hh:mm:ss
const TimestampFormat = "02/01/06-15:04:05"

// reUnifiedLine matches a line already formatted in unified format: [Module] 16/10/26-19:34:48 ...
var reUnifiedLine = regexp.MustCompile(`^\[([^\]]{10})\]\s+(\d{2}/\d{2}/\d{2}-\d{2}:\d{2}:\d{2})\s*(.*)$`)

// moduleNames is the registry of active logging modules.
//
// It holds current module names only with no legacy alias table, so renamed or
// removed tags ("torrent", "warmup", "watchlistsync", "preload", ...) stay
// verbatim instead of being rewritten.
//
// Keys are lower-cased for case-insensitive lookup.
var moduleNames = map[string]string{
	"swarm":         "Swarm",
	"engine":        "TorrEngine",
	"diskwarmup":    "DiskWarmup",
	"library":       "Library",
	"prowlarr":      "Prowlarr",
	"moviesync":     "MovieSync",
	"moviework":     "MovieWork",
	"tvsync":        "TVSync",
	"tvworker":      "TVWorker",
	"watchlist":     "Watchlist",
	"scheduler":     "Scheduler",
	"ttff":          "TTFF",
	"playback":      "Playback",
	"twolevelcache": "TwoLevelCache",
	"tuner":         "Tuner",
	"vfs":           "VFS",
	"watchdog":      "Watchdog",
}

// FormatModule formats a module name to exactly ModulePadLength characters padded with '-',
// enclosed in brackets '[' and ']'. E.g. "Swarm" -> "[Swarm-----]".
func FormatModule(name string) string {
	clean := strings.Trim(name, "[]- ")
	if canonical, ok := moduleNames[strings.ToLower(clean)]; ok {
		clean = canonical
	}
	if len(clean) > ModulePadLength {
		clean = clean[:ModulePadLength]
	}
	if len(clean) < ModulePadLength {
		clean = clean + strings.Repeat("-", ModulePadLength-len(clean))
	}
	return "[" + clean + "]"
}

// FormatTimestamp returns the current or specified time in dd/mm/yy-hh:mm:ss format.
func FormatTimestamp(t time.Time) string {
	return t.Format(TimestampFormat)
}

// Writer is a thread-safe io.Writer that formats each log line to:
// [module] timestamp [submodule] logline
type Writer struct {
	module    string
	formatted string
	out       io.Writer
	broadcast bool
	mu        sync.Mutex
}

// NewWriter creates a new Writer for the given module writing to out (default os.Stdout via SetDefaultOutput).
func NewWriter(module string, out ...io.Writer) *Writer {
	var target io.Writer
	if len(out) == 1 {
		target = out[0]
	} else if len(out) > 1 {
		target = io.MultiWriter(out...)
	}

	return &Writer{
		module:    module,
		formatted: FormatModule(module),
		out:       target,
		broadcast: len(out) == 0,
	}
}

// Write formats and writes bytes to the destination writer.
func (w *Writer) Write(p []byte) (n int, err error) {
	w.mu.Lock()

	lines := bytes.Split(p, []byte("\n"))
	var buf bytes.Buffer
	var published []string

	for i, lineBytes := range lines {
		// Preserve final empty token after trailing \n without appending an extra empty formatted line
		if i == len(lines)-1 && len(lineBytes) == 0 {
			continue
		}

		line := string(lineBytes)
		if strings.TrimSpace(line) == "" {
			// The line and the newline are written separately: the
			// concatenation would allocate a second string for every log
			// line, and this is the path every log line goes through.
			buf.WriteString(line)
			buf.WriteByte('\n')
			continue
		}

		if ShouldDrop(line) {
			continue
		}

		formatted := w.formatLine(line)
		if ShouldDrop(formatted) {
			continue
		}

		buf.WriteString(formatted)
		buf.WriteByte('\n')
		if w.broadcast {
			published = append(published, formatted)
		}
	}

	if buf.Len() == 0 {
		w.mu.Unlock()
		return len(p), nil
	}

	target := w.out
	if target == nil {
		target = getDefaultOutput()
	}
	_, writeErr := target.Write(buf.Bytes())
	w.mu.Unlock()
	if writeErr != nil {
		return 0, writeErr
	}
	if w.broadcast && len(published) > 0 {
		defaultHub.Publish(published)
	}
	return len(p), nil
}

// formatLine normalises a single line to `[module] timestamp [submodule] logline`.
func (w *Writer) formatLine(line string) string {
	// If the line is already in unified format, keep it intact
	if reUnifiedLine.MatchString(line) {
		return line
	}

	ts := FormatTimestamp(time.Now())
	mod := w.formatted
	cleanMod := strings.Trim(w.module, "[]- ")

	// If line starts with duplicate [module], strip it
	trimmed := strings.TrimLeft(line, " \t")
	leadingSpaces := line[:len(line)-len(trimmed)]
	if strings.HasPrefix(trimmed, "["+cleanMod+"]") {
		trimmed = strings.TrimPrefix(trimmed[len("["+cleanMod+"]"):], " ")
	}

	if trimmed != "" {
		return mod + " " + ts + " " + leadingSpaces + trimmed
	}
	return mod + " " + ts + " " + leadingSpaces
}

// Logger is a leveled module logger providing industry-standard leveled methods
// (Debugf, Infof, Warnf, Errorf, etc.).
type Logger struct {
	module string
	writer *Writer
	stdLog *log.Logger
}

// New creates a new leveled Logger for the given module writing to out (default os.Stdout).
func New(module string, out ...io.Writer) *Logger {
	w := NewWriter(module, out...)
	return &Logger{
		module: module,
		writer: w,
		stdLog: log.New(w, "", 0),
	}
}

// NewStd creates a standard library *log.Logger for external systems that strictly require *log.Logger.
func NewStd(module string, out ...io.Writer) *log.Logger {
	return New(module, out...).Standard()
}

// Standard returns an underlying standard library *log.Logger for interoperability.
func (l *Logger) Standard() *log.Logger {
	return l.stdLog
}

// Writer returns the underlying Writer.
func (l *Logger) Writer() *Writer {
	return l.writer
}

// Child creates a logger for module that writes to the same explicit destination
// as l, or to the default output when l is nil or uses the default output.
func (l *Logger) Child(module string) *Logger {
	if l != nil && l.writer != nil && l.writer.out != nil {
		return New(module, l.writer.out)
	}
	return New(module)
}

// Debug logs at debug level if debug is enabled.
func (l *Logger) Debug(v ...any) {
	if !IsDebug() {
		return
	}
	l.stdLog.Print(v...)
}

// Debugf logs at debug level with formatting if debug is enabled.
func (l *Logger) Debugf(format string, v ...any) {
	if !IsDebug() {
		return
	}
	l.stdLog.Printf(format, v...)
}

// Debugln logs at debug level with newline if debug is enabled.
func (l *Logger) Debugln(v ...any) {
	if !IsDebug() {
		return
	}
	l.stdLog.Println(v...)
}

// Info logs at info level.
func (l *Logger) Info(v ...any) {
	l.stdLog.Print(v...)
}

// Infof logs at info level with formatting.
func (l *Logger) Infof(format string, v ...any) {
	l.stdLog.Printf(format, v...)
}

// Infoln logs at info level with newline.
func (l *Logger) Infoln(v ...any) {
	l.stdLog.Println(v...)
}

// Warn logs at warn level.
func (l *Logger) Warn(v ...any) {
	l.stdLog.Print(v...)
}

// Warnf logs at warn level with formatting.
func (l *Logger) Warnf(format string, v ...any) {
	l.stdLog.Printf(format, v...)
}

// Warnln logs at warn level with newline.
func (l *Logger) Warnln(v ...any) {
	l.stdLog.Println(v...)
}

// Error logs at error level.
func (l *Logger) Error(v ...any) {
	l.stdLog.Print(v...)
}

// Errorf logs at error level with formatting.
func (l *Logger) Errorf(format string, v ...any) {
	l.stdLog.Printf(format, v...)
}

// Errorln logs at error level with newline.
func (l *Logger) Errorln(v ...any) {
	l.stdLog.Println(v...)
}

// Print logs with default leveling (equivalent to Info).
func (l *Logger) Print(v ...any) {
	l.stdLog.Print(v...)
}

// Printf logs with default leveling (equivalent to Infof).
func (l *Logger) Printf(format string, v ...any) {
	l.stdLog.Printf(format, v...)
}

// Println logs with default leveling (equivalent to Infoln).
func (l *Logger) Println(v ...any) {
	l.stdLog.Println(v...)
}

// InitStandardLogger configures the standard global log package to format with the given module.
func InitStandardLogger(module string, out ...io.Writer) {
	w := NewWriter(module, out...)
	log.SetOutput(w)
	log.SetFlags(0)
}

// Fatal logs at error level and exits with os.Exit(1).
func (l *Logger) Fatal(v ...any) {
	l.stdLog.Print(v...)
	os.Exit(1)
}

// Fatalf logs at error level with formatting and exits with os.Exit(1).
func (l *Logger) Fatalf(format string, v ...any) {
	l.stdLog.Printf(format, v...)
	os.Exit(1)
}

// Fatalln logs at error level with newline and exits with os.Exit(1).
func (l *Logger) Fatalln(v ...any) {
	l.stdLog.Println(v...)
	os.Exit(1)
}

// Panic logs at error level and panics.
func (l *Logger) Panic(v ...any) {
	s := fmt.Sprint(v...)
	l.stdLog.Print(s)
	panic(s)
}

// Panicf logs at error level with formatting and panics.
func (l *Logger) Panicf(format string, v ...any) {
	s := fmt.Sprintf(format, v...)
	l.stdLog.Print(s)
	panic(s)
}

// Panicln logs at error level with newline and panics.
func (l *Logger) Panicln(v ...any) {
	s := fmt.Sprintln(v...)
	l.stdLog.Print(s)
	panic(s)
}
