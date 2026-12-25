package worker

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/store"
)

const (
	logLines = 500 // kept of each attempt
	logWidth = 500 // bytes of a line
)

// jobLog collects what an attempt says and writes it down twice a second, so
// that it can be read while the job runs.
type jobLog struct {
	write func(ctx context.Context, lines []string, progress int) error
	log   *slog.Logger
	hide  *strings.Replacer // paths on the worker, which clients have no use for

	mu       sync.Mutex
	pending  []string
	kept     int
	dropped  int
	progress int
	changed  bool
}

func (w *Worker) jobLog(log *slog.Logger, id uuid.UUID, epoch int64, dir string) *jobLog {
	return &jobLog{
		write: func(ctx context.Context, lines []string, progress int) error {
			return w.Store.AppendLog(ctx, id, epoch, lines, progress)
		},
		log:  log,
		hide: w.hiding(dir, filepath.Join(dir, "out")),
	}
}

// hiding takes the folders of a job, and the tool's, out of what is said.
func (w *Worker) hiding(dir, results string) *strings.Replacer {
	return strings.NewReplacer(results+"/", "", results, ".", dir+"/", "", w.Tool.Dir()+"/", "")
}

// say keeps a line, cut to size and without what a text column cannot hold.
func (l *jobLog) say(line string) {
	line = strings.TrimRight(l.hide.Replace(line), " \t\r")
	if len(line) > logWidth {
		line = line[:logWidth] + "…"
	}
	line = strings.ReplaceAll(strings.ToValidUTF8(line, "�"), "\x00", "")
	if line == "" || !utf8.ValidString(line) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.kept == logLines {
		l.dropped++
		return
	}
	l.kept++
	l.pending = append(l.pending, line)
	l.changed = true
}

// note is a line of the worker's own, which no limit drops.
func (l *jobLog) note(format string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = append(l.pending, "· "+fmt.Sprintf(format, a...))
	l.changed = true
}

func (l *jobLog) advance(percent int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if percent = max(0, min(percent, 100)); percent != l.progress {
		l.progress, l.changed = percent, true
	}
}

// flush writes what has come since the last time. A log that cannot be written
// does not fail its job.
func (l *jobLog) flush(ctx context.Context) {
	l.mu.Lock()
	lines, progress, changed := l.pending, l.progress, l.changed
	l.pending, l.changed = nil, false
	l.mu.Unlock()
	if !changed {
		return
	}
	if err := l.write(ctx, lines, progress); err != nil {
		l.log.Warn("job log", "err", err)
	}
}

// follow flushes until ctx ends.
func (l *jobLog) follow(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// A write under way is not cut off when the job ends: its lines
			// have left the queue.
			write, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			l.flush(write)
			cancel()
		}
	}
}

// take gives the lines not yet written, to be written with the job's outcome.
func (l *jobLog) take() *store.Tail {
	l.noteDropped()
	l.mu.Lock()
	defer l.mu.Unlock()
	lines := l.pending
	l.pending, l.changed = nil, false
	return &store.Tail{Lines: lines, Progress: l.progress}
}

// end writes the last lines, after the program's own.
func (l *jobLog) end(ctx context.Context) {
	l.noteDropped()
	l.flush(ctx)
}

func (l *jobLog) noteDropped() {
	l.mu.Lock()
	dropped := l.dropped
	l.dropped = 0
	l.mu.Unlock()
	if dropped > 0 {
		l.note("%d more lines were not kept", dropped)
	}
}
