package main

import (
	"os"
	"path/filepath"
	"time"
)

// startLogTruncator spawns a goroutine that truncates syncer log files daily at midnight.
func startLogTruncator(logsDir string, stop <-chan struct{}) {
	go func() {
		for {
			now := time.Now()
			next := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, now.Location())
			delay := next.Sub(now)

			select {
			case <-stop:
				return
			case <-time.After(delay):
				// Truncate all sync log files
				for _, name := range []string{"movies-sync.log", "movie-worker.log", "tv-sync.log", "watchlist-sync.log"} {
					path := filepath.Join(logsDir, name)
					_ = os.Truncate(path, 0)
				}
			}
		}
	}()
}
