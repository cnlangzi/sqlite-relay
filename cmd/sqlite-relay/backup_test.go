package main

import (
	"flag"
	"testing"
	"time"

	"github.com/cnlangzi/sqlite-relay/protocol"
)

// TestTheColdBackupTakesTheModeOfItsFlags checks that the flags of the cold
// backup tell it which mode it runs in.
func TestTheColdBackupTakesTheModeOfItsFlags(t *testing.T) {
	tests := []struct {
		name string
		// args holds the flags of the cold backup.
		args []string
		// mode is the mode the cold backup has to run in.
		mode protocol.Mode
		// interval is the time between two full copies of the database.
		interval time.Duration
	}{
		{
			name: "no flag at all",
			mode: protocol.ModeIncremental,
		},
		{
			name:     "the full mode alone",
			args:     []string{"-full"},
			mode:     protocol.ModeFull,
			interval: 24 * time.Hour,
		},
		{
			name:     "the full mode with an interval",
			args:     []string{"-full", "-full-interval", "6h"},
			mode:     protocol.ModeFull,
			interval: 6 * time.Hour,
		},
		{
			name: "an interval without the full mode",
			args: []string{"-full-interval", "6h"},
			mode: protocol.ModeIncremental,
		},
		{
			name:     "the full mode with an interval that is not positive",
			args:     []string{"-full", "-full-interval", "0s"},
			mode:     protocol.ModeFull,
			interval: 24 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := flag.NewFlagSet(backupRole, flag.ContinueOnError)
			mode := bindFullMode(fs)
			if err := fs.Parse(tt.args); err != nil {
				t.Fatalf("parse the flags of the cold backup: %v", err)
			}

			cfg := mode.config(protocol.Config{})
			if cfg.Mode != tt.mode {
				t.Errorf("the mode of the cold backup is %s, want %s", cfg.Mode, tt.mode)
			}
			if cfg.RefreshInterval != tt.interval {
				t.Errorf("the interval of the cold backup is %s, want %s", cfg.RefreshInterval, tt.interval)
			}
		})
	}
}
