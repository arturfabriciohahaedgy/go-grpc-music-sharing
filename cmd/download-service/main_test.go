package main

import (
	"errors"
	"flag"
	"io"
	"testing"
)

func TestConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		target     string
		listenPort int
	}{
		{"defaults", nil, "localhost:50051", 50052},
		{"customStorage", []string{"-addr", "192.23.123.12", "-port", "42134"}, "192.23.123.12:42134", 50052},
		{"addressOnly", []string{"-addr", "storage.example.org"}, "storage.example.org:50051", 50052},
		{"portOnly", []string{"-port", "42134"}, "localhost:42134", 50052},
		{"customListener", []string{"-listen-port", "51000"}, "localhost:50051", 51000},
		{"IPv6", []string{"-addr", "::1", "-port", "42134"}, "[::1]:42134", 50052},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseConfig(tc.args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.storageTarget() != tc.target || cfg.listenPort != tc.listenPort {
				t.Fatalf("target=%s listen-port=%d, want %s and %d", cfg.storageTarget(), cfg.listenPort, tc.target, tc.listenPort)
			}
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, args := range [][]string{
		{"-port", "0"}, {"-port", "-1"}, {"-port", "65536"}, {"-port", "bad"},
		{"-listen-port", "0"}, {"-listen-port", "65536"}, {"-addr", ""},
		{"-unknown"}, {"-addr"}, {"unexpected"},
	} {
		if _, err := parseConfig(args, io.Discard); err == nil {
			t.Errorf("expected error for %q", args)
		}
	}
	if _, err := parseConfig([]string{"-help"}, io.Discard); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
}
