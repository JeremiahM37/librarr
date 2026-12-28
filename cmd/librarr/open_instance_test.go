package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
)

func TestWarnIfOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  config.Config
		user bool
		want bool
	}{
		{"nothing set up", config.Config{}, false, true},
		{"username and password", config.Config{AuthUsername: "u", AuthPassword: "p"}, false, false},
		{"API key", config.Config{APIKey: "k"}, false, false},
		{"has an account", config.Config{}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := newResetTestDB(t)
			if tc.user {
				if _, err := database.CreateUser("root", "hash", "admin"); err != nil {
					t.Fatal(err)
				}
			}
			var out bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
			defer slog.SetDefault(previous)

			warnIfOpen(&tc.cfg, database)
			if got := strings.Contains(out.String(), "no login is set up"); got != tc.want {
				t.Errorf("warned = %v, want %v (%s)", got, tc.want, out.String())
			}
		})
	}
}
