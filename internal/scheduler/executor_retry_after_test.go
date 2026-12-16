package scheduler

import (
	"net/http"
	"testing"
	"time"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name   string
		in     string
		want   time.Duration
		wantOK bool
	}{
		{"integer seconds", "120", 120 * time.Second, true},
		{"zero", "0", 0, true},
		{"decimal with zero fraction (Shopify)", "2.0", 2 * time.Second, true},
		{"fractional seconds", "1.5", 1500 * time.Millisecond, true},
		{"surrounding whitespace", " 3 ", 3 * time.Second, true},
		{"http-date in future", now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{"http-date in past clamps to zero", now.Add(-time.Hour).Format(http.TimeFormat), 0, true},
		{"empty", "", 0, false},
		{"negative integer", "-5", 0, false},
		{"negative decimal", "-1.5", 0, false},
		{"explicit plus sign", "+5", 0, false},
		{"NaN", "NaN", 0, false},
		{"Inf", "Inf", 0, false},
		{"exponent", "1e3", 0, false},
		{"hex", "0x10", 0, false},
		{"trailing dot", "2.", 0, false},
		{"leading dot", ".5", 0, false},
		{"garbage", "soon", 0, false},
		{"overflows duration", "99999999999999999999", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tt.in, now)
			if ok != tt.wantOK || got != tt.want {
				t.Fatalf("parseRetryAfter(%q) = (%v, %v), want (%v, %v)", tt.in, got, ok, tt.want, tt.wantOK)
			}
		})
	}
}
