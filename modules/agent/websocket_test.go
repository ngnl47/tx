package agent

import (
	"net/http/httptest"
	"testing"
)

func TestValidateWebSocketOptionsAcceptsExactOrigins(t *testing.T) {
	t.Parallel()

	options := WebSocketOptions{AllowedOrigins: []string{
		"http://127.0.0.1:5173",
		"https://debug.example.com",
	}}
	if err := validateWebSocketOptions(options); err != nil {
		t.Fatalf("validate exact origins: %v", err)
	}
}

func TestValidateWebSocketOptionsRejectsWildcardAndIncompleteOrigins(t *testing.T) {
	t.Parallel()

	tests := []string{
		"*",
		"https://*.example.com",
		"127.0.0.1:5173",
		"ftp://debug.example.com",
		"https://debug.example.com/path",
	}
	for _, origin := range tests {
		origin := origin
		t.Run(origin, func(t *testing.T) {
			t.Parallel()
			if err := validateWebSocketOptions(WebSocketOptions{AllowedOrigins: []string{origin}}); err == nil {
				t.Fatalf("expected origin %q to be rejected", origin)
			}
		})
	}
}

func TestWebSocketOriginCheck(t *testing.T) {
	check, err := (WebSocketOptions{AllowedOrigins: []string{"https://[::1]:8443"}}).OriginCheck()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		origin  string
		allowed bool
	}{
		{"", true}, {"https://GAME.example", true}, {"https://[::1]:8443", true},
		{"http://[::1]:8443", false}, {"https://game.example:8080", false}, {"https://game.example/forged", false},
	} {
		r := httptest.NewRequest("GET", "https://game.example/", nil)
		r.Header.Set("Origin", tc.origin)
		if got := check(r); got != tc.allowed {
			t.Errorf("Origin %q = %v, want %v", tc.origin, got, tc.allowed)
		}
	}
}
