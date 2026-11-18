package auto

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCheckJoinToken(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	tok, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow)
	if err != nil {
		t.Fatal(err)
	}
	id, secret, _ := ParseJoinToken(tok)
	wrongSecret := id + "." + strings.Repeat("0", 32)
	if wrongSecret == tok {
		t.Fatal("test token collides")
	}

	cases := []struct {
		name  string
		token string
		node  string
		now   time.Time
		bad   bool
	}{
		{"its node", tok, "vps", testNow.Add(time.Minute), false},
		{"any node", tok, "", testNow.Add(time.Minute), false},
		{"another node", tok, "witness", testNow.Add(time.Minute), true},
		{"expired", tok, "vps", testNow.Add(2 * time.Hour), true},
		{"expired exactly at its end", tok, "", testNow.Add(time.Hour), true},
		{"wrong secret", wrongSecret, "vps", testNow, true},
		{"unknown id", "deadbeef." + secret, "vps", testNow, true},
		{"malformed", "not-a-token", "vps", testNow, true},
		{"empty", "", "", testNow, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckJoinToken(cfg, c.token, c.node, c.now)
			if c.bad && !errors.Is(err, ErrBadJoinToken) {
				t.Fatalf("err = %v, want ErrBadJoinToken", err)
			}
			if !c.bad && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
		})
	}

	// Checking never consumes the token.
	before, _ := LoadEnrolment(cfg.Auto.Dir)
	for i := 0; i < 3; i++ {
		if err := CheckJoinToken(cfg, tok, "vps", testNow); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := LoadEnrolment(cfg.Auto.Dir)
	if len(before.Tokens) != 1 || len(after.Tokens) != 1 || len(after.Enrolled) != 0 {
		t.Fatalf("state changed: before %+v after %+v", before, after)
	}
	issued := 0
	err = ConsumeJoinToken(cfg, tok, "vps", "r", testNow, func() (string, error) { issued++; return "01", nil })
	if err != nil || issued != 1 {
		t.Fatalf("consume after check: %v (issued %d)", err, issued)
	}
	if err := CheckJoinToken(cfg, tok, "vps", testNow); !errors.Is(err, ErrBadJoinToken) {
		t.Errorf("a consumed token still checks out: %v", err)
	}
}
