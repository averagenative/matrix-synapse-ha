package auto

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestMintAndConsumeJoinToken(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	tok, exp, err := MintJoinToken(cfg, "vps", time.Hour, testNow)
	if err != nil {
		t.Fatal(err)
	}
	id, secret, err := ParseJoinToken(tok)
	if err != nil {
		t.Fatalf("a minted token does not parse: %v", err)
	}
	if len(id) != 8 || len(secret) != 32 {
		t.Errorf("token %q: id %d digits, secret %d digits", tok, len(id), len(secret))
	}
	if want := testNow.Add(time.Hour); !exp.Equal(want) {
		t.Errorf("expires = %s, want %s", exp, want)
	}

	// The state holds the hash, never the secret, and is private.
	raw, err := os.ReadFile(Path(cfg.Auto.Dir, FileEnrolment))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) {
		t.Error("enrolment.yaml holds the token secret in clear")
	}
	if !strings.Contains(string(raw), hashSecret(secret)) {
		t.Error("enrolment.yaml does not hold the secret's hash")
	}
	if got := mode(t, Path(cfg.Auto.Dir, FileEnrolment)); got != 0o600 {
		t.Errorf("enrolment.yaml mode = %04o, want 0600", got)
	}

	var issued int
	issue := func() (string, error) { issued++; return "ab12", nil }
	if err := ConsumeJoinToken(cfg, tok, "vps", "100.64.0.2:1234", testNow.Add(time.Minute), issue); err != nil {
		t.Fatal(err)
	}
	if issued != 1 {
		t.Errorf("issue ran %d times", issued)
	}
	st, err := LoadEnrolment(cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Tokens) != 0 {
		t.Errorf("a used token is still stored: %+v", st.Tokens)
	}
	got, ok := st.LastEnrolment("vps")
	if !ok || got.Serial != "ab12" || got.Remote != "100.64.0.2:1234" || !got.At.Equal(testNow.Add(time.Minute)) {
		t.Errorf("enrolment record = %+v, %v", got, ok)
	}
	if _, ok := st.LastEnrolment("witness"); ok {
		t.Error("an enrolment is recorded for a node that never enrolled")
	}

	// One use only.
	err = ConsumeJoinToken(cfg, tok, "vps", "", testNow.Add(time.Minute), issue)
	if !errors.Is(err, ErrBadJoinToken) {
		t.Errorf("second use: %v, want ErrBadJoinToken", err)
	}
	if issued != 1 {
		t.Error("issue ran for a used token")
	}
}

func TestConsumeJoinTokenRefusals(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	tok, exp, err := MintJoinToken(cfg, "vps", time.Hour, testNow)
	if err != nil {
		t.Fatal(err)
	}
	id, secret, _ := ParseJoinToken(tok)
	wrongSecret := id + "." + strings.Repeat("0", 32)
	wrongID := "00000000." + secret
	for _, tt := range []struct {
		name, token, node string
		now               time.Time
	}{
		{"another node", tok, "witness", testNow},
		{"wrong secret", wrongSecret, "vps", testNow},
		{"unknown id", wrongID, "vps", testNow},
		{"malformed", "not-a-token", "vps", testNow},
		{"empty", "", "vps", testNow},
		{"expired", tok, "vps", exp},
		{"long expired", tok, "vps", exp.Add(time.Hour)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ran := false
			err := ConsumeJoinToken(cfg, tt.token, tt.node, "", tt.now, func() (string, error) { ran = true; return "1", nil })
			if !errors.Is(err, ErrBadJoinToken) {
				t.Errorf("err = %v, want ErrBadJoinToken", err)
			}
			if ran {
				t.Error("a certificate was issued for an unusable token")
			}
		})
	}
	// None of the failures used the token up.
	if err := ConsumeJoinToken(cfg, tok, "vps", "", testNow, func() (string, error) { return "1", nil }); err != nil {
		t.Errorf("the token no longer works after refused attempts: %v", err)
	}
}

func TestConsumeJoinTokenIssueErrorLeavesTokenUnused(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	tok, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("signing failed")
	err = ConsumeJoinToken(cfg, tok, "vps", "", testNow, func() (string, error) { return "", boom })
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the issue error", err)
	}
	st, _ := LoadEnrolment(cfg.Auto.Dir)
	if len(st.Tokens) != 1 || len(st.Enrolled) != 0 {
		t.Fatalf("state after a failed issue = %+v, want the token pending and nothing enrolled", st)
	}
	if err := ConsumeJoinToken(cfg, tok, "vps", "", testNow, func() (string, error) { return "7", nil }); err != nil {
		t.Errorf("retry after a failed issue: %v", err)
	}
}

func TestMintJoinTokenReplacesPendingToken(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	first, _, _ := MintJoinToken(cfg, "vps", time.Hour, testNow)
	witness, _, _ := MintJoinToken(cfg, "witness", time.Hour, testNow)
	second, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("two mints gave the same token")
	}
	st, _ := LoadEnrolment(cfg.Auto.Dir)
	if len(st.Tokens) != 2 {
		t.Fatalf("%d tokens stored, want one for vps and one for witness: %+v", len(st.Tokens), st.Tokens)
	}
	issue := func() (string, error) { return "1", nil }
	if err := ConsumeJoinToken(cfg, first, "vps", "", testNow, issue); !errors.Is(err, ErrBadJoinToken) {
		t.Errorf("the replaced token still works: %v", err)
	}
	if err := ConsumeJoinToken(cfg, second, "vps", "", testNow, issue); err != nil {
		t.Errorf("the new token: %v", err)
	}
	if err := ConsumeJoinToken(cfg, witness, "witness", "", testNow, issue); err != nil {
		t.Errorf("the witness's token was lost when vps's was replaced: %v", err)
	}
}

func TestMintJoinTokenPrunesExpired(t *testing.T) {
	cfg := testConfig(t, "home")
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	if _, _, err := MintJoinToken(cfg, "witness", time.Minute, testNow); err != nil {
		t.Fatal(err)
	}
	if _, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	st, _ := LoadEnrolment(cfg.Auto.Dir)
	if len(st.Tokens) != 1 || st.Tokens[0].NodeID != "vps" {
		t.Errorf("tokens = %+v, want only vps's: the expired one is dropped", st.Tokens)
	}
}

func TestMintJoinTokenRefusals(t *testing.T) {
	cfg := testConfig(t, "home")
	if _, _, err := MintJoinToken(cfg, "vps", time.Hour, testNow); err == nil || !strings.Contains(err.Error(), "issuing node") {
		t.Fatalf("mint without a CA key: %v", err)
	}
	if err := Init(cfg, testNow); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, node string
		ttl        time.Duration
		want       string
	}{
		{"unknown node", "stranger", time.Hour, "not listed"},
		{"this node", "home", time.Hour, "this node"},
		{"zero ttl", "vps", 0, "168 hours"},
		{"negative ttl", "vps", -time.Hour, "168 hours"},
		{"ttl over a week", "vps", 7*24*time.Hour + time.Second, "168 hours"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := MintJoinToken(cfg, tt.node, tt.ttl, testNow)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want one containing %q", err, tt.want)
			}
		})
	}
	if _, _, err := MintJoinToken(cfg, "vps", 7*24*time.Hour, testNow); err != nil {
		t.Errorf("a ttl of exactly a week: %v", err)
	}
}

func TestParseJoinToken(t *testing.T) {
	good := "0123abcd." + strings.Repeat("f", 32)
	for _, tt := range []struct {
		in      string
		wantErr bool
	}{
		{good, false},
		{"  " + good + "\n", false},
		{"", true},
		{"0123abcd", true},
		{"0123abc." + strings.Repeat("f", 32), true},
		{"0123abcd." + strings.Repeat("f", 31), true},
		{"0123abcd." + strings.Repeat("f", 33), true},
	} {
		id, secret, err := ParseJoinToken(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("ParseJoinToken(%q) error = %v", tt.in, err)
		}
		if err == nil && (id != "0123abcd" || secret != strings.Repeat("f", 32)) {
			t.Errorf("ParseJoinToken(%q) = %q, %q", tt.in, id, secret)
		}
	}
}

func TestLoadEnrolmentMissingAndBroken(t *testing.T) {
	dir := t.TempDir()
	st, err := LoadEnrolment(dir)
	if err != nil || len(st.Tokens) != 0 || len(st.Enrolled) != 0 {
		t.Fatalf("missing file: %+v, %v", st, err)
	}
	if err := os.WriteFile(Path(dir, FileEnrolment), []byte("tokens: [unclosed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadEnrolment(dir); err == nil {
		t.Fatal("a broken enrolment.yaml was accepted")
	}
}

func TestLastEnrolmentIsTheLatest(t *testing.T) {
	st := EnrolmentState{Enrolled: []EnrolledMember{
		{NodeID: "vps", At: testNow.Add(2 * time.Hour), Serial: "new"},
		{NodeID: "vps", At: testNow, Serial: "old"},
		{NodeID: "witness", At: testNow.Add(time.Hour), Serial: "w"},
	}}
	if got, _ := st.LastEnrolment("vps"); got.Serial != "new" {
		t.Errorf("LastEnrolment(vps) = %+v", got)
	}
}
