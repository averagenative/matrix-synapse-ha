package postgres

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

// The expected verifier was computed independently (Python hashlib and hmac)
// from RFC 7677's example password and salt.
const pencilVerifier = "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU="

func TestSCRAMVerifierKnownVector(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	got, err := scramVerifier("pencil", salt, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if got != pencilVerifier {
		t.Fatalf("verifier = %s\nwant       %s", got, pencilVerifier)
	}
}

func TestSCRAMRoundTrip(t *testing.T) {
	v, err := SCRAMVerifier("s3cret-Pass")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(v, "SCRAM-SHA-256$4096:") || strings.Contains(v, "s3cret") {
		t.Fatalf("verifier %q", v)
	}
	ok, err := VerifySCRAM(v, "s3cret-Pass")
	if err != nil || !ok {
		t.Fatalf("VerifySCRAM(own verifier) = %v, %v", ok, err)
	}
	if ok, _ := VerifySCRAM(v, "other"); ok {
		t.Fatal("a wrong password verified")
	}
	v2, _ := SCRAMVerifier("s3cret-Pass")
	if v == v2 {
		t.Fatal("two verifiers share a salt")
	}
	if ok, err := VerifySCRAM(pencilVerifier, "pencil"); !ok || err != nil {
		t.Fatalf("known vector: %v, %v", ok, err)
	}
}

func TestVerifySCRAMRejectsOtherFormats(t *testing.T) {
	for _, s := range []string{"md5c2d0e0ef1e2b0d0bfb1f6e47a1e7e7e1", "", "plain", "SCRAM-SHA-256$x:y$z"} {
		if _, err := VerifySCRAM(s, "pw"); err == nil {
			t.Errorf("VerifySCRAM(%q) gave no error", s)
		} else if strings.HasPrefix(s, "md5") && !errors.Is(err, ErrNotSCRAM) {
			t.Errorf("md5 hash: error %v, want ErrNotSCRAM", err)
		}
	}
}
