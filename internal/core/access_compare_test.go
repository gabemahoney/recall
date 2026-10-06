package core

// Scope: the admin-secret comparison (adminSecretMatches, access.go;
// SR-11.2). In-package because the comparison is unexported and because
// its presence clauses guard cases the gate never reaches (an unset
// secret, nothing declared). Cover: equal values; unequal values of the
// same length; values one shorter, one longer and far shorter or longer
// than the secret; nothing declared against a set secret; and an unset
// secret against nothing declared and against a declaration. Correctness
// only: no timing assertions.
//
// Values are generated at run time with crypto/rand (this package cannot
// import testkit, which imports core) and never appear in a subtest name
// or failure message.
//
// Not here: the gate's precedence over deployments, admin states and
// declarations (access_precedence_test.go).

import (
	"crypto/rand"
	"encoding/base64"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// strongAdminValueC returns a fresh strong admin value: 32 random bytes
// in unpadded URL-safe base64.
func strongAdminValueC(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func TestAdminSecretMatches(t *testing.T) {
	t.Parallel()
	v := strongAdminValueC(t)
	secret := config.ClassifyAdminSecret(v).Secret()
	if !secret.IsSet() {
		t.Fatal("premise: the generated value does not classify present")
	}
	other := strongAdminValueC(t)
	if other == v || len(other) != len(v) {
		t.Fatal("premise: the second value is not a different value of the same length")
	}

	cases := []struct {
		name   string
		secret config.Secret
		caller CallerDeclaration
		want   bool
	}{
		{"equal", secret, DeclareCaller(v), true},
		{"equal, separately built copy", secret, DeclareCaller(string([]byte(v))), true},
		{"unequal, same length", secret, DeclareCaller(other), false},
		{"one shorter (a prefix)", secret, DeclareCaller(v[:len(v)-1]), false},
		{"one longer (the secret as a prefix)", secret, DeclareCaller(v + v[:1]), false},
		{"one character", secret, DeclareCaller(v[:1]), false},
		{"twice the secret", secret, DeclareCaller(v + v), false},
		{"set secret, nothing declared", secret, CallerDeclaration{}, false},
		{"unset secret, nothing declared", config.Secret{}, CallerDeclaration{}, false},
		{"unset secret, a value declared", config.Secret{}, DeclareCaller(v), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := adminSecretMatches(tc.secret, tc.caller); got != tc.want {
				t.Errorf("adminSecretMatches = %v, want %v", got, tc.want)
			}
		})
	}
}
