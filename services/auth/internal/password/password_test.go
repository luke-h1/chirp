package password

import (
	"errors"
	"testing"
)

var fast = Params{MemoryKiB: 64, Time: 1, Threads: 1, SaltLen: 16, KeyLen: 32}

func TestHashVerify(t *testing.T) {
	hash, err := Hash("correct password", fast)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		pw      string
		encoded string
		want    bool
		wantErr error
	}{
		{"correct password", "correct password", hash, true, nil},
		{"wrong password", "incorrect password", hash, false, nil},
		{"not argon2id", "x", "$2a$10$abc", false, ErrMalformed},
		{"bad params", "x", "$argon2id$v=19$m=x$c2FsdA$a2V5", false, ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Verify(tt.pw, tt.encoded)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}

			if got != tt.want {
				t.Fatalf("Verify = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHashUsesRandomSalt(t *testing.T) {
	a, _ := Hash("same", fast)
	b, _ := Hash("same", fast)
	if a == b {
		t.Fatal("two hashes of the same password are equal")
	}
}
