package version

import "testing"

func TestString(t *testing.T) {
	Version, Commit = "1.2.3", "abc"
	if got, want := String(), "1.2.3 (abc)"; got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}
