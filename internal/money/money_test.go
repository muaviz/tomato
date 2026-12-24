package money

import (
	"encoding/json"
	"testing"
)

func TestParseAndFormat(t *testing.T) {
	valid := []struct {
		raw  string
		want int64
		fmt  string
	}{
		{"0", 0, "0"},
		{"250", 25000, "250"},
		{"19.9", 1990, "19.90"},
		{"19.99", 1999, "19.99"},
		{"9999999999.99", MaxCents, "9999999999.99"},
	}
	for _, tc := range valid {
		got, err := ParseCents(tc.raw)
		if err != nil {
			t.Fatalf("ParseCents(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("ParseCents(%q) = %d, want %d", tc.raw, got, tc.want)
		}
		if s := Format(got); s != tc.fmt {
			t.Fatalf("Format(%d) = %q, want %q", got, s, tc.fmt)
		}
	}

	invalid := []string{"", "-1", "10.999", "1e2", "10000000000.00", "abc", "+5", " 5"}
	for _, raw := range invalid {
		if _, err := ParseCents(raw); err == nil {
			t.Fatalf("ParseCents(%q) expected error", raw)
		}
	}
}

func TestAmountJSON(t *testing.T) {
	var a Amount
	if err := json.Unmarshal([]byte(`250`), &a); err != nil || a.Cents != 25000 {
		t.Fatalf("unmarshal int failed: a=%+v err=%v", a, err)
	}
	if err := json.Unmarshal([]byte(`"19.95"`), &a); err != nil || a.Cents != 1995 {
		t.Fatalf("unmarshal string failed: a=%+v err=%v", a, err)
	}
	b, err := json.Marshal(a)
	if err != nil || string(b) != "19.95" {
		t.Fatalf("marshal = %s, err=%v", b, err)
	}
	for _, bad := range []string{`null`, `true`, `{}`, `-10`, `1.234`} {
		if err := json.Unmarshal([]byte(bad), &a); err == nil {
			t.Fatalf("expected error unmarshaling %s", bad)
		}
	}
}
