package money

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/danielgtaylor/huma/v2"
)

const MaxCents int64 = 999999999999 // 9,999,999,999.99

var amountPattern = regexp.MustCompile(`^\d+(\.\d{1,2})?$`)

// Amount represents an exact decimal currency value stored as integer minor units (cents/paise).
// It implements huma.SchemaProvider so OpenAPI accepts both JSON numbers (250, 19.99) and strings ("19.99").
type Amount struct {
	Cents int64
}

func ParseCents(raw string) (int64, error) {
	if raw == "" || !amountPattern.MatchString(raw) {
		return 0, errors.New("amount must be a non-negative decimal with at most 2 decimal places")
	}
	intPart, fracPart, hasFrac := strings.Cut(raw, ".")
	if hasFrac && len(fracPart) == 1 {
		fracPart += "0"
	}
	whole, err := strconv.ParseInt(intPart, 10, 64)
	if err != nil {
		return 0, errors.New("amount overflow")
	}
	if whole > MaxCents/100 {
		return 0, errors.New("amount exceeds maximum allowed value")
	}
	var frac int64
	if hasFrac {
		frac, err = strconv.ParseInt(fracPart, 10, 64)
		if err != nil {
			return 0, errors.New("invalid fractional amount")
		}
	}
	cents := whole*100 + frac
	if cents > MaxCents {
		return 0, errors.New("amount exceeds maximum allowed value")
	}
	return cents, nil
}

func Format(cents int64) string {
	if cents%100 == 0 {
		return strconv.FormatInt(cents/100, 10)
	}
	return fmt.Sprintf("%d.%02d", cents/100, cents%100)
}

func (a Amount) MarshalJSON() ([]byte, error) {
	return []byte(Format(a.Cents)), nil
}

func (a *Amount) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return errors.New("amount is required")
	}
	var raw string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &raw); err != nil {
			return errors.New("invalid amount string")
		}
	} else {
		// Reject booleans, objects, arrays, and non-numeric literals.
		var num json.Number
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&num); err != nil {
			return errors.New("amount must be a number or numeric string")
		}
		raw = num.String()
	}
	cents, err := ParseCents(raw)
	if err != nil {
		return err
	}
	a.Cents = cents
	return nil
}

func (Amount) Schema(_ huma.Registry) *huma.Schema {
	return &huma.Schema{
		AnyOf: []*huma.Schema{
			{Type: huma.TypeNumber},
			{Type: huma.TypeString},
		},
	}
}
