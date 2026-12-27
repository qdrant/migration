//go:build !no_pg

package cmd

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func Test_pgStructValues(t *testing.T) {
	tests := []struct {
		name     string
		oid      uint32
		text     string
		expected string
	}{
		{name: "numeric", oid: pgtype.NumericOID, text: "19.99", expected: "19.99"},
		{name: "negative numeric", oid: pgtype.NumericOID, text: "-0.05", expected: "-0.05"},
		{name: "time", oid: pgtype.TimeOID, text: "13:45:30", expected: "13:45:30.000000"},
		{name: "interval", oid: pgtype.IntervalOID, text: "2 days 01:00:00", expected: "2 day 01:00:00"},
	}
	typeMap := pgtype.NewMap()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Decode the value the same way pgx.RowToMap does.
			dt, ok := typeMap.TypeForOID(tt.oid)
			if !ok {
				t.Fatalf("no type for OID %d", tt.oid)
			}
			val, err := dt.Codec.DecodeValue(typeMap, tt.oid, pgtype.TextFormatCode, []byte(tt.text))
			if err != nil {
				t.Fatalf("decode %q: %v", tt.text, err)
			}

			if got := sanitizeValue(val); got != tt.expected {
				t.Errorf("sanitizeValue() got = %v, expected %v", got, tt.expected)
			}
			if got := keyToString(val); got != tt.expected {
				t.Errorf("keyToString() got = %v, expected %v", got, tt.expected)
			}
		})
	}
}
