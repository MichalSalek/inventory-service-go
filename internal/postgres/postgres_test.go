package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestTellsAnOutageFromABadMessage(t *testing.T) {
	answer := func(code string) error { return fmt.Errorf("reserve: %w", &pgconn.PgError{Code: code}) }
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"connection failure":     {answer("08006"), true},
		"server shutting down":   {answer("57P01"), true},
		"too many connections":   {answer("53300"), true},
		"disk full":              {answer("53100"), true},
		"out of memory":          {answer("53200"), true},
		"read-only after a move": {answer("25006"), true},
		"password being changed": {answer("28P01"), true},
		"database not there yet": {answer("3D000"), true},
		"deadlock":               {answer("40P01"), true},
		"no answer in time":      {fmt.Errorf("reserve: %w", context.DeadlineExceeded), true},
		"unique violation":       {answer("23505"), false},
		"check violation":        {answer("23514"), false},
		"syntax error":           {answer("42601"), false},
		"a bug":                  {errors.New("nil map"), false},
	} {
		if got := IsTransient(c.err); got != c.want {
			t.Errorf("%s: transient %v, want %v", name, got, c.want)
		}
	}
}
