package pgwire

import (
	"errors"

	"github.com/lainniay/godb/cmd/godb/internal/session"
	"github.com/lainniay/godb/internal/dberr"
)

var (
	errFrameLength = errors.New("invalid PostgreSQL message length")
	errResultLimit = errors.New("query result exceeds PostgreSQL message limits")
)

func sqlState(err error) string {
	for _, entry := range []struct {
		target error
		state  string
	}{
		{session.ErrBroken, "57P01"},
		{dberr.ErrCommitUncertain, "57P01"},
		{dberr.ErrTxnAborted, "25P02"},
		{dberr.ErrTxnClosed, "25000"},
		{dberr.ErrTxnConflict, "40001"},
		{dberr.ErrSchemaConflict, "40001"},
		{dberr.ErrDuplicateKey, "23505"},
		{dberr.ErrNotNullViolation, "23502"},
		{dberr.ErrTableNotFound, "42P01"},
		{dberr.ErrTableAlreadyExists, "42P07"},
		{dberr.ErrIndexNotFound, "42704"},
		{dberr.ErrIndexAlreadyExists, "42P07"},
		{dberr.ErrColumnNotFound, "42703"},
		{dberr.ErrColumnAlreadyExist, "42701"},
		{dberr.ErrRowNotFound, "02000"},
		{dberr.ErrTypeMismatch, "42804"},
		{dberr.ErrSchemaMismatch, "42804"},
		{dberr.ErrUnsupportedOp, "0A000"},
		{dberr.ErrArenaClosed, "55000"},
		{dberr.ErrInvalidPage, "XX001"},
		{errResultLimit, "54000"},
	} {
		if errors.Is(err, entry.target) {
			return entry.state
		}
	}
	return "XX000"
}
