package dberr

import "errors"

// 跨层统一哨兵错误，供各层区分元数据、数据不变量、能力不支持与事务状态异常
var (
	ErrTableNotFound      = errors.New("table not found")
	ErrTableAlreadyExists = errors.New("table already exists")
	ErrColumnNotFound     = errors.New("column not found")
	ErrColumnAlreadyExist = errors.New("column already exists")
	ErrIndexNotFound      = errors.New("index not found")
	ErrIndexAlreadyExists = errors.New("index already exists")
	ErrRowNotFound        = errors.New("row not found")
	ErrDuplicateKey       = errors.New("duplicate key violation")
	ErrNotNullViolation   = errors.New("not null constraint violation")
	ErrTypeMismatch       = errors.New("data type mismatch")
	ErrSchemaMismatch     = errors.New("row does not match table schema")
	ErrSchemaConflict     = errors.New("incompatible schema version")
	ErrUnsupportedOp      = errors.New("unsupported index or storage capability")
	ErrTxnAborted         = errors.New("transaction is aborted; rollback required")
	ErrTxnClosed          = errors.New("transaction is already closed")
	ErrTxnConflict        = errors.New("transaction conflict")
	ErrArenaClosed        = errors.New("page arena is closed")
	ErrInvalidPage        = errors.New("invalid page reference")
	ErrCommitUncertain    = errors.New("commit outcome uncertain")
)
