// Package parser is interface for parser
package parser

import (
	"github.com/zsltg/rdb/core"
	"github.com/zsltg/rdb/model"
)

const (
	// StringType is redis string
	StringType = model.StringType
	// ListType is redis list
	ListType = model.ListType
	// SetType is redis set
	SetType = model.SetType
	// HashType is redis hash
	HashType = model.HashType
	// ZSetType is redis sorted set
	ZSetType = model.ZSetType
	// PathHashType is the Valkey path hash
	PathHashType = model.PathHashType
	// AuxType is redis metadata key-value pair
	AuxType = model.AuxType
	// DBSizeType is for RDB_OPCODE_RESIZEDB
	DBSizeType = model.DBSizeType
	// StreamType is for redis stream
	StreamType = model.StreamType
)

type (
	// RedisObject is interface for a redis object
	RedisObject = model.RedisObject
	// StringObject stores a string object
	StringObject = model.StringObject
	// ListObject stores a list object
	ListObject = model.ListObject
	// SetObject stores a set object
	SetObject = model.SetObject
	// HashObject stores a hash object
	HashObject = model.HashObject
	// PathHashObject stores a Valkey path hash object
	PathHashObject = model.PathHashObject
	// ZSetObject stores a sorted set object
	ZSetObject = model.ZSetObject
	// StreamObject stores a redis stream object
	StreamObject = model.StreamObject
	// AuxObject stores redis metadata
	AuxObject = model.AuxObject
	// DBSizeObject stores db size metadata
	DBSizeObject = model.DBSizeObject
	// TooManyElementsError is the error of a key over the limit set with WithMaxElements
	TooManyElementsError = core.TooManyElementsError
)

var (
	// NewDecoder creates a new RDB decoder
	NewDecoder = core.NewDecoder
	// ErrTooManyElements matches the error of a key over the limit set with WithMaxElements
	ErrTooManyElements = core.ErrTooManyElements
	// ErrCompressedRDB matches the error for a Valkey RDB with whole-file compression
	ErrCompressedRDB = core.ErrCompressedRDB
)
