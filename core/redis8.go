package core

// This file reads the additions of Redis RDB versions 13 to 15 (Redis 8.6 to
// 8.10). The layouts come from rdb.c and rdb.h of Redis 8.10.3. The parser of
// RedisShake (github.com/tair-opensource/RedisShake, MIT License, Copyright (c)
// 2019 Alibaba Inc.) served as a second reference for the same layouts.

import (
	"errors"
	"fmt"

	"github.com/zsltg/rdb/model"
)

// HashTemplateType is the Type of a TooManyElementsError for a hash template
// of Redis RDB 15. Such an error has an empty Key, because a template is not
// a key.
const HashTemplateType = "hash template"

// ErrUnsupportedType is returned, wrapped in an *UnsupportedTypeError, when a
// key has an object type that the decoder does not read.
var ErrUnsupportedType = errors.New("unsupported object type")

// UnsupportedTypeError describes a key with an object type that the decoder
// does not read. The decoder stops at this key, because it cannot know the
// length of the value.
type UnsupportedTypeError struct {
	// Key is the name of the key.
	Key string
	// TypeID is the object type byte in the file.
	TypeID int
	// Name is the name of the type, or empty if the type is unknown.
	Name string
	// Version is the RDB version in the file header.
	Version int
	// Valkey is true if the file header is VALKEY, else it is REDIS.
	Valkey bool
}

// Error returns the message of the error.
func (e *UnsupportedTypeError) Error() string {
	server := "Redis"
	if e.Valkey {
		server = "Valkey"
	}
	if e.Name != "" {
		return fmt.Sprintf("%s: key %q has the %s type (object type %d) of %s RDB version %d, which the decoder does not read",
			ErrUnsupportedType, e.Key, e.Name, e.TypeID, server, e.Version)
	}
	return fmt.Sprintf("%s: key %q has the unknown object type %d in %s RDB version %d",
		ErrUnsupportedType, e.Key, e.TypeID, server, e.Version)
}

// Unwrap lets errors.Is match ErrUnsupportedType.
func (e *UnsupportedTypeError) Unwrap() error {
	return ErrUnsupportedType
}

// unsupportedType returns the error for a key of type flag.
func (dec *Decoder) unsupportedType(key string, flag byte) error {
	name := ""
	if flag == typeArray && !dec.valkey {
		name = "array"
	}
	return &UnsupportedTypeError{Key: key, TypeID: int(flag), Name: name, Version: dec.rdbVersion, Valkey: dec.valkey}
}

// maxValkeyType is the largest object type of Valkey RDB version 80. Valkey
// gives the ids above it other meanings than Redis does. Valkey RDB 81 adds
// the path hash with id typePathHash.
const maxValkeyType = typeHash2

// knownType reports whether flag is an object type that the RDB version of the
// file can hold and that the decoder reads. A type id can mean different
// things in different versions. For example, Redis 8.8 reserves id 29 for a
// type that release builds do not write, and Redis 8.10 uses id 29 for a hash
// template. So the decoder accepts an id only in the versions that define it.
func (dec *Decoder) knownType(flag byte) bool {
	if flag == 6 || flag == 8 { // 6: module type of 4.0 release candidates, 8: unused
		return false
	}
	if dec.valkey {
		return flag <= maxValkeyType || (flag == typePathHash && dec.rdbVersion >= 81)
	}
	switch {
	case flag <= typeHashListPackWithHfe:
		return true
	case flag == typeStreamListPacks4:
		return dec.rdbVersion >= 13
	case flag == typeStreamListPacks5:
		return dec.rdbVersion >= 14
	case flag >= typeHashTmplLp && flag <= typeHashTmplArrayRef:
		return dec.rdbVersion >= 15
	}
	return false
}

// skipKeyMeta skips the body of opcode 243 in Redis RDB 13 and later. The
// body holds module metadata of the next key: a class count, then for each
// class a 4-byte class spec and module data that ends with a module EOF.
func (dec *Decoder) skipKeyMeta() error {
	classes, _, err := dec.readLength()
	if err != nil {
		return err
	}
	h := moduleTypeHandlerImpl{dec: dec}
	spec := make([]byte, 4)
	for i := uint64(0); i < classes; i++ {
		if err := dec.readFull(spec); err != nil {
			return err
		}
		if _, err := skipModuleAuxData(h, 0); err != nil {
			return err
		}
	}
	return nil
}

// readHashTemplate reads the body of opcode 242 in Redis RDB 15 and later:
// the template id, the field count and the field names.
func (dec *Decoder) readHashTemplate() error {
	id, _, err := dec.readLength()
	if err != nil {
		return err
	}
	count, _, err := dec.readLength()
	if err != nil {
		return err
	}
	if count == 0 {
		return fmt.Errorf("hash template %d has no fields", id)
	}
	if _, ok := dec.hashTemplates[id]; ok {
		return fmt.Errorf("hash template %d is in the file twice", id)
	}
	// A template is not a key, but its field names stay in memory for the
	// whole parse. So the element limit applies to it before the names load.
	if dec.maxElements > 0 && count > dec.maxElements {
		return &TooManyElementsError{Type: HashTemplateType, Count: count, Limit: int(dec.maxElements), Exact: true}
	}
	fields, err := dec.readStrings(count)
	if err != nil {
		return err
	}
	if dec.hashTemplates == nil {
		dec.hashTemplates = make(map[uint64][][]byte)
	}
	dec.hashTemplates[id] = fields
	return nil
}

// readStrings reads count strings.
func (dec *Decoder) readStrings(count uint64) ([][]byte, error) {
	out := make([][]byte, 0, capHint(count))
	for i := uint64(0); i < count; i++ {
		s, err := dec.readString()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// template returns the field names of the template with the id.
func (dec *Decoder) template(id uint64) ([][]byte, error) {
	fields, ok := dec.hashTemplates[id]
	if !ok {
		return nil, fmt.Errorf("hash refers to the hash template %d, which is not in the file", id)
	}
	return fields, nil
}

// readTemplateHash reads a hash that a template encodes (types 29 to 32). A
// REF type stores only the values and refers to a template of opcode 242. The
// other two types carry the field names themselves, as in a DUMP payload.
func (dec *Decoder) readTemplateHash(flag byte) (map[string][]byte, error) {
	var fields [][]byte
	var err error
	switch flag {
	case typeHashTmplArrayRef:
		id, _, err := dec.readLength()
		if err != nil {
			return nil, err
		}
		if fields, err = dec.template(id); err != nil {
			return nil, err
		}
	case typeHashTmplLp, typeHashTmplArray:
		if fields, err = dec.readTemplateFields(); err != nil {
			return nil, err
		}
	}
	var values [][]byte
	if flag == typeHashTmplLp || flag == typeHashTmplLpRef {
		var id int64
		id, values, err = dec.readTemplateListPack()
		if err != nil {
			return nil, err
		}
		if flag == typeHashTmplLpRef {
			if id < 0 {
				return nil, fmt.Errorf("hash template id %d is negative", id)
			}
			if fields, err = dec.template(uint64(id)); err != nil {
				return nil, err
			}
		}
	}
	if err = dec.countElements(model.HashType, uint64(len(fields)), true); err != nil {
		return nil, err
	}
	if values == nil {
		if values, err = dec.readStrings(uint64(len(fields))); err != nil {
			return nil, err
		}
	}
	if len(values) != len(fields) {
		return nil, fmt.Errorf("template hash has %d values for %d fields", len(values), len(fields))
	}
	m := make(map[string][]byte, len(fields))
	for i, f := range fields {
		m[string(f)] = values[i]
	}
	return m, nil
}

// readTemplateFields reads the field names of a self-contained template hash.
// The first length tells the layout: 0 is one listpack of names, 1 is a count
// and the names as strings.
func (dec *Decoder) readTemplateFields() ([][]byte, error) {
	format, _, err := dec.readLength()
	if err != nil {
		return nil, err
	}
	switch format {
	case 0:
		buf, err := dec.readString()
		if err != nil {
			return nil, err
		}
		return dec.listPackStrings(buf)
	case 1:
		count, _, err := dec.readLength()
		if err != nil {
			return nil, err
		}
		return dec.readStrings(count)
	}
	return nil, fmt.Errorf("unknown field layout %d of a template hash", format)
}

// readTemplateListPack reads the listpack of a TMPL_LP hash. Its first entry is
// the template id, and the other entries are the values in field order.
func (dec *Decoder) readTemplateListPack() (int64, [][]byte, error) {
	buf, err := dec.readString()
	if err != nil {
		return 0, nil, err
	}
	cursor := 0
	size := readListPackLength(buf, &cursor)
	if size < 1 {
		return 0, nil, errors.New("template listpack is empty")
	}
	if err := checkCount(int64(size), len(buf)); err != nil {
		return 0, nil, err
	}
	id, err := dec.readListPackEntryAsInt(buf, &cursor)
	if err != nil {
		return 0, nil, fmt.Errorf("template listpack: first entry: %v", err)
	}
	values := make([][]byte, 0, size-1)
	for i := 1; i < size; i++ {
		v, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return 0, nil, err
		}
		values = append(values, v)
	}
	return id, values, nil
}

// listPackStrings returns each entry of a listpack as a string.
func (dec *Decoder) listPackStrings(buf []byte) ([][]byte, error) {
	cursor := 0
	size := readListPackLength(buf, &cursor)
	if err := checkCount(int64(size), len(buf)); err != nil {
		return nil, err
	}
	out := make([][]byte, 0, size)
	for i := 0; i < size; i++ {
		v, err := dec.readListPackEntryAsString(buf, &cursor)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
