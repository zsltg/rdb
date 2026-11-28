package core

// This file reads the additions of Valkey RDB version 81 (Valkey 9.2). The
// layouts come from rdb.c of Valkey 9.2.0.

import (
	"fmt"

	"github.com/zsltg/rdb/model"
)

// readPathHash reads the body of a path hash (type 23 in Valkey RDB 81 and
// later). The body is a path count. Each path is a string, a field count and
// that many pairs of field and value strings. Valkey refuses a path with no
// fields, a path twice, and a field twice in one path. The errors name the
// key, but not the path or the field, which are data.
//
// Each field of each path counts as one element for the element limit. The
// decoder counts the fields of a path before it reads them. So the count in
// a TooManyElementsError is not exact.
func (dec *Decoder) readPathHash() (map[string]map[string][]byte, error) {
	pathCount, _, err := dec.readLength()
	if err != nil {
		return nil, err
	}
	paths := make(map[string]map[string][]byte, capHint(pathCount))
	for i := uint64(0); i < pathCount; i++ {
		path, err := dec.readString()
		if err != nil {
			return nil, err
		}
		fieldCount, _, err := dec.readLength()
		if err != nil {
			return nil, err
		}
		if fieldCount == 0 {
			return nil, fmt.Errorf("key %q: a path of the path hash has no fields", dec.elementKey)
		}
		if _, ok := paths[string(path)]; ok {
			return nil, fmt.Errorf("key %q: the path hash has a path twice", dec.elementKey)
		}
		if err := dec.countElements(model.PathHashType, fieldCount, false); err != nil {
			return nil, err
		}
		fields := make(map[string][]byte, capHint(fieldCount))
		for j := uint64(0); j < fieldCount; j++ {
			field, err := dec.readString()
			if err != nil {
				return nil, err
			}
			value, err := dec.readString()
			if err != nil {
				return nil, err
			}
			if _, ok := fields[string(field)]; ok {
				return nil, fmt.Errorf("key %q: a path of the path hash has a field twice", dec.elementKey)
			}
			fields[string(field)] = value
		}
		paths[string(path)] = fields
	}
	return paths, nil
}
