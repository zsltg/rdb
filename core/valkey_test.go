package core

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/zsltg/rdb/model"
)

// The dumps in ../cases/valkey_9_2*.rdb come from Valkey 9.2.0.
// ../cases/redis8_valkey9.sh lists the commands that made them.

func TestParseValkey92Dump(t *testing.T) {
	keys := append([]dumpKey{
		// Valkey writes a hash with a field TTL as type 22 in both encodings.
		{"hash:lpttl", model.HashExEncoding, map[string]string{"f1": "v1", "f2": "v2"}},
	}, commonKeys...)
	objs := parseCase(t, "valkey_9_2.rdb")
	if len(objs) != len(keys) {
		t.Errorf("got %d keys, want %d", len(objs), len(keys))
	}
	for _, k := range keys {
		t.Run(k.key, func(t *testing.T) {
			checkKey(t, objs, k)
		})
	}
	t.Run("field expiration", func(t *testing.T) {
		tests := []struct {
			key    string
			field  string
			others []string
		}{
			{"hash:lpttl", "f1", []string{"f2"}},
			{"hash:htttl", "f2", []string{"f1", "f3"}},
		}
		for _, tt := range tests {
			exp := objs[tt.key].(*model.HashObject).FieldExpirations
			if exp[tt.field] == 0 {
				t.Errorf("%s: field %s has no expiration: %v", tt.key, tt.field, exp)
			}
			for _, f := range tt.others {
				if exp[f] != 0 {
					t.Errorf("%s: field %s has the expiration %d, want none", tt.key, f, exp[f])
				}
			}
		}
	})
	t.Run("consumer group", func(t *testing.T) {
		groups := objs["stream:group"].(*model.StreamObject).Groups
		if len(groups) != 1 || groups[0].Name != "g1" || len(groups[0].Pending) != 2 || len(groups[0].Consumers) != 1 {
			t.Fatalf("unexpected groups: %+v", groups)
		}
	})
}

func TestParseValkeyPathHashDump(t *testing.T) {
	objs := parseCase(t, "valkey_9_2_path_hash.rdb")
	if len(objs) != 2 {
		t.Errorf("got %d keys, want 2", len(objs))
	}
	want := map[string]map[string]map[string]string{
		"ph:one": {"/a/b": {"f1": "v1", "f2": "v2"}, "/a/c": {"g": "1"}},
		"ph:two": {"": {"empty": "path"}},
	}
	wantCount := map[string]int{"ph:one": 3, "ph:two": 1}
	for key, paths := range want {
		t.Run(key, func(t *testing.T) {
			o, ok := objs[key].(*model.PathHashObject)
			if !ok {
				t.Fatalf("key %q is %T, want a *model.PathHashObject", key, objs[key])
			}
			if o.GetType() != model.PathHashType || o.GetEncoding() != model.PathHashEncoding {
				t.Errorf("type %q and encoding %q, want pathhash", o.GetType(), o.GetEncoding())
			}
			got := make(map[string]map[string]string)
			for path, fields := range o.Paths {
				got[path] = map[string]string{}
				for f, v := range fields {
					got[path][f] = string(v)
				}
			}
			if !reflect.DeepEqual(got, paths) {
				t.Errorf("paths %v, want %v", got, paths)
			}
			if o.GetElemCount() != wantCount[key] {
				t.Errorf("element count %d, want %d", o.GetElemCount(), wantCount[key])
			}
		})
	}
}

func TestPathHashJSON(t *testing.T) {
	objs := parseCase(t, "valkey_9_2_path_hash.rdb")
	got, err := objs["ph:two"].(*model.PathHashObject).MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), `"paths":{"":{"empty":"path"}}`) || !strings.Contains(string(got), `"type":"pathhash"`) {
		t.Errorf("unexpected JSON %s", got)
	}
}

func TestParseValkeyCompressedDump(t *testing.T) {
	data, err := os.ReadFile("../cases/valkey_9_2_lz4.rdb")
	if err != nil {
		t.Fatal(err)
	}
	_, err = parseAll(t, NewDecoder(bytes.NewReader(data)))
	if !errors.Is(err, ErrCompressedRDB) {
		t.Fatalf("error %v, want ErrCompressedRDB", err)
	}
	if !strings.Contains(err.Error(), "rdbcompression yes") {
		t.Errorf("error %q does not say how to fix the file", err)
	}
}

// pathHash is a Valkey 81 path hash "k" with one path "p" and one field "f".
var pathHash = []byte{typePathHash, 1, 'k', 1, 1, 'p', 1, 1, 'f', 1, 'v'}

func TestParseValkey81Errors(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want string
	}{
		{"path hash in version 80", rdbFile("VALKEY080", pathHash),
			`key "k" has the unknown object type 23 in Valkey RDB version 80`},
		{"unknown type in version 81", rdbFile("VALKEY081", []byte{24, 1, 'k'}),
			`key "k" has the unknown object type 24 in Valkey RDB version 81`},
		{"version 82 refused", rdbFile("VALKEY082", stringKey), "cannot parse version: 82"},
		{"update opcode", rdbFile("VALKEY081", []byte{opCodeUpdate, '*', '1', '\r', '\n'}),
			"unsupported opcode 242 (inline replication command) in Valkey RDB version 81: the decoder reads saved RDB files, not a replication stream"},
		{"update opcode in version 80", rdbFile("VALKEY080", []byte{opCodeUpdate}),
			"unsupported opcode 242 (inline replication command) in Valkey RDB version 80"},
		{"path with no fields", rdbFile("VALKEY081", []byte{typePathHash, 1, 'k', 1, 1, 'p', 0}),
			`key "k": a path of the path hash has no fields`},
		{"path twice", rdbFile("VALKEY081", []byte{typePathHash, 1, 'k', 2, 1, 'p', 1, 1, 'f', 1, 'v', 1, 'p', 1, 1, 'g', 1, 'w'}),
			`key "k": the path hash has a path twice`},
		{"field twice", rdbFile("VALKEY081", []byte{typePathHash, 1, 'k', 1, 1, 'p', 2, 1, 'f', 1, 'v', 1, 'f', 1, 'w'}),
			`key "k": a path of the path hash has a field twice`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseAll(t, NewDecoder(bytes.NewReader(tt.data)))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestParseValkey81PathHash(t *testing.T) {
	tests := []struct {
		name  string
		body  []byte
		paths int
	}{
		{"one field", pathHash, 1},
		{"no paths", []byte{typePathHash, 1, 'k', 0}, 0},
		{"empty path name", []byte{typePathHash, 1, 'k', 1, 0, 1, 1, 'f', 0}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs, err := parseAll(t, NewDecoder(bytes.NewReader(rdbFile("VALKEY081", tt.body))))
			if err != nil {
				t.Fatal(err)
			}
			o, ok := objs["k"].(*model.PathHashObject)
			if !ok || len(o.Paths) != tt.paths || o.GetEncoding() != model.PathHashEncoding {
				t.Fatalf("got %#v, want a path hash with %d paths", objs["k"], tt.paths)
			}
		})
	}
}

func TestRedisType23IsNotPathHash(t *testing.T) {
	// A listpack with the entries "f", "v" and the integer 0 for field f.
	listpack := []byte{15, 0, 0, 0, 3, 0, 0x81, 'f', 2, 0x81, 'v', 2, 0, 1, 0xff}
	data := rdbFile("REDIS0012", append([]byte{typeHashListPackWithHfeRc, 1, 'k', byte(len(listpack))}, listpack...))
	objs, err := parseAll(t, NewDecoder(bytes.NewReader(data)))
	if err != nil {
		t.Fatal(err)
	}
	o, ok := objs["k"].(*model.HashObject)
	if !ok || o.GetEncoding() != model.ListPackExEncoding || string(o.Hash["f"]) != "v" {
		t.Fatalf("got %#v, want a listpackex hash", objs["k"])
	}
}

func TestPathHashElementLimit(t *testing.T) {
	// One path with three fields, then a key that must not be read.
	threeFields := rdbFile("VALKEY081", []byte{typePathHash, 1, 'k', 1, 1, 'p', 3,
		1, 'a', 1, '1', 1, 'b', 1, '2', 1, 'c', 1, '3'})
	// Two paths with two fields each. The second path crosses the limit of 3.
	twoPaths := rdbFile("VALKEY081", []byte{typePathHash, 1, 'k', 2,
		1, 'p', 2, 1, 'a', 1, '1', 1, 'b', 1, '2',
		1, 'q', 2, 1, 'a', 1, '1', 1, 'b', 1, '2'})
	tests := []struct {
		name  string
		data  []byte
		limit int
		count uint64 // 0: no limit error
	}{
		{"three fields over the limit", threeFields, 2, 3},
		{"three fields at the limit", threeFields, 3, 0},
		{"fields of all paths count", twoPaths, 3, 4},
		{"no limit", twoPaths, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseAll(t, NewDecoder(bytes.NewReader(tt.data)).WithMaxElements(tt.limit))
			if tt.count == 0 {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var tooMany *TooManyElementsError
			if !errors.As(err, &tooMany) {
				t.Fatalf("error %v, want a *TooManyElementsError", err)
			}
			if tooMany.Type != model.PathHashType || tooMany.Key != "k" || tooMany.Limit != tt.limit {
				t.Errorf("got %+v, want type pathhash, key k and limit %d", *tooMany, tt.limit)
			}
		})
	}
}

func TestPathHashDeclaredLengthExceedsData(t *testing.T) {
	const huge = 1 << 40
	tests := []struct {
		name string
		body []byte
	}{
		{"path count", append([]byte{typePathHash, 1, 'k'}, length64(huge)...)},
		{"field count", append([]byte{typePathHash, 1, 'k', 1, 1, 'p'}, length64(huge)...)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The file ends after the body, so the declared count has no data.
			data := append([]byte("VALKEY081"), opCodeSelectDB, 0)
			_, err := parseAll(t, NewDecoder(bytes.NewReader(append(data, tt.body...))))
			if err == nil || !strings.Contains(err.Error(), "EOF") {
				t.Fatalf("error %v, want an end of file error", err)
			}
		})
	}
}
