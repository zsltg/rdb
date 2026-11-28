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

// The dumps in ../cases/redis_8_10*.rdb and ../cases/valkey_9_1.rdb come from
// real servers. ../cases/redis8_valkey9.sh lists the commands that made them.

// parseAll decodes data and returns the objects by key.
func parseAll(t *testing.T, dec *Decoder) (map[string]model.RedisObject, error) {
	t.Helper()
	objs := make(map[string]model.RedisObject)
	err := dec.Parse(func(o model.RedisObject) bool {
		objs[o.GetKey()] = o
		return true
	})
	return objs, err
}

func parseCase(t *testing.T, name string) map[string]model.RedisObject {
	t.Helper()
	data, err := os.ReadFile("../cases/" + name)
	if err != nil {
		t.Fatal(err)
	}
	objs, err := parseAll(t, NewDecoder(bytes.NewReader(data)))
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return objs
}

// value returns the part of an object that a test compares.
func value(o model.RedisObject) interface{} {
	switch obj := o.(type) {
	case *model.StringObject:
		return string(obj.Value)
	case *model.ListObject:
		return byteStrings(obj.Values)
	case *model.SetObject:
		return sortedStrings(byteStrings(obj.Members))
	case *model.HashObject:
		m := make(map[string]string, len(obj.Hash))
		for k, v := range obj.Hash {
			m[k] = string(v)
		}
		return m
	case *model.ZSetObject:
		m := make(map[string]float64, len(obj.Entries))
		for _, e := range obj.Entries {
			m[e.Member] = e.Score
		}
		return m
	case *model.StreamObject:
		var ids []string
		for _, e := range obj.Entries {
			for _, m := range e.Msgs {
				text, _ := m.Id.MarshalText()
				ids = append(ids, string(text))
			}
		}
		return ids
	case *model.ModuleTypeObject:
		return obj.ModuleType
	}
	return nil
}

func byteStrings(bs [][]byte) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = string(b)
	}
	return out
}

func sortedStrings(ss []string) []string {
	out := append([]string(nil), ss...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

type dumpKey struct {
	key      string
	encoding string
	want     interface{}
}

// commonKeys are the keys that both real dumps hold, with the same values.
var commonKeys = []dumpKey{
	{"str:plain", model.StringEncoding, "hello"},
	{"str:int", model.StringEncoding, "12345"},
	{"str:ttl", model.StringEncoding, "soon"},
	{"list:small", model.QuickList2Encoding, []string{"a", "b"}},
	{"list:quick", model.QuickList2Encoding, []string{"a", "b", "c", "d", "e"}},
	{"set:intset", model.IntSetEncoding, []string{"1", "2"}},
	{"set:listpack", model.ListPackEncoding, []string{"x", "y"}},
	{"set:hash", model.SetEncoding, []string{"a", "b", "c", "d"}},
	{"zset:listpack", model.ListPackEncoding, map[string]float64{"a": 1, "b": 2}},
	{"zset:skiplist", model.ZSet2Encoding, map[string]float64{"a": 1, "b": 2, "c": 3, "d": 1.5}},
	{"hash:listpack", model.ListPackEncoding, map[string]string{"f1": "v1", "f2": "v2"}},
	{"hash:table", model.HashEncoding, map[string]string{"f1": "v1", "f2": "v2", "f3": "v3"}},
	{"hash:htttl", model.HashExEncoding, map[string]string{"f1": "v1", "f2": "v2", "f3": "v3"}},
	{"stream:plain", "", []string{"1-1", "2-1"}},
	{"stream:group", "", []string{"1-1", "2-1"}},
	{"json:doc", "", "ReJSON-RL"},
}

func TestParseRedis810Dump(t *testing.T) {
	keys := append([]dumpKey{
		{"hash:lpttl", model.ListPackExEncoding, map[string]string{"f1": "v1", "f2": "v2"}},
		{"tmpl:a", model.TemplateListPackEncoding, map[string]string{"name": "ann", "age": "30"}},
		{"tmpl:b", model.TemplateListPackEncoding, map[string]string{"name": "bob", "age": "41"}},
		{"stream:idmp", "", nil}, // the id is a time stamp, so only the count is checked
	}, commonKeys...)
	objs := parseCase(t, "redis_8_10.rdb")
	if len(objs) != len(keys) {
		t.Errorf("got %d keys, want %d", len(objs), len(keys))
	}
	for _, k := range keys {
		t.Run(k.key, func(t *testing.T) {
			checkKey(t, objs, k)
		})
	}
	t.Run("stream versions", func(t *testing.T) {
		for _, key := range []string{"stream:plain", "stream:group", "stream:idmp"} {
			if v := objs[key].(*model.StreamObject).Version; v != 5 {
				t.Errorf("%s: version %d, want 5", key, v)
			}
		}
		if n := objs["stream:idmp"].(*model.StreamObject).Length; n != 1 {
			t.Errorf("stream:idmp: length %d, want 1", n)
		}
	})
	t.Run("consumer group", func(t *testing.T) {
		groups := objs["stream:group"].(*model.StreamObject).Groups
		if len(groups) != 1 || groups[0].Name != "g1" || len(groups[0].Pending) != 2 || len(groups[0].Consumers) != 1 {
			t.Fatalf("unexpected groups: %+v", groups)
		}
	})
	t.Run("field expiration", func(t *testing.T) {
		exp := objs["hash:htttl"].(*model.HashObject).FieldExpirations
		if exp["f2"] == 0 || exp["f1"] != 0 || exp["f3"] != 0 {
			t.Errorf("unexpected field expirations: %v", exp)
		}
	})
}

func TestParseValkey91Dump(t *testing.T) {
	keys := append([]dumpKey{
		// Valkey writes a hash with a field TTL as type 22 in both encodings.
		{"hash:lpttl", model.HashExEncoding, map[string]string{"f1": "v1", "f2": "v2"}},
	}, commonKeys...)
	objs := parseCase(t, "valkey_9_1.rdb")
	if len(objs) != len(keys) {
		t.Errorf("got %d keys, want %d", len(objs), len(keys))
	}
	for _, k := range keys {
		t.Run(k.key, func(t *testing.T) {
			checkKey(t, objs, k)
		})
	}
}

func checkKey(t *testing.T, objs map[string]model.RedisObject, k dumpKey) {
	t.Helper()
	o, ok := objs[k.key]
	if !ok {
		t.Fatalf("key %q is missing", k.key)
	}
	if k.encoding != "" && o.GetEncoding() != k.encoding {
		t.Errorf("encoding %q, want %q", o.GetEncoding(), k.encoding)
	}
	if k.want != nil && !reflect.DeepEqual(value(o), k.want) {
		t.Errorf("value %#v, want %#v", value(o), k.want)
	}
}

func TestParseRedis810HashTemplates(t *testing.T) {
	objs := parseCase(t, "redis_8_10_hash_templates.rdb")
	bio := strings.Repeat("0", 79) + "7"
	for _, k := range []dumpKey{
		{"t:lp", model.TemplateListPackEncoding, map[string]string{"name": "ann", "age": "30"}},
		{"t:arr", model.TemplateArrayEncoding, map[string]string{"name": "bob", "bio": bio}},
	} {
		t.Run(k.key, func(t *testing.T) {
			checkKey(t, objs, k)
		})
	}
}

// dumpPayloadRDB wraps the value of a DUMP payload in an RDB 15 file. A DUMP
// payload is the type byte, the value, a 2-byte RDB version and an 8-byte CRC.
func dumpPayloadRDB(payload []byte) []byte {
	buf := []byte("REDIS0015")
	buf = append(buf, opCodeSelectDB, 0, payload[0], 1, 'k')
	buf = append(buf, payload[1:len(payload)-10]...)
	return append(buf, opCodeEOF)
}

func TestParseSelfContainedTemplateHash(t *testing.T) {
	// The payloads are the output of DUMP t:lp and DUMP t:arr on Redis 8.10.3,
	// for the keys of redis_8_10_hash_templates.rdb.
	lp := []byte("\x1d\x00\x12\x12\x00\x00\x00\x02\x00\x83age\x04\x84name\x05\xff\x10\x10\x00\x00\x00\x03\x00\x00\x01\x1e\x01\x83ann\x04\xff\x0f\x00XZf\xaay\xb3\xc9\x1c")
	arr := []byte("\x1f\x00\x12\x12\x00\x00\x00\x02\x00\x83bio\x04\x84name\x05\xff\xc3\t@P\x0100\xe0C\x00\x0107\x03bob\x0f\x00.\xeb\xf4P\x9b\xb0\xde\x95")
	tests := []struct {
		name     string
		payload  []byte
		encoding string
		want     map[string]string
	}{
		{"listpack values", lp, model.TemplateListPackEncoding, map[string]string{"name": "ann", "age": "30"}},
		{"string values", arr, model.TemplateArrayEncoding, map[string]string{"name": "bob", "bio": strings.Repeat("0", 79) + "7"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs, err := parseAll(t, NewDecoder(bytes.NewReader(dumpPayloadRDB(tt.payload))))
			if err != nil {
				t.Fatal(err)
			}
			checkKey(t, objs, dumpKey{"k", tt.encoding, tt.want})
		})
	}
}

// rdbFile builds an RDB file with the header magic and version, the body and
// the EOF opcode.
func rdbFile(header string, body ...[]byte) []byte {
	buf := []byte(header)
	buf = append(buf, opCodeSelectDB, 0)
	for _, b := range body {
		buf = append(buf, b...)
	}
	return append(buf, opCodeEOF)
}

// stringKey is a string key "s" with the value "v".
var stringKey = []byte{typeString, 1, 's', 1, 'v'}

// streamV4 is an empty stream "x" of type 26 with one IDMP producer.
var streamV4 = []byte{
	typeStreamListPacks4, 1, 'x',
	0,       // listpack count
	0, 0, 0, // length, last id
	0, 0, 0, 0, // first id, max deleted id
	0,      // entries added
	0,      // group count
	60,     // IDMP duration (a 6-bit length)
	50,     // IDMP max entries
	1,      // producer count
	1, 'p', // producer id
	1,      // entry count
	1, 'i', // idempotency id
	1, 1, // stream id 1-1
	1, 0, // ids added, duplicates
}

// keyMeta is opcode 243 with one class of module metadata.
var keyMeta = []byte{
	opCodeSlotImport, 1, // one class
	1, 2, 3, 4, // class spec
	byte(ModuleOpcodeUInt), 7, byte(ModuleOpcodeString), 1, 'm', byte(ModuleOpcodeEOF),
}

func TestParseRedisVersions13To15(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		keys []string
	}{
		{"version 13 accepted", rdbFile("REDIS0013", stringKey), []string{"s"}},
		{"version 14 accepted", rdbFile("REDIS0014", stringKey), []string{"s"}},
		{"version 15 accepted", rdbFile("REDIS0015", stringKey), []string{"s"}},
		{"stream type 26 in version 13", rdbFile("REDIS0013", streamV4, stringKey), []string{"s", "x"}},
		{"key metadata skipped", rdbFile("REDIS0013", keyMeta, stringKey), []string{"s"}},
		{"hash template opcode", rdbFile("REDIS0015", []byte{opCodeHashTemplate, 3, 1, 1, 'f'},
			[]byte{typeHashTmplArrayRef, 1, 'h', 3, 1, 'v'}), []string{"h"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs, err := parseAll(t, NewDecoder(bytes.NewReader(tt.data)))
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for k := range objs {
				got = append(got, k)
			}
			if !reflect.DeepEqual(sortedStrings(got), tt.keys) {
				t.Errorf("keys %v, want %v", sortedStrings(got), tt.keys)
			}
		})
	}
}

func TestParseTemplateHashValue(t *testing.T) {
	data := rdbFile("REDIS0015", []byte{opCodeHashTemplate, 3, 2, 1, 'a', 1, 'b'},
		[]byte{typeHashTmplArrayRef, 1, 'h', 3, 1, '1', 1, '2'})
	objs, err := parseAll(t, NewDecoder(bytes.NewReader(data)))
	if err != nil {
		t.Fatal(err)
	}
	checkKey(t, objs, dumpKey{"h", model.TemplateArrayEncoding, map[string]string{"a": "1", "b": "2"}})
}

func TestParseRedis8Errors(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want string
	}{
		{"version 16 refused", rdbFile("REDIS0016", stringKey), "cannot parse version: 16"},
		{"array type", rdbFile("REDIS0015", []byte{typeArray, 1, 'a', 0, 0}),
			`unsupported object type: key "a" has the array type (object type 28) of Redis RDB version 15, which the decoder does not read`},
		{"unknown type", rdbFile("REDIS0015", []byte{40, 1, 'u', 0}),
			`unsupported object type: key "u" has the unknown object type 40 in Redis RDB version 15`},
		{"stream type 26 before version 13", rdbFile("REDIS0012", streamV4),
			`key "x" has the unknown object type 26 in Redis RDB version 12`},
		{"stream type 27 before version 14", rdbFile("REDIS0013", []byte{typeStreamListPacks5, 1, 'x'}),
			`key "x" has the unknown object type 27 in Redis RDB version 13`},
		{"array type before version 14", rdbFile("REDIS0013", []byte{typeArray, 1, 'a'}),
			`key "a" has the array type (object type 28) of Redis RDB version 13`},
		{"type 29 in version 14", rdbFile("REDIS0014", []byte{typeHashTmplLp, 1, 't'}),
			`key "t" has the unknown object type 29 in Redis RDB version 14`},
		{"type 33 in version 15", rdbFile("REDIS0015", []byte{33, 1, 't'}),
			`key "t" has the unknown object type 33 in Redis RDB version 15`},
		{"Redis type in a Valkey file", rdbFile("VALKEY080", []byte{typeHashWithHfe, 1, 'h'}),
			`key "h" has the unknown object type 24 in Valkey RDB version 80`},
		{"module type of 4.0 release candidates", rdbFile("REDIS0015", []byte{6, 1, 'm'}),
			`key "m" has the unknown object type 6 in Redis RDB version 15`},
		{"key metadata before version 13", rdbFile("REDIS0012", keyMeta), "unsupported opcode 243 in Redis RDB version 12"},
		{"hash template opcode before version 15", rdbFile("REDIS0014", []byte{opCodeHashTemplate, 1, 'k'}),
			"unknown object type 242 in Redis RDB version 14"},
		{"missing template", rdbFile("REDIS0015", []byte{typeHashTmplArrayRef, 1, 'h', 9, 1, 'v'}),
			"hash refers to the hash template 9, which is not in the file"},
		{"template without fields", rdbFile("REDIS0015", []byte{opCodeHashTemplate, 3, 0}), "hash template 3 has no fields"},
		{"template twice", rdbFile("REDIS0015", []byte{opCodeHashTemplate, 3, 1, 1, 'f', opCodeHashTemplate, 3, 1, 1, 'g'}),
			"hash template 3 is in the file twice"},
		{"unknown template field layout", rdbFile("REDIS0015", []byte{typeHashTmplArray, 1, 'h', 2}),
			"unknown field layout 2 of a template hash"},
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

func TestUnsupportedTypeErrorFields(t *testing.T) {
	_, err := parseAll(t, NewDecoder(bytes.NewReader(rdbFile("REDIS0015", []byte{typeArray, 1, 'a', 0, 0}))))
	if !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("error %v does not match ErrUnsupportedType", err)
	}
	var ute *UnsupportedTypeError
	if !errors.As(err, &ute) {
		t.Fatalf("error %v is not an *UnsupportedTypeError", err)
	}
	want := UnsupportedTypeError{Key: "a", TypeID: 28, Name: "array", Version: 15}
	if *ute != want {
		t.Errorf("got %+v, want %+v", *ute, want)
	}
}

func TestParseRedis810ArrayDump(t *testing.T) {
	data, err := os.ReadFile("../cases/redis_8_10_array.rdb")
	if err != nil {
		t.Fatal(err)
	}
	_, err = parseAll(t, NewDecoder(bytes.NewReader(data)))
	var ute *UnsupportedTypeError
	if !errors.As(err, &ute) || ute.Key != "arr:a" || ute.TypeID != 28 {
		t.Fatalf("error %v, want the array error for arr:a", err)
	}
}

func TestTemplateHashElementLimit(t *testing.T) {
	// A self-contained template hash carries its field names, so the limit of
	// the key applies. The payload is DUMP t:lp of redis_8_10_hash_templates.rdb.
	lp := []byte("\x1d\x00\x12\x12\x00\x00\x00\x02\x00\x83age\x04\x84name\x05\xff\x10\x10\x00\x00\x00\x03\x00\x00\x01\x1e\x01\x83ann\x04\xff\x0f\x00XZf\xaay\xb3\xc9\x1c")
	_, err := parseAll(t, NewDecoder(bytes.NewReader(dumpPayloadRDB(lp))).WithMaxElements(1))
	var tooMany *TooManyElementsError
	if !errors.As(err, &tooMany) || tooMany.Key != "k" || tooMany.Count != 2 || !tooMany.Exact || tooMany.Type != model.HashType {
		t.Fatalf("error %v, want an exact limit error for 2 hash elements of key k", err)
	}
}

func TestHashTemplateElementLimit(t *testing.T) {
	const huge = 1 << 40
	// The template declares a huge field count and holds no field data.
	hugeTemplate := rdbFile("REDIS0015", append([]byte{opCodeHashTemplate, 3}, length64(huge)...))
	twoFields := rdbFile("REDIS0015", []byte{opCodeHashTemplate, 3, 2, 1, 'a', 1, 'b'})
	tests := []struct {
		name  string
		data  []byte
		limit int
		count uint64 // 0: no limit error
	}{
		{name: "huge count refused before the read", data: hugeTemplate, limit: 10, count: huge},
		{name: "count above the limit", data: twoFields, limit: 1, count: 2},
		{name: "count at the limit", data: twoFields, limit: 2},
		{name: "no limit", data: twoFields},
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
			want := TooManyElementsError{Type: HashTemplateType, Count: tt.count, Limit: tt.limit, Exact: true}
			if *tooMany != want {
				t.Errorf("got %+v, want %+v", *tooMany, want)
			}
		})
	}
}

func TestHashTemplateLimitMessage(t *testing.T) {
	err := &TooManyElementsError{Type: HashTemplateType, Count: 5, Limit: 2, Exact: true}
	want := "too many elements in a hash template: it has 5 elements and the limit is 2"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}
