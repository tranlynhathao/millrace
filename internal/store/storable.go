package store

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// Postgres takes no NUL in text or jsonb, and no bytes that are not UTF-8. A
// program's output can hold both, and an outcome that cannot be written would
// leave the job to run again until it is given up. So they are replaced.

func storable(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

func storableLines(lines []string) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = storable(l)
	}
	return out
}

// storableJSON returns b as it is, unless it holds what jsonb would refuse: a
// NUL or half a surrogate pair written as an escape, or bytes outside UTF-8.
func storableJSON(b json.RawMessage) json.RawMessage {
	if utf8.Valid(b) && !bytes.Contains(b, []byte(`\u`)) {
		return b
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if d.Decode(&v) != nil {
		return b
	}
	clean, err := json.Marshal(replaced(v)) // half a pair is already replaced by the decoder
	if err != nil {
		return b
	}
	return clean
}

func replaced(v any) any {
	switch v := v.(type) {
	case string:
		return storable(v)
	case []any:
		for i, e := range v {
			v[i] = replaced(e)
		}
		return v
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[storable(k)] = replaced(e)
		}
		return out
	}
	return v
}
