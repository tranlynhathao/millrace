package store

import (
	"encoding/json"
	"testing"
)

func TestWhatPostgresRefusesIsReplaced(t *testing.T) {
	for in, want := range map[string]string{
		`{"a": 1.50, "b": "plain"}`:        `{"a": 1.50, "b": "plain"}`,
		`{"a\u0000": ["x\u0000y", 1e400]}`: "{\"a\uFFFD\":[\"x\uFFFDy\",1e400]}",
		`{"half": "\ud800"}`:               "{\"half\":\"\uFFFD\"}",
		"{\"raw\": \"\xff\"}":              "{\"raw\":\"\uFFFD\"}",
		`{"written": "\\u0000"}`:           `{"written":"\\u0000"}`,
	} {
		if got := string(storableJSON(json.RawMessage(in))); got != want {
			t.Errorf("%q became %q, want %q", in, got, want)
		}
	}
	if got := storable("a\x00b\xffc"); got != "a\uFFFDb\uFFFDc" {
		t.Errorf("%q", got)
	}
}
