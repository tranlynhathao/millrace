package store_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
)

// A program may print a NUL or return one. The job still ends.
func TestAnOutcomeWithANulIsRecorded(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	f.fans(who)
	parts := f.split(`["a\u0000b"]`)
	if len(parts) != 1 {
		t.Fatal(len(parts))
	}
	ok, err := f.st.Succeed(t.Context(), parts[0].ID, parts[0].Epoch, store.Done{
		Result:  json.RawMessage(`{"said": "a\u0000b"}`),
		Outputs: []jobs.Output{{Name: "out.txt", Key: "of/it", Type: "text/plain", Bytes: 1}},
		Last:    &store.Tail{Lines: []string{"a\x00b\xff"}},
	})
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	got, err := f.st.GetJob(t.Context(), who.Project.ID, parts[0].ID)
	if err != nil || got.State != jobs.Succeeded || !strings.Contains(string(got.Result), "a\uFFFDb") {
		t.Fatal(got.State, string(got.Result), err)
	}

	merge, found := f.claimOf("merge")
	if !found {
		t.Fatal("no step to gather")
	}
	if _, ok, err := f.st.Fail(t.Context(), merge.ID, merge.Epoch, true, "code_failed", "a\x00b", 0); err != nil || !ok {
		t.Fatal(ok, err)
	}
}
