package jobs

import (
	"bytes"
	"testing"
)

func TestInputsMustBeTheCallersOwn(t *testing.T) {
	const mine, file = "uploads/a/", "4f1c2b0a-8d7e-4c39-9a51-0f6d2e7b9c13"
	for key, ok := range map[string]bool{
		mine + file: true, "uploads/b/" + file: false, mine + "../b/" + file: false, mine + "1": false,
		mine + "urn:uuid:" + file: false, "results/x/1/panorama.jpg": false, "": false,
	} {
		if err := (Spec{Inputs: []string{mine + file, key}}).CheckOwner(mine); (err == nil) != ok {
			t.Errorf("%q gave %v", key, err)
		}
	}
}

func TestHashTellsRequestsApart(t *testing.T) {
	a := Spec{Tool: "panorama", Params: []byte(`{"mode":"whole"}`), Inputs: []string{"x", "y"}}
	same := Spec{Tool: "panorama", Params: []byte(`{"mode":"whole"}`), Inputs: []string{"x", "y"}}
	if !bytes.Equal(a.Hash(), same.Hash()) {
		t.Fatal("hash is not stable")
	}
	for _, b := range []Spec{
		{Tool: "scene", Params: a.Params, Inputs: a.Inputs},
		{Tool: a.Tool, Params: []byte(`{"mode":"crop"}`), Inputs: a.Inputs},
		{Tool: a.Tool, Params: a.Params, Inputs: []string{"y", "x"}},
	} {
		if bytes.Equal(a.Hash(), b.Hash()) {
			t.Errorf("%+v hashes like %+v", b, a)
		}
	}
}
