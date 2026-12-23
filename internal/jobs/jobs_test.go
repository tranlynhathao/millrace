package jobs

import (
	"bytes"
	"testing"
)

func TestInputsMustBeTheCallersOwn(t *testing.T) {
	const mine = "uploads/a/"
	for key, ok := range map[string]bool{
		mine + "1": true, "uploads/b/1": false, mine + "../b/1": false, "results/x/1/panorama.jpg": false, "": false,
	} {
		if err := (Spec{Inputs: []string{mine + "0", key}}).CheckOwner(mine); (err == nil) != ok {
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
