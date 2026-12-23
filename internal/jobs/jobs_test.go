package jobs

import (
	"bytes"
	"errors"
	"testing"
)

func TestValidate(t *testing.T) {
	const owner = "uploads/a/"
	cases := []struct {
		name string
		spec Spec
		ok   bool
	}{
		{"pair", Spec{Inputs: []string{owner + "1", owner + "2"}}, true},
		{"defaults to whole", Spec{Inputs: []string{owner + "1", owner + "2"}, Mode: ""}, true},
		{"three with v0", Spec{Inputs: []string{owner + "1", owner + "2", owner + "3"}, Version: 0}, true},
		{"three with v5", Spec{Inputs: []string{owner + "1", owner + "2", owner + "3"}, Version: 5}, true},
		{"three with v2", Spec{Inputs: []string{owner + "1", owner + "2", owner + "3"}, Version: 2}, false},
		{"one input", Spec{Inputs: []string{owner + "1"}}, false},
		{"nine inputs", Spec{Inputs: []string{owner + "1", owner + "2", owner + "3", owner + "4", owner + "5",
			owner + "6", owner + "7", owner + "8", owner + "9"}}, false},
		{"someone else's upload", Spec{Inputs: []string{owner + "1", "uploads/b/2"}}, false},
		{"path traversal", Spec{Inputs: []string{owner + "1", owner + "../b/2"}}, false},
		{"duplicate", Spec{Inputs: []string{owner + "1", owner + "1"}}, false},
		{"bad mode", Spec{Inputs: []string{owner + "1", owner + "2"}, Mode: "zoom"}, false},
		{"bad version", Spec{Inputs: []string{owner + "1", owner + "2"}, Version: 6}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.spec.Validate(owner)
			if c.ok && err != nil {
				t.Fatalf("want ok, got %v", err)
			}
			if !c.ok && !errors.Is(err, ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
}

func TestHashTellsRequestsApart(t *testing.T) {
	a := Spec{Inputs: []string{"x", "y"}, Version: 0, Mode: Whole}
	b := Spec{Inputs: []string{"x", "y"}, Version: 0, Mode: Crop}
	if bytes.Equal(a.Hash(), b.Hash()) {
		t.Fatal("different modes hash the same")
	}
	if !bytes.Equal(a.Hash(), a.Hash()) {
		t.Fatal("hash is not stable")
	}
}

func TestClass(t *testing.T) {
	if (Spec{Version: 0}).Class() != "cpu" || (Spec{Version: 5}).Class() != "gpu" {
		t.Fatal("wrong class")
	}
}
