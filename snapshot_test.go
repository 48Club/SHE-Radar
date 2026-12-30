package main

import (
	"encoding/json"
	"math/big"
	"strings"
	"testing"
)

func TestAccrued(t *testing.T) {
	n := &electionNode{op: "a", pool: big.NewInt(1000), supply: big.NewInt(1000), selfShares: big.NewInt(100)}
	s := &snapshot{changeWei: big.NewInt(1), election: &electionState{map[string]*electionNode{"a": n}, 1, 1, big.NewInt(10), big.NewInt(2), big.NewInt(100000)}, validators: []*validator{{Operator: "a", Pool: 1000, Income: 100, IncomeWei: big.NewInt(100), Commission: .1}}}
	w := market(&liveSnapshot{snap: s})
	if w.Validators[0].NetIncomeWei != "90" || w.Validators[0].AccruedYield != 0.09 {
		t.Fatal(w)
	}
	b, _ := json.Marshal(w)
	for _, x := range []string{"Wallet", "SeatPolicy", "Portfolio", "Advice", "Alias"} {
		if strings.Contains(string(b), x) {
			t.Fatal(x)
		}
	}
}
func TestMissingWord(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("missing ABI word accepted")
		}
	}()
	wordBig("0x", 0)
}
