package main

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type nodeHint struct {
	Consensus, Operator, Credit string
	Active                      bool
}

func saveTopology(path string, s *snapshot) {
	var nodes []nodeHint
	for _, n := range s.election.nodes {
		nodes = append(nodes, nodeHint{n.consensus, n.op, n.credit, findByOp(s, n.op) != nil})
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".topology-*")
	if err != nil {
		return
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(nodes)
	if f.Close() == nil && err == nil {
		_ = os.Rename(f.Name(), path)
	}
}

// A changed list, contract or operator causes a regular pinned read of
// the affected batch. The normal loaders still derive every call from chain data.
func (c *client) prefetched(calls []call) []string {
	if c.fresh == nil || c.blockTag != c.freshBlock || c.blockTag == "" || c.blockTag == "latest" {
		return nil
	}
	out := make([]string, len(calls))
	for i, k := range calls {
		v, ok := c.fresh[k]
		if !ok {
			return nil
		}
		out[i] = v
	}
	return out
}

func hintCalls(nodes []nodeHint) []call {
	if len(nodes) == 0 || len(nodes) > 256 {
		return nil
	}
	calls := []call{{validatorSet, selVSGetValidators}, {stakeHub, selRedelegateFeeRate}, {stakeHub, selRedelegateFeeBase}, {stakeHub, selMinDelegationChange}, {stakeHub, selMinSelfDelegation}, {validatorSet, selVSNumCabinets}, {validatorSet, selVSInitNumCabinets}, {multicall3, selMCBlockNumber}, {multicall3, selMCBlockTimestamp}, {stakeHub, "0x63a036b5" + hexWord(0) + hexWord(0)}, {stakeHub, "0xc473318f"}}
	for _, n := range nodes {
		if !validAddress(n.Consensus) || !validAddress(n.Operator) || !validAddress(n.Credit) {
			return nil
		}
		cs, op := padAddr(n.Consensus), padAddr(n.Operator)
		calls = append(calls, call{stakeHub, selConsensusToOperator + cs}, call{stakeHub, selGetCreditContract + op}, call{stakeHub, "0xcbb04d9d" + op}, call{n.Credit, selTotalPooledBNB}, call{n.Credit, selERC20TotalSupply}, call{n.Credit, selERC20BalanceOf + op})
		calls = append(calls, call{stakeHub, selGetCommission + op}, call{stakeHub, selGetDescription + op})
		if n.Active {
			calls = append(calls, call{validatorSet, selVSGetIncoming + cs}, call{validatorSet, selVSCurrentIndex + cs})
		}
	}
	return calls
}

// Estimate ABI words in each request and reply, including dynamic results.
// This only chooses partition boundaries. No chain value is approximated.
func hintPartitions(calls []call, nodes int) []int {
	count := min(8, (len(calls)+119)/120)
	if os.Getenv("YIELD_RADAR_PREFETCH_LANES") == "12" {
		count = min(12, (len(calls)+71)/72)
	}
	offsets := make([]int, len(calls)+1)
	for i, cl := range calls {
		words := 9 // aggregate request with one parameter, plus one-word reply
		switch {
		case strings.HasPrefix(cl.data, "0x63a036b5"):
			words += 7 * nodes
		case cl.data == selVSGetValidators:
			words += nodes
		case strings.HasPrefix(cl.data, selGetDescription):
			words += 16
		case strings.HasPrefix(cl.data, selGetCommission):
			words += 3
		case strings.HasPrefix(cl.data, "0xcbb04d9d"):
			words += 4
		}
		offsets[i+1] = offsets[i] + words
	}
	cuts := []int{0}
	for i := 1; i < count; i++ {
		next := cuts[i-1] + 1
		for next < len(calls)-(count-i) && offsets[next]*count < offsets[len(calls)]*i {
			next++
		}
		cuts = append(cuts, next)
	}
	return append(cuts, len(calls))
}

// Accept only canonical (uint256,bytes[]) output. Validate the returned block
// before caching anything, and bound every offset and length before slicing.
func decodeStrict(raw, tag string, calls []call) ([]string, error) {
	block, err := strconv.ParseUint(tag, 0, 64)
	if err != nil || !strings.HasPrefix(raw, "0x") {
		return nil, fmt.Errorf("invalid aggregate header")
	}
	d, err := hex.DecodeString(raw[2:])
	base := 96
	count := len(calls)
	if err != nil || len(d)%32 != 0 || len(d) < base+32*count {
		return nil, fmt.Errorf("invalid aggregate data")
	}
	word := func(pos int) (uint64, bool) {
		for _, b := range d[pos : pos+24] {
			if b != 0 {
				return 0, false
			}
		}
		return binary.BigEndian.Uint64(d[pos+24 : pos+32]), true
	}
	equals := func(pos int, n uint64) bool { v, ok := word(pos); return ok && v == n }
	if !equals(0, block) {
		return nil, fmt.Errorf("aggregate block mismatch")
	}
	if !equals(32, 64) || !equals(64, uint64(count)) {
		return nil, fmt.Errorf("invalid aggregate array")
	}
	cursor := base + count*32
	out := make([]string, count)
	for i, cl := range calls {
		if !equals(base+32*i, uint64(cursor-base)) || cursor+32 > len(d) {
			return nil, fmt.Errorf("invalid aggregate offset")
		}
		n, ok := word(cursor)
		cursor += 32
		if !ok || n > uint64(len(d)-cursor) || n%32 != 0 {
			return nil, fmt.Errorf("invalid aggregate result length")
		}
		if cl.to == multicall3 && strings.HasPrefix(cl.data, selEthBalance) && n != 32 {
			return nil, fmt.Errorf("invalid Multicall3 balance length")
		}
		out[i] = "0x" + raw[2+2*cursor:2+2*(cursor+int(n))]
		cursor += int(n)
	}
	if cursor != len(d) {
		return nil, fmt.Errorf("trailing aggregate data")
	}
	return out, nil
}

func (c *client) prefetch(path string) error {
	data, err := os.ReadFile(path)
	var nodes []nodeHint
	if err != nil || json.Unmarshal(data, &nodes) != nil {
		return nil
	}
	calls := hintCalls(nodes)
	if len(calls) == 0 || len(calls) > 1800 {
		return nil
	}
	// Bound concurrent requests. Invalid speculative reads never become observations.
	type part struct {
		start  int
		values []string
		err    error
	}
	cuts := hintPartitions(calls, len(nodes))
	count := len(cuts) - 1
	results := make(chan part, count)
	for i := 0; i < count; i++ {
		start, end := cuts[i], cuts[i+1]
		lane := c.pinnedLane()
		go func() {
			var p part
			defer func() {
				if recover() != nil {
					p.err = fmt.Errorf("invalid prefetch response")
				}
				results <- p
			}()
			chunk := calls[start:end]
			raw, err := lane.ethCall(multicall3, encodeStrict(chunk))
			if err != nil || raw == "0x" {
				// Unsupported selector or reverted hint: let the normal pinned
				// loaders resolve the missing entries using aggregate3.
				return
			}
			p.start = start
			p.values, p.err = decodeStrict(raw, lane.blockTag, chunk)
		}()
	}
	fresh := make(map[call]string, len(calls))
	var failure error
	for range count {
		p := <-results
		if p.err != nil {
			failure = p.err
			continue
		}
		for i, v := range p.values {
			fresh[calls[p.start+i]] = v
		}
	}
	if failure != nil {
		return failure
	}
	c.freshBlock, c.fresh = c.blockTag, fresh
	return nil
}
