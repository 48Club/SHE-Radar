package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/big"
	"net/http"
	"os"
	"strconv"
	"time"
)

type Node struct {
	Operator, Consensus, Credit, PoolWei, SupplyWei, SelfSharesWei string
	Jailed                                                         bool
	Moniker                                                        string
	Commission                                                     float64
	Election                                                       seatPosition
}
type Active struct {
	Operator, CurrentRole, IncomeWei, NetIncomeWei string
	AccruedYield                                   float64
}
type Market struct {
	Version                                    string
	ChainID                                    int
	Block                                      uint64
	Hash                                       string
	Time                                       time.Time
	Cabinets, Elected                          int
	MinSelfWei, MinChangeWei, FeeRate, FeeBase string
	Nodes                                      map[string]Node
	Validators                                 []Active
}

func market(l *liveSnapshot) Market {
	s := l.snap
	e := s.election
	w := Market{"she.market.v1", 56, s.block, l.blockHash, s.blockTime.UTC(), e.cabinets, e.elected, e.minSelf.String(), s.changeWei.String(), e.feeRate.String(), e.feeBase.String(), map[string]Node{}, nil}
	order := electionOrder(e)
	for op, n := range e.nodes {
		w.Nodes[op] = Node{op, n.consensus, n.credit, n.pool.String(), n.supply.String(), n.selfShares.String(), n.jailed, n.moniker, n.commission, seatAtOrdered(e, op, order)}
	}
	for _, v := range s.validators {
		net := new(big.Int).Mul(v.IncomeWei, big.NewInt(10000-int64(math.Round(v.Commission*10000))))
		net.Div(net, big.NewInt(10000))
		y := 0.
		if v.Pool > 0 {
			y = v.Income * (1 - v.Commission) / v.Pool
		}
		w.Validators = append(w.Validators, Active{v.Operator, v.CurrentRole, v.IncomeWei.String(), net.String(), y})
	}
	return w
}

type liveSnapshot struct {
	snap      *snapshot
	blockHash string
	rpc       *client
}

func captureWithHints(url string, path string) (*liveSnapshot, error) {
	c := &client{url: url}
	var head struct{ Number, Hash, Timestamp string }
	if err := c.rpc("eth_getBlockByNumber", []any{"latest", false}, &head); err != nil {
		return nil, err
	}
	n, err := strconv.ParseUint(head.Number, 0, 64)
	if err != nil {
		return nil, err
	}
	if len(head.Hash) != 66 || n == 0 {
		return nil, fmt.Errorf("invalid header")
	}
	if path != "" {
		c.blockTag = fmt.Sprintf("0x%x", n)
		if err := c.prefetch(path); err != nil {
			return nil, err
		}
	}
	l, err := captureAtBlock(c, n, head.Hash)
	if err == nil && path != "" {
		saveTopology(path, l.snap)
	}
	return l, err
}
func captureAtBlock(c *client, n uint64, hash string) (*liveSnapshot, error) {
	c.blockTag = fmt.Sprintf("0x%x", n)
	c.latest = nil
	// Separate per-request fallback state. Both branches use the same pinned block.
	other := c.pinnedLane()
	var election snapshot
	done := make(chan error, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				done <- fmt.Errorf("invalid election response: %v", v)
			}
		}()
		done <- loadElection(other, &election)
	}()
	s, err := load(c)
	electionErr := <-done
	if err != nil {
		return nil, err
	}
	if s.block != n {
		return nil, fmt.Errorf("snapshot block mismatch: %d != %d", s.block, n)
	}
	if err := electionErr; err != nil {
		return nil, fmt.Errorf("seat protection election snapshot: %w", err)
	}
	s.election = election.election
	var ops []string
	var calls []call
	for op, n := range s.election.nodes {
		if v := findByOp(s, op); v != nil {
			n.commission = v.Commission
			n.moniker = v.Moniker
			continue
		}
		ops = append(ops, op)
		calls = append(calls, call{stakeHub, selGetCommission + padAddr(op)}, call{stakeHub, selGetDescription + padAddr(op)})
	}
	if len(ops) > 0 {
		raw, err := c.batch(calls)
		if err != nil {
			return nil, err
		}
		for i, op := range ops {
			n := s.election.nodes[op]
			n.commission = wordFloat(raw[i*2], 0, 0) / commissionBase
			n.moniker = decodeMoniker(raw[i*2+1])
		}
	}
	if err := checkMarketElection(s); err != nil {
		return nil, err
	}
	return &liveSnapshot{snap: s, blockHash: hash, rpc: c}, nil
}

func capture(coordinated bool) (Market, error) {
	url := os.Getenv("YIELD_RADAR_RPC")
	if url == "" {
		return Market{}, fmt.Errorf("set YIELD_RADAR_RPC")
	}
	c := &client{url: url}
	var id string
	if err := c.rpc("eth_chainId", []any{}, &id); err != nil || id != "0x38" {
		return Market{}, fmt.Errorf("chain id unavailable or wrong network: %v", err)
	}
	l, err := captureWithHints(url, os.Getenv("YIELD_RADAR_TOPOLOGY"))
	if err != nil {
		return Market{}, err
	}
	// Coordinated readers must verify the final hash after reading all
	// companion state. This provisional version is never accepted as standalone.
	if coordinated {
		w := market(l)
		w.Version = "she.market.v1.pending-hash"
		return w, nil
	}
	var end struct{ Hash string }
	if err = c.rpc("eth_getBlockByNumber", []any{fmt.Sprintf("0x%x", l.snap.block), false}, &end); err != nil || end.Hash != l.blockHash {
		return Market{}, fmt.Errorf("block changed or unavailable")
	}
	return market(l), nil
}
func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--once" || os.Args[1] == "--coordinated") {
		w, err := capture(os.Args[1] == "--coordinated")
		if err != nil {
			log.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(w); err != nil {
			log.Fatal(err)
		}
		return
	}
	http.HandleFunc("GET /v1/snapshot", func(w http.ResponseWriter, r *http.Request) {
		x, err := capture(false)
		if err != nil {
			http.Error(w, "snapshot unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(x)
	})
	addr := os.Getenv("SHE_LISTEN")
	if addr == "" {
		addr = "127.0.0.1:8788"
	}
	log.Fatal(http.ListenAndServe(addr, nil))
}
