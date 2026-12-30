package main

import (
	"encoding/hex"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	stakeHub     = "0x0000000000000000000000000000000000002002"
	validatorSet = "0x0000000000000000000000000000000000001000"

	selVSGetValidators     = "0xb7ab4db5" // ValidatorSet.getValidators()
	selVSGetIncoming       = "0x565c56b3" // ValidatorSet.getIncoming(address)
	selVSNumCabinets       = "0x7a84ca2a"
	selVSInitNumCabinets   = "0xb8cf4ef1"
	selVSCurrentIndex      = "0x8d19a410"
	selConsensusToOperator = "0x86d54506"
	selGetCreditContract   = "0xdbda7fb3"
	selGetCommission       = "0x6ec01b27"
	selGetDescription      = "0xa43569b3"
	selRedelegateFeeRate   = "0xe992aaf5"
	selRedelegateFeeBase   = "0xd115a206"
	selMinDelegationChange = "0x38409988"
	selMinSelfDelegation   = "0x0661806e"
	selTotalPooledBNB      = "0x15d1f898"
	selPooledBNBRecord     = "0x6bbf2249" // StakeCredit.totalPooledBNBRecord(uint256 day)：当天首次入账前的池子
	selRewardRecord        = "0xaa1966cd" // StakeCredit.rewardRecord(uint256 day)：当天入账合计（结算 reward + redelegate 手续费）
	topicRewardDistributed = "0xe34918ff1c7084970068b53fd71ad6d8b04e9f15d3886cbf006443e6cdc52ea6"
	commissionBase         = 10000.0
	secondsPerDay          = 86400.0
)

type validator struct {
	Consensus   string
	Operator    string
	Credit      string
	Moniker     string
	Commission  float64 // 0~1
	Pool        float64 // totalPooledBNB
	Income      float64 // 今日累计 incoming（commission 扣前）
	PoolWei     *big.Int
	IncomeWei   *big.Int
	CurrentRole string
}
type snapshot struct {
	changeWei  *big.Int
	election   *electionState
	validators []*validator
	block      uint64
	blockTime  time.Time
	feeRate    float64 // redelegate 手续费比例
	minChange  float64
	minSelf    float64
}
type electionNode struct {
	op, consensus, credit    string
	pool, supply, selfShares *big.Int
	jailed                   bool
	commission               float64
	moniker                  string
}
type electionState struct {
	nodes                     map[string]*electionNode
	cabinets, elected         int
	minSelf, feeRate, feeBase *big.Int
}

func load(c *client) (*snapshot, error) {
	// 1. 全局参数 + 45 家 active 的 consensus 地址
	res, err := c.batch([]call{
		{validatorSet, selVSGetValidators},
		{stakeHub, selRedelegateFeeRate},
		{stakeHub, selRedelegateFeeBase},
		{stakeHub, selMinDelegationChange},
		{stakeHub, selMinSelfDelegation},
		{validatorSet, selVSNumCabinets},
		{validatorSet, selVSInitNumCabinets},
	})
	if err != nil {
		return nil, err
	}
	consensus := decodeAddressArray(res[0])
	if len(consensus) == 0 {
		return nil, fmt.Errorf("ValidatorSet.getValidators() 返回空")
	}
	s := &snapshot{
		changeWei: wordBig(res[3], 0),
		feeRate:   wordFloat(res[1], 0, 0) / wordFloat(res[2], 0, 0),
		minChange: wordFloat(res[3], 0, 18),
		minSelf:   wordFloat(res[4], 0, 18),
	}
	cabinets := wordInt(res[5], 0)
	if cabinets == 0 {
		cabinets = wordInt(res[6], 0)
	}

	// 2. consensus -> operator + 今日 incoming，块号和时间戳取自同一次调用
	calls := []call{{multicall3, selMCBlockNumber}, {multicall3, selMCBlockTimestamp}}
	for _, a := range consensus {
		calls = append(calls, call{stakeHub, selConsensusToOperator + padAddr(a)}, call{validatorSet, selVSGetIncoming + padAddr(a)}, call{validatorSet, selVSCurrentIndex + padAddr(a)})
	}
	if res, err = c.batch(calls); err != nil {
		return nil, err
	}
	s.block = uint64(wordInt(res[0], 0))
	s.blockTime = time.Unix(int64(wordInt(res[1], 0)), 0)
	res = res[2:]
	for i, a := range consensus {
		s.validators = append(s.validators, &validator{
			Consensus: a,
			Operator:  wordAddr(res[3*i], 0),
			Income:    wordFloat(res[3*i+1], 0, 18),
			IncomeWei: wordBig(res[3*i+1], 0),
		})
		if wordInt(res[3*i+2], 0) < cabinets {
			s.validators[len(s.validators)-1].CurrentRole = "cabinet"
		} else {
			s.validators[len(s.validators)-1].CurrentRole = "candidate"
		}
	}
	// 3. 每家的 credit 合约 / commission / moniker
	calls = calls[:0]
	for _, v := range s.validators {
		op := padAddr(v.Operator)
		calls = append(calls, call{stakeHub, selGetCreditContract + op}, call{stakeHub, selGetCommission + op}, call{stakeHub, selGetDescription + op})
	}
	if res, err = c.batch(calls); err != nil {
		return nil, err
	}
	for i, v := range s.validators {
		v.Credit = wordAddr(res[3*i], 0)
		v.Commission = wordFloat(res[3*i+1], 0, 0) / commissionBase
		v.Moniker = decodeMoniker(res[3*i+2])
	}

	// 4. 池子大小

	calls = nil
	for _, v := range s.validators {
		calls = append(calls, call{v.Credit, selTotalPooledBNB})
	}
	res, err = c.batch(calls)
	if err != nil {
		return nil, err
	}
	for i, v := range s.validators {
		v.PoolWei = wordBig(res[i], 0)
		v.Pool = wordFloat(res[i], 0, 18)
	}
	return s, nil
}
func isAddr(s string) bool { return len(s) == 42 && strings.HasPrefix(strings.ToLower(s), "0x") }

func padAddr(a string) string { return strings.Repeat("0", 24) + strings.ToLower(a[2:]) }

func word(hexData string, i int) string {
	d := strings.TrimPrefix(hexData, "0x")
	if len(d) < (i+1)*64 {
		panic("short ABI response")
	}
	return d[i*64 : (i+1)*64]
}

func wordAddr(hexData string, i int) string { return "0x" + word(hexData, i)[24:] }

func wordFloat(hexData string, i int, decimals int) float64 {
	n, _ := new(big.Int).SetString(word(hexData, i), 16)
	f := new(big.Float).SetInt(n)
	f.Quo(f, new(big.Float).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)))
	r, _ := f.Float64()
	return r
}

func wordInt(hexData string, i int) int {
	n, _ := new(big.Int).SetString(word(hexData, i), 16)
	return int(n.Int64())
}

func wordBig(hexData string, i int) *big.Int {
	n, _ := new(big.Int).SetString(word(hexData, i), 16)
	if n == nil {
		panic("invalid integer")
	}
	return n
}

func decodeAddressArray(hexData string) []string {
	base := wordInt(hexData, 0) / 32
	n := wordInt(hexData, base)
	if n < 0 || n > len(hexData)/64 {
		panic("invalid address array")
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, wordAddr(hexData, base+1+i))
	}
	return out
}

// getValidatorDescription 返回 tuple(string moniker, identity, website, details)：
// 首字是结构体偏移，结构体首字是 moniker 相对结构体起点的偏移。
func decodeMoniker(hexData string) string {
	d := strings.TrimPrefix(hexData, "0x")
	base := wordInt(hexData, 0)
	off := base + wordInt(hexData, base/32)
	n := wordInt(hexData, off/32)
	start := (off + 32) * 2
	if n <= 0 || len(d) < start+n*2 {
		return "?"
	}
	b := make([]byte, n)
	for i := range b {
		x, _ := strconv.ParseUint(d[start+i*2:start+i*2+2], 16, 8)
		b[i] = byte(x)
	}
	return string(b)
}

const selERC20BalanceOf = "0x70a08231"
const selERC20TotalSupply = "0x18160ddd"

type seatPosition struct {
	RankBest                int    `json:"rankBest"`
	RankWorst               int    `json:"rankWorst"`
	Role                    string `json:"role"`
	VotingPowerWei          string `json:"votingPowerWei"`
	CabinetMarginWei        string `json:"cabinetMarginWei"`
	CandidateMarginWei      string `json:"candidateMarginWei"`
	SelfDelegationMarginWei string `json:"selfDelegationMarginWei"`
}

func cloneInt(n *big.Int) *big.Int { return new(big.Int).Set(n) }
func parseWei(s string) *big.Int {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return new(big.Int)
	}
	return n
}

// Strict ABI array validation avoids accepting incomplete election coverage.
func uintArray(data string, field int) ([]*big.Int, error) {
	b, e := hex.DecodeString(strings.TrimPrefix(data, "0x"))
	if e != nil || len(b) < 32*(field+1) {
		return nil, fmt.Errorf("invalid election ABI")
	}
	off := new(big.Int).SetBytes(b[field*32 : (field+1)*32])
	if !off.IsInt64() || off.Int64() < 0 || off.Int64() > int64(len(b)-32) {
		return nil, fmt.Errorf("invalid array offset")
	}
	i := int(off.Int64())
	n := new(big.Int).SetBytes(b[i : i+32])
	if !n.IsInt64() || n.Int64() < 0 || n.Int64() > int64((len(b)-i-32)/32) {
		return nil, fmt.Errorf("invalid array length")
	}
	out := make([]*big.Int, int(n.Int64()))
	for j := range out {
		out[j] = new(big.Int).SetBytes(b[i+32+j*32 : i+64+j*32])
	}
	return out, nil
}
func loadElection(c *client, s *snapshot) error {
	r, e := c.batch([]call{{stakeHub, "0x63a036b5" + hexWord(0) + hexWord(0)}, {stakeHub, "0xc473318f"}, {validatorSet, selVSNumCabinets}, {validatorSet, selVSInitNumCabinets}, {stakeHub, selMinSelfDelegation}, {stakeHub, selRedelegateFeeRate}, {stakeHub, selRedelegateFeeBase}})
	if e != nil {
		return e
	}
	addresses, e := uintArray(r[0], 0)
	if e != nil {
		return e
	}
	votes, e := uintArray(r[0], 1)
	if e != nil {
		return e
	}
	keys, e := uintArray(r[0], 2)
	if e != nil {
		return e
	}
	if len(addresses) == 0 || len(addresses) != len(votes) || len(keys) != len(votes) || wordBig(r[0], 3).Cmp(big.NewInt(int64(len(votes)))) != 0 {
		return fmt.Errorf("incomplete election list")
	}
	es := &electionState{nodes: map[string]*electionNode{}, elected: wordInt(r[1], 0), cabinets: wordInt(r[2], 0), minSelf: wordBig(r[4], 0), feeRate: wordBig(r[5], 0), feeBase: wordBig(r[6], 0)}
	if es.cabinets == 0 {
		es.cabinets = wordInt(r[3], 0)
	}
	if es.minSelf.Sign() <= 0 || es.cabinets <= 0 || es.elected < es.cabinets || es.elected > 1000 || es.feeBase.Sign() <= 0 || es.feeRate.Cmp(es.feeBase) >= 0 {
		return fmt.Errorf("invalid election rules")
	}
	calls := []call{}
	cons := []string{}
	for _, a := range addresses {
		if a.BitLen() > 160 {
			return fmt.Errorf("invalid consensus address")
		}
		cs := fmt.Sprintf("0x%040x", a)
		cons = append(cons, cs)
		calls = append(calls, call{stakeHub, selConsensusToOperator + padAddr(cs)})
	}
	ops, e := c.batch(calls)
	if e != nil {
		return e
	}
	calls = nil
	for i, x := range ops {
		op := wordAddr(x, 0)
		if es.nodes[op] != nil {
			return fmt.Errorf("duplicate operator")
		}
		es.nodes[op] = &electionNode{op: op, consensus: cons[i]}
		calls = append(calls, call{stakeHub, selGetCreditContract + padAddr(op)}, call{stakeHub, "0xcbb04d9d" + padAddr(op)})
	}
	info, e := c.batch(calls)
	if e != nil {
		return e
	}
	calls = nil
	for i, x := range ops {
		op := wordAddr(x, 0)
		n := es.nodes[op]
		n.credit = wordAddr(info[2*i], 0)
		n.jailed = wordInt(info[2*i+1], 1) != 0
		calls = append(calls, call{n.credit, selTotalPooledBNB}, call{n.credit, selERC20TotalSupply}, call{n.credit, selERC20BalanceOf + padAddr(op)})
	}
	balances, e := c.batch(calls)
	if e != nil {
		return e
	}
	for i, x := range ops {
		n := es.nodes[wordAddr(x, 0)]
		n.pool = wordBig(balances[3*i], 0)
		n.supply = wordBig(balances[3*i+1], 0)
		n.selfShares = wordBig(balances[3*i+2], 0)
		expected := cloneInt(n.pool)
		if n.jailed {
			expected.SetInt64(0)
		}
		if expected.Cmp(votes[i]) != 0 || n.supply.Sign() <= 0 || n.selfShares.Cmp(n.supply) > 0 {
			return fmt.Errorf("election pool/eligibility mismatch")
		}
	}
	s.election = es
	return nil
}

func checkMarketElection(s *snapshot) error {
	for _, v := range s.validators {
		n := s.election.nodes[strings.ToLower(v.Operator)]
		if n == nil || n.credit != v.Credit || n.pool.Cmp(v.PoolWei) != 0 || v.Commission < 0 || v.Commission > 1 {
			return fmt.Errorf("active market and election mismatch")
		}
	}
	return nil
}

func electionOrder(e *electionState) []string {
	order := make([]string, 0, len(e.nodes))
	for op, n := range e.nodes {
		if !n.jailed && n.pool.Sign() > 0 {
			order = append(order, op)
		}
	}
	sort.Slice(order, func(i, j int) bool {
		c := e.nodes[order[i]].pool.Cmp(e.nodes[order[j]].pool)
		if c != 0 {
			return c > 0
		}
		return order[i] < order[j]
	})
	return order
}
func seatAt(e *electionState, op string) seatPosition { return seatAtOrdered(e, op, electionOrder(e)) }
func seatAtOrdered(e *electionState, op string, order []string) seatPosition {
	n := e.nodes[op]
	p := seatPosition{Role: "outside", VotingPowerWei: "0", CabinetMarginWei: "0", CandidateMarginWei: "0", SelfDelegationMarginWei: "0"}
	if n == nil {
		return p
	}
	self := new(big.Int).Div(new(big.Int).Mul(n.selfShares, n.pool), n.supply)
	p.SelfDelegationMarginWei = new(big.Int).Sub(self, e.minSelf).String()
	own := -1
	for i, k := range order {
		if k == op {
			own = i
			break
		}
	}
	others := len(order)
	if own >= 0 {
		others--
	}
	margin := func(seats int) string {
		if others < seats {
			return n.pool.String()
		}
		index := seats - 1
		if own >= 0 && own <= index {
			index++
		}
		return new(big.Int).Sub(n.pool, e.nodes[order[index]].pool).String()
	}
	p.CabinetMarginWei = margin(e.cabinets)
	p.CandidateMarginWei = margin(e.elected)
	if n.jailed || n.pool.Sign() == 0 {
		return p
	}
	p.VotingPowerWei = n.pool.String()
	p.RankBest = 1 + sort.Search(len(order), func(i int) bool { return e.nodes[order[i]].pool.Cmp(n.pool) <= 0 })
	p.RankWorst = sort.Search(len(order), func(i int) bool { return e.nodes[order[i]].pool.Cmp(n.pool) < 0 })
	role := func(rank int) string {
		if rank <= e.cabinets {
			return "cabinet"
		}
		if rank <= e.elected {
			return "candidate"
		}
		return "outside"
	}
	p.Role = role(p.RankWorst)
	if role(p.RankBest) != p.Role {
		p.Role = "uncertain_tie"
	}
	return p
}

func findByOp(s *snapshot, a string) *validator {
	for _, v := range s.validators {
		if strings.EqualFold(v.Operator, a) {
			return v
		}
	}
	return nil
}

// Compare consecutive prefixes: earlier actions are already included on both sides.
func validAddress(a string) bool {
	if len(a) != 42 || !strings.HasPrefix(a, "0x") {
		return false
	}
	for _, c := range a[2:] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}
