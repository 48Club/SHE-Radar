package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// rpc.48.club 按调用数限速（约 10 次/秒，大 JSON-RPC batch 直接 429），
// 所以每个阶段的 eth_call 都经 Multicall3.aggregate3 合成一次请求。
const (
	multicall3          = "0xca11bde05977b3631167028862be2a173976ca11"
	selEthBalance       = "0x4d2301cc" // Multicall3.getEthBalance(address)
	selAggregate3       = "0x82ad56cb"
	selMCBlockNumber    = "0x42cbb15c" // Multicall3.getBlockNumber()
	selMCBlockTimestamp = "0x0f28c97d" // Multicall3.getCurrentBlockTimestamp()
)

type call struct{ to, data string }

type client struct {
	fresh      map[call]string
	freshBlock string
	url        string
	http       http.Client
	blockTag   string // API requests pin every read to one block; empty preserves the original CLI behavior.

	latest      *[2]uint64 // 回退模式下缓存的 latest 块号 / 时间戳
	noMulticall bool       // 探测到节点/链上没有 Multicall3 后置位，之后都走传统 JSON-RPC batch
}

// post 发一个 JSON-RPC 请求体（单个或 batch），429 时指数退避重试。
func (c *client) post(payload, result any) error {
	body, _ := json.Marshal(payload)
	c.http.Timeout = 30 * time.Second
	for attempt := 0; ; attempt++ {
		resp, err := c.http.Post(c.url, "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 6 {
			resp.Body.Close()
			time.Sleep(time.Duration(500<<min(attempt, 3)) * time.Millisecond)
			continue
		}
		err = json.NewDecoder(resp.Body).Decode(result)
		resp.Body.Close()
		if err != nil {
			return fmt.Errorf("rpc %s: HTTP %d: %v", c.url, resp.StatusCode, err)
		}
		return nil
	}
}

func (c *client) rpc(method string, params []any, result any) error {
	var r struct {
		Result json.RawMessage
		Error  *struct {
			Code    int
			Message string
		}
	}
	if err := c.post(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, &r); err != nil {
		return err
	}
	if r.Error != nil {
		return fmt.Errorf("rpc %s: %s (%d)", method, r.Error.Message, r.Error.Code)
	}
	return json.Unmarshal(r.Result, result)
}

func (c *client) ethCall(to, data string) (string, error) {
	var res string
	tag := c.blockTag
	if tag == "" {
		tag = "latest"
	}
	err := c.rpc("eth_call", []any{map[string]string{"to": to, "data": data}, tag}, &res)
	return res, err
}

type ethLog struct {
	Topics           []string
	Data             string
	BlockNumber      string
	TransactionIndex string
}

func (c *client) getLogs(address, topic0 string, from, to uint64) ([]ethLog, error) {
	var logs []ethLog
	err := c.rpc("eth_getLogs", []any{map[string]any{
		"address": address, "topics": []string{topic0},
		"fromBlock": fmt.Sprintf("0x%x", from), "toBlock": fmt.Sprintf("0x%x", to),
	}}, &logs)
	return logs, err
}

// batch 在 latest 上执行所有调用，返回各自的 hex 结果。
// 优先用一次 Multicall3.aggregate3（同块、只占 1 次限速额度）；第一次失败（地址无代码返回 0x、
// 节点拒绝等）就自动换回传统的 JSON-RPC batch，并记住不再尝试。
func (c *client) batch(calls []call) ([]string, error) {
	if values := c.prefetched(calls); values != nil {
		return values, nil
	}
	if !c.noMulticall {
		out, err := c.aggregate(calls)
		if err == nil {
			return out, nil
		}
		fmt.Fprintf(os.Stderr, "warn: Multicall3 unavailable (%v), using JSON-RPC batches\n", err)
		c.noMulticall = true
	}
	return c.batchLegacy(calls)
}

func (c *client) aggregate(calls []call) ([]string, error) {
	res, err := c.ethCall(multicall3, encodeAggregate3(calls))
	if err != nil {
		return nil, err
	}
	out, err := decodeAggregate3(res, len(calls))
	if err != nil {
		return nil, err
	}
	for i, cl := range calls {
		if cl.to == multicall3 && strings.HasPrefix(cl.data, selEthBalance) && len(out[i]) != 66 {
			return nil, fmt.Errorf("invalid Multicall3 balance length")
		}
	}
	return out, nil
}

// rpc.48.club 对 20 条以上的 JSON-RPC batch 直接回 429。
const legacyBatchSize = 20

func (c *client) batchLegacy(calls []call) ([]string, error) {
	out := make([]string, len(calls))
	type req struct {
		JSONRPC string `json:"jsonrpc"`
		ID      int    `json:"id"`
		Method  string `json:"method"`
		Params  []any  `json:"params"`
	}
	var reqs []req
	var idx []int // reqs[j] 对应 calls[idx[j]]
	flush := func() error {
		if len(reqs) == 0 {
			return nil
		}
		var resps []struct {
			ID     int
			Result string
			Error  *struct {
				Code    int
				Message string
			}
		}
		if err := c.post(reqs, &resps); err != nil {
			return err
		}
		if len(resps) != len(reqs) {
			return fmt.Errorf("rpc batch: 发了 %d 个请求，回了 %d 个", len(reqs), len(resps))
		}
		for _, r := range resps {
			if r.Error != nil {
				return fmt.Errorf("rpc eth_call: %s (%d)", r.Error.Message, r.Error.Code)
			}
			if r.ID < 0 || r.ID >= len(idx) || out[idx[r.ID]] != "" || r.Result == "" {
				return fmt.Errorf("rpc batch: unexpected id %d", r.ID)
			}
			out[idx[r.ID]] = r.Result
		}
		reqs, idx = reqs[:0], idx[:0]
		return nil
	}
	for i, cl := range calls {
		balance := cl.to == multicall3 && strings.HasPrefix(cl.data, selEthBalance) && len(cl.data) == len(selEthBalance)+64
		if cl.to == multicall3 && !balance {
			n, ts, err := c.latestBlock()
			if err != nil {
				return nil, err
			}
			switch cl.data {
			case selMCBlockNumber:
				out[i] = "0x" + fmt.Sprintf("%064x", n)
			case selMCBlockTimestamp:
				out[i] = "0x" + fmt.Sprintf("%064x", ts)
			default:
				return nil, fmt.Errorf("Multicall3 不可用，无法回退调用 %s", cl.data)
			}
			continue
		}
		tag := c.blockTag
		if tag == "" {
			tag = "latest"
		}
		if balance {
			reqs = append(reqs, req{"2.0", len(reqs), "eth_getBalance", []any{"0x" + cl.data[len(cl.data)-40:], tag}})
		} else {
			reqs = append(reqs, req{"2.0", len(reqs), "eth_call", []any{map[string]string{"to": cl.to, "data": cl.data}, tag}})
		}
		idx = append(idx, i)
		if len(reqs) == legacyBatchSize {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	return out, flush()
}

func (c *client) latestBlock() (number, timestamp uint64, err error) {
	if c.latest == nil {
		var b struct{ Number, Timestamp string }
		tag := c.blockTag
		if tag == "" {
			tag = "latest"
		}
		if err = c.rpc("eth_getBlockByNumber", []any{tag, false}, &b); err != nil {
			return 0, 0, err
		}
		n, _ := strconv.ParseUint(b.Number, 0, 64)
		t, _ := strconv.ParseUint(b.Timestamp, 0, 64)
		c.latest = &[2]uint64{n, t}
	}
	return c.latest[0], c.latest[1], nil
}

func hexWord(n int) string { return fmt.Sprintf("%064x", n) }

// aggregate3((address target, bool allowFailure, bytes callData)[])
func encodeAggregate3(calls []call) string {
	return encodeCalls(calls, selAggregate3, hexWord(0)+hexWord(96))
}

// aggregate((address,bytes)[]) omits allowFailure and returns a block number.
func encodeStrict(calls []call) string { return encodeCalls(calls, "0x252dba42", hexWord(64)) }

func encodeCalls(calls []call, selector, tupleHead string) string {
	var heads, tails strings.Builder
	off := len(calls) * 32
	for _, cl := range calls {
		data := strings.TrimPrefix(cl.data, "0x")
		n := len(data) / 2
		padded := (n + 31) / 32 * 32
		heads.WriteString(hexWord(off))
		tails.WriteString(padAddr(cl.to) + tupleHead + hexWord(n) + data + strings.Repeat("0", (padded-n)*2))
		off += 2*32 + len(tupleHead)/2 + padded
	}
	return selector + hexWord(0x20) + hexWord(len(calls)) + heads.String() + tails.String()
}

// 返回 (bool success, bytes returnData)[]
func decodeAggregate3(hexData string, want int) ([]string, error) {
	d := strings.TrimPrefix(hexData, "0x")
	if n := wordInt(hexData, 1); n != want {
		return nil, fmt.Errorf("multicall: 期望 %d 个结果，得到 %d", want, n)
	}
	out := make([]string, want)
	for i := range out {
		elem := 64 + wordInt(hexData, 2+i) // 偏移相对数组内容起点（length 之后）
		if wordInt(hexData, elem/32) != 1 {
			return nil, fmt.Errorf("multicall: 第 %d 个调用 revert", i)
		}
		blob := elem + wordInt(hexData, elem/32+1)
		n := wordInt(hexData, blob/32)
		start := (blob + 32) * 2
		if len(d) < start+n*2 {
			return nil, fmt.Errorf("multicall: 返回数据被截断")
		}
		out[i] = "0x" + d[start:start+n*2]
	}
	return out, nil
}

// A second lane shares only the immutable transport and explicit block tag.
// Mutable fallback state is private to each lane.
func (c *client) pinnedLane() *client {
	return &client{fresh: c.fresh, freshBlock: c.freshBlock, url: c.url, blockTag: c.blockTag, noMulticall: c.noMulticall, http: http.Client{Transport: c.http.Transport}}
}
