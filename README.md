# SHE-Radar

Read-only BNB Smart Chain validator snapshots. Go 1.26+, standard library.

    go test ./...
    go build -o bin/she-radar .
    export YIELD_RADAR_RPC=https://your-bsc-node
    bin/she-radar --once > snapshot.json
    bin/she-radar

GET /v1/snapshot on 127.0.0.1:8788 (override SHE_LISTEN). Deploy behind an authenticated or rate-limited gateway before exposing the listener. Optional YIELD_RADAR_TOPOLOGY points to a writable file for public call hints. Values are always reread. Failures are not zero observations.

## she.market.v1

ChainID 56, Block, Hash and Time identify one pinned UTC observation. Nodes maps full operator addresses to public metadata, commission as a fraction, decimal integer PoolWei, SupplyWei and SelfSharesWei, jailed state and static Election ranks, margins and roles. Monikers are display text only. Validators lists the active set and CurrentRole. IncomeWei is accrued pre-commission gas. NetIncomeWei floors income times (10000 minus commission basis points) divided by 10000. AccruedYield estimates that net income per unit of current pool with no future gas extrapolation. It can change with participation or eligibility and is not a guaranteed payout. FeeRate / FeeBase, MinChangeWei and MinSelfWei are protocol observations. No portfolio, route planning, signing or transaction endpoint.

The private process interface `--coordinated` emits a provisional `she.market.v1.pending-hash` snapshot for a matching Executor. Never publish it directly. Executor must verify the pinned block hash after all reads before releasing results. Standalone Radar performs its own final check.
