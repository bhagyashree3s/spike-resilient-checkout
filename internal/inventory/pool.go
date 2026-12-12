// Package inventory is the fast allocator for sellable units, backed by Redis.
//
// Design:
//   - Every unit (seat or general-admission unit) has an integer id 1..N.
//   - Free units live in B bucket sets, unit u in bucket u % B. Each bucket has
//     its own hash tag ({event:b}) so buckets land on different Redis Cluster
//     slots: one hot item is spread over many keys instead of one hot key.
//     Which shard owns which slot is the cluster's choice, so the pre-drop
//     checklist verifies the spread (proposal §2.4).
//   - Allocation is a Lua script per bucket: SPOP a free unit and record an
//     "in-flight" marker (sorted set, score = expiry ms) in the same slot,
//     atomically. The marker tells the conservation check that the unit is on
//     its way to Postgres and must not be treated as leaked.
//
// Redis is NOT the source of truth. Postgres' unique index decides who owns a
// unit. If Redis loses writes (async replication + failover), it can hand the
// same unit out twice; the second insert fails in Postgres and the caller just
// takes another unit. The reconciler repairs Redis from Postgres afterwards.
package inventory

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// allocAny pops any free unit from one bucket and marks it in-flight.
var allocAny = redis.NewScript(`
local u = redis.call('SPOP', KEYS[1])
if not u then return false end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[1]), u)
return u
`)

// allocUnit takes one specific unit (a chosen seat) if it is free.
var allocUnit = redis.NewScript(`
if redis.call('SREM', KEYS[1], ARGV[1]) == 0 then return 0 end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[2]), ARGV[1])
return 1
`)

// release puts a unit back on sale and clears any in-flight marker.
var release = redis.NewScript(`
redis.call('ZREM', KEYS[2], ARGV[1])
return redis.call('SADD', KEYS[1], ARGV[1])
`)

type Pool struct {
	rdb         redis.UniversalClient
	buckets     int
	inflightTTL time.Duration

	// Per-process cache of buckets known to be empty, so a nearly sold-out
	// event doesn't cost B round trips per request. Short TTL: released units
	// become visible again within emptyTTL.
	emptyMu  sync.Mutex
	empty    map[string]time.Time
	emptyTTL time.Duration
}

func New(rdb redis.UniversalClient, buckets int, inflightTTL time.Duration) *Pool {
	if buckets <= 0 {
		buckets = 16
	}
	if inflightTTL <= 0 {
		inflightTTL = 30 * time.Second
	}
	return &Pool{rdb: rdb, buckets: buckets, inflightTTL: inflightTTL, empty: map[string]time.Time{}, emptyTTL: 250 * time.Millisecond}
}

func (p *Pool) Buckets() int { return p.buckets }

func (p *Pool) bucketOf(unit int) int { return unit % p.buckets }

func FreeKey(event string, b int) string     { return fmt.Sprintf("inv:{%s:%d}:free", event, b) }
func InflightKey(event string, b int) string { return fmt.Sprintf("inv:{%s:%d}:inflight", event, b) }

// Load replaces the free sets with exactly the given units and deletes the
// in-flight markers. Use it to seed a new event. It is not safe while
// reservations are happening (a unit on its way to Postgres would lose its
// marker and could be listed as free), so callers outside tests go through
// worker.ResetPool, which refuses if the event had recent reservations. To
// repair a live event, use worker.Conserve instead.
//
// The bucket count is fixed for an event's lifetime: unit u lives in bucket
// u % B, so changing B means a full reset before the sale opens.
func (p *Pool) Load(ctx context.Context, event string, free []int) error {
	pipe := p.rdb.Pipeline()
	for b := 0; b < p.buckets; b++ {
		pipe.Del(ctx, FreeKey(event, b), InflightKey(event, b))
	}
	batch := make(map[int][]any, p.buckets)
	flush := func(b int) {
		if len(batch[b]) > 0 {
			pipe.SAdd(ctx, FreeKey(event, b), batch[b]...)
			batch[b] = batch[b][:0]
		}
	}
	for _, u := range free {
		b := p.bucketOf(u)
		batch[b] = append(batch[b], u)
		if len(batch[b]) >= 1000 {
			flush(b)
		}
	}
	for b := 0; b < p.buckets; b++ {
		flush(b)
	}
	_, err := pipe.Exec(ctx)
	p.emptyMu.Lock()
	p.empty = map[string]time.Time{}
	p.emptyMu.Unlock()
	return err
}

// AllocateAny takes any free unit. ok=false with a nil error means sold out
// (as far as Redis knows).
//
// A bucket that errors (its shard failing over, a timeout) is skipped and the
// next one tried, so one bad shard doesn't fail the requests that happen to
// start there. If no unit was found and any bucket errored, the result is an
// error, not "sold out": the failed bucket may still hold units. An error can
// be ambiguous (the script ran but the reply was lost); that unit is left with
// an in-flight marker and conservation returns it once the marker expires.
func (p *Pool) AllocateAny(ctx context.Context, event string) (unit int, ok bool, err error) {
	start := rand.IntN(p.buckets)
	var failed int
	var lastErr error
	for i := 0; i < p.buckets; i++ {
		b := (start + i) % p.buckets
		if p.knownEmpty(event, b) {
			continue
		}
		res, err := allocAny.Run(ctx, p.rdb, []string{FreeKey(event, b), InflightKey(event, b)}, p.inflightTTL.Milliseconds()).Text()
		if errors.Is(err, redis.Nil) {
			p.markEmpty(event, b)
			continue
		}
		if err != nil {
			if ctx.Err() != nil { // out of time: don't try the other buckets
				return 0, false, err
			}
			failed, lastErr = failed+1, err
			continue
		}
		u, err := strconv.Atoi(res)
		if err != nil {
			return 0, false, fmt.Errorf("bad unit %q in pool: %w", res, err)
		}
		return u, true, nil
	}
	if failed > 0 {
		return 0, false, fmt.Errorf("no unit found, %d of %d buckets unavailable: %w", failed, p.buckets, lastErr)
	}
	return 0, false, nil
}

// AllocateUnit takes a specific unit if it is free.
func (p *Pool) AllocateUnit(ctx context.Context, event string, unit int) (bool, error) {
	b := p.bucketOf(unit)
	n, err := allocUnit.Run(ctx, p.rdb, []string{FreeKey(event, b), InflightKey(event, b)}, unit, p.inflightTTL.Milliseconds()).Int()
	return n == 1, err
}

// Ack clears the in-flight marker once Postgres owns the unit.
func (p *Pool) Ack(ctx context.Context, event string, unit int) error {
	return p.rdb.ZRem(ctx, InflightKey(event, p.bucketOf(unit)), unit).Err()
}

// Release puts a unit back on sale. Idempotent (it's a set).
func (p *Pool) Release(ctx context.Context, event string, unit int) error {
	b := p.bucketOf(unit)
	err := release.Run(ctx, p.rdb, []string{FreeKey(event, b), InflightKey(event, b)}, unit).Err()
	if err == nil {
		p.emptyMu.Lock()
		delete(p.empty, emptyKey(event, b))
		p.emptyMu.Unlock()
	}
	return err
}

// Remove takes a unit off sale without allocating it (conservation repair).
func (p *Pool) Remove(ctx context.Context, event string, unit int) error {
	return p.rdb.SRem(ctx, FreeKey(event, p.bucketOf(unit)), unit).Err()
}

// Available is the number of free units. Callers cache it; it is not per-request data.
func (p *Pool) Available(ctx context.Context, event string) (int64, error) {
	pipe := p.rdb.Pipeline()
	cmds := make([]*redis.IntCmd, p.buckets)
	for b := 0; b < p.buckets; b++ {
		cmds[b] = pipe.SCard(ctx, FreeKey(event, b))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	var total int64
	for _, c := range cmds {
		total += c.Val()
	}
	return total, nil
}

// Snapshot returns the free units and the units with a live in-flight marker,
// and drops expired markers.
func (p *Pool) Snapshot(ctx context.Context, event string) (free, inflight map[int]bool, err error) {
	now := strconv.FormatInt(time.Now().UnixMilli(), 10)
	pipe := p.rdb.Pipeline()
	frees := make([]*redis.StringSliceCmd, p.buckets)
	infl := make([]*redis.StringSliceCmd, p.buckets)
	for b := 0; b < p.buckets; b++ {
		frees[b] = pipe.SMembers(ctx, FreeKey(event, b))
	}
	for b := 0; b < p.buckets; b++ {
		pipe.ZRemRangeByScore(ctx, InflightKey(event, b), "-inf", now)
		infl[b] = pipe.ZRangeByScore(ctx, InflightKey(event, b), &redis.ZRangeBy{Min: "(" + now, Max: "+inf"})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, err
	}
	free, inflight = map[int]bool{}, map[int]bool{}
	for b := 0; b < p.buckets; b++ {
		for _, s := range frees[b].Val() {
			if u, err := strconv.Atoi(s); err == nil {
				free[u] = true
			}
		}
		for _, s := range infl[b].Val() {
			if u, err := strconv.Atoi(s); err == nil {
				inflight[u] = true
			}
		}
	}
	return free, inflight, nil
}

func emptyKey(event string, b int) string { return event + ":" + strconv.Itoa(b) }

func (p *Pool) knownEmpty(event string, b int) bool {
	p.emptyMu.Lock()
	defer p.emptyMu.Unlock()
	until, ok := p.empty[emptyKey(event, b)]
	return ok && time.Now().Before(until)
}

func (p *Pool) markEmpty(event string, b int) {
	p.emptyMu.Lock()
	p.empty[emptyKey(event, b)] = time.Now().Add(p.emptyTTL)
	p.emptyMu.Unlock()
}
