// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multiks

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/session"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	// ErrEmptyKeyspace is returned when an empty keyspace name is requested.
	ErrEmptyKeyspace = errors.New("keyspace name must not be empty")
	// ErrManagerClosed is returned when Acquire is called on a closed Manager.
	ErrManagerClosed = errors.New("multi-keyspace manager is closed")
	// ErrMaxActiveKeyspacesReached is returned when all MaxActive slots hold active connections.
	ErrMaxActiveKeyspacesReached = errors.New("maximum active keyspaces reached with no idle keyspaces to evict")
)

const (
	defaultIdleTimeout      = 5 * time.Minute
	defaultDDLIdleTimeout   = 30 * time.Second
	defaultMaxActive        = 1000
	minSweepInterval        = 200 * time.Millisecond
	defaultSweepInterval    = 15 * time.Second
	defaultHydrationTimeout = 30 * time.Second
)

// Config configures a multi-keyspace Manager.
type Config struct {
	IdleTimeout     time.Duration
	DDLIdleTimeout  time.Duration
	SweepInterval   time.Duration
	MaxActive       int
	SharedTransport bool
	RunDDL          bool
	LazyDDL         bool
}

// ConfigFromGlobal builds a Config from global TiDB configuration.
func ConfigFromGlobal() Config {
	mk := config.GetGlobalConfig().MultiKeyspace
	idleTimeout := defaultIdleTimeout
	if mk.IdleTimeout != "" {
		if d, err := time.ParseDuration(mk.IdleTimeout); err == nil && d >= 0 {
			idleTimeout = d
		}
	}
	ddlIdleTimeout := time.Duration(0)
	if mk.DDLIdleTimeout != "" {
		if d, err := time.ParseDuration(mk.DDLIdleTimeout); err == nil && d >= 0 {
			ddlIdleTimeout = d
		}
	}
	maxActive := mk.MaxActiveKeyspaces
	if maxActive <= 0 {
		maxActive = defaultMaxActive
	}
	return Config{
		IdleTimeout:     idleTimeout,
		DDLIdleTimeout:  ddlIdleTimeout,
		MaxActive:       maxActive,
		SharedTransport: mk.SharedTransport,
		RunDDL:          mk.RunDDL,
		LazyDDL:         mk.LazyDDL,
	}
}

// HydrateFunc opens storage and bootstraps a thin Domain for keyspaceName.
type HydrateFunc func(ctx context.Context, keyspaceName string) (kv.Storage, *domain.Domain, error)

// CloseRuntimeFunc tears down a single keyspace runtime on eviction or shutdown.
type CloseRuntimeFunc func(store kv.Storage, dom *domain.Domain)

// RuntimeStatus describes one hydrated keyspace entry in StatusSnapshot.
type RuntimeStatus struct {
	Keyspace         string        `json:"keyspace"`
	State            string        `json:"state"`
	DDLState         string        `json:"ddl_state,omitempty"`
	ActiveConns      int64         `json:"active_conns"`
	ActiveQueries    int64         `json:"active_queries"`
	RejectedQueries  int64         `json:"rejected_queries"`
	MemConsumedBytes int64         `json:"mem_consumed_bytes"`
	HydratedAt       time.Time     `json:"hydrated_at"`
	HydrateDuration  time.Duration `json:"hydrate_duration_ns"`
	HydrateMs        float64       `json:"hydrate_ms"`
	LastActiveAt     time.Time     `json:"last_active_at"`
	LastIdleAt       *time.Time    `json:"last_idle_at,omitempty"`
}

// StatusSnapshot is a point-in-time summary of a Manager's state.
type StatusSnapshot struct {
	ActiveKeyspaces   int             `json:"active_keyspaces"`
	WarmIdleKeyspaces int             `json:"warm_idle_keyspaces"`
	TotalHydrated     int             `json:"total_hydrated"`
	MaxActive         int             `json:"max_active"`
	IdleTimeout       string          `json:"idle_timeout"`
	SharedTransport   bool            `json:"shared_transport"`
	TotalHydrations   int64           `json:"total_hydrations"`
	TotalEvictions    int64           `json:"total_evictions"`
	Runtimes          []RuntimeStatus `json:"runtimes"`
}

type runtimeEntry struct {
	keyspace        string
	tenant          *TenantRuntime
	activeConns     int64
	hydratedAt      time.Time
	hydrateDuration time.Duration
	lastActiveAt    time.Time
	lastIdleAt      time.Time
	evicting        bool
}

type hydrateCall struct {
	done  chan struct{}
	entry *runtimeEntry
	err   error
}

// Handle represents a single active connection's reference to a hydrated keyspace.
// Callers must invoke Release() when the connection closes.
type Handle struct {
	mgr         *Manager
	entry       *runtimeEntry
	releaseOnce sync.Once
}

// Keyspace returns the target keyspace name.
func (h *Handle) Keyspace() string {
	return h.entry.keyspace
}

// TenantRuntime returns the cohesive TenantRuntime container for this keyspace.
func (h *Handle) TenantRuntime() *TenantRuntime {
	return h.entry.tenant
}

// Store returns the keyspace's kv.Storage.
func (h *Handle) Store() kv.Storage {
	return h.entry.tenant.Store()
}

// Domain returns the keyspace's thin *domain.Domain.
func (h *Handle) Domain() *domain.Domain {
	return h.entry.tenant.Domain()
}

// Release decrements the keyspace's active connection count.
func (h *Handle) Release() {
	h.releaseOnce.Do(func() {
		h.mgr.release(h.entry)
	})
}

// Option customizes a Manager instance.
type Option func(*Manager)

// WithHydrateFunc overrides the keyspace hydration function (primarily for tests).
func WithHydrateFunc(fn HydrateFunc) Option {
	return func(m *Manager) {
		m.hydrateFn = fn
		m.customHydrator = true
	}
}

// WithCloseRuntimeFunc overrides runtime teardown (primarily for tests).
func WithCloseRuntimeFunc(fn CloseRuntimeFunc) Option {
	return func(m *Manager) {
		m.closeRuntimeFn = fn
	}
}

// Manager manages lazy hydration, reference counting, and TTL/LRU eviction of
// co-hosted TenantRuntimes inside a single PodRuntime.
type Manager struct {
	pod            *PodRuntime
	cfg            Config
	hydrateFn      HydrateFunc
	closeRuntimeFn CloseRuntimeFunc
	onHydrateFn    func(keyspace string, dom *domain.Domain)
	customHydrator bool

	mu        sync.Mutex
	closed    bool
	entries   map[string]*runtimeEntry
	hydrating map[string]*hydrateCall
	evicting  map[string]chan struct{}

	totalHydrations atomic.Int64
	totalEvictions  atomic.Int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewManager creates and starts a multi-keyspace Manager.
func NewManager(cfg Config, opts ...Option) *Manager {
	if cfg.SweepInterval <= 0 {
		minTimeout := defaultSweepInterval * 2
		if cfg.IdleTimeout > 0 && cfg.IdleTimeout < minTimeout {
			minTimeout = cfg.IdleTimeout
		}
		if cfg.DDLIdleTimeout > 0 && cfg.DDLIdleTimeout < minTimeout {
			minTimeout = cfg.DDLIdleTimeout
		}
		if minTimeout/2 < defaultSweepInterval {
			cfg.SweepInterval = max(minTimeout/2, minSweepInterval)
		} else {
			cfg.SweepInterval = defaultSweepInterval
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:       cfg,
		entries:   make(map[string]*runtimeEntry),
		hydrating: make(map[string]*hydrateCall),
		evicting:  make(map[string]chan struct{}),
		ctx:       ctx,
		cancel:    cancel,
	}
	m.hydrateFn = m.defaultHydrate
	m.closeRuntimeFn = m.defaultCloseRuntime
	for _, opt := range opts {
		opt(m)
	}
	if m.pod == nil {
		m.pod = &PodRuntime{
			cfg:                 cfg,
			newCollationEnabled: collate.NewCollationEnabled(),
			mdlEnabled:          true,
			mgr:                 m,
		}
	}
	if m.cfg.IdleTimeout > 0 || m.cfg.DDLIdleTimeout > 0 {
		m.wg.Add(1)
		go m.sweepLoop()
	}
	return m
}

// PodRuntime returns the owning PodRuntime container for this Manager.
func (m *Manager) PodRuntime() *PodRuntime {
	return m.pod
}

func (m *Manager) defaultHydrate(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
	cfg := config.GetGlobalConfig()
	var fullPath string
	if cfg.Store == config.StoreTypeTiKV {
		// Multi-keyspace frontend nodes delegate GC to external/control-plane
		// workers and opt into the pooled shared PD/TiKV transport.
		params := []string{"keyspaceName=" + ks, "disableGC=true"}
		if m.cfg.SharedTransport {
			params = append(params, "sharedTransport=true")
		}
		fullPath = fmt.Sprintf("%s://%s?%s", cfg.Store, cfg.Path, strings.Join(params, "&"))
	} else {
		fullPath = fmt.Sprintf("%s://%s?keyspaceName=%s", cfg.Store, cfg.Path, ks)
	}

	store, err := kvstore.New(fullPath)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	initStoreExternalWorkloadManager(ctx, store, cfg.ExternalWorkload)
	if m.cfg.RunDDL {
		if err := ddl.StartOwnerManager(m.ctx, store); err != nil {
			closeStoreExternalWorkloadManager(store)
			_ = store.Close()
			return nil, nil, errors.Trace(err)
		}
	}
	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, store, m.cfg.RunDDL, m.cfg.LazyDDL)
	if err != nil {
		if m.cfg.RunDDL {
			ddl.CloseOwnerManager(store)
		}
		closeStoreExternalWorkloadManager(store)
		_ = store.Close()
		return nil, nil, errors.Trace(err)
	}
	return store, dom, nil
}

func (m *Manager) defaultCloseRuntime(store kv.Storage, dom *domain.Domain) {
	if dom != nil {
		dom.Close()
	}
	if m.cfg.RunDDL && store != nil {
		ddl.CloseOwnerManager(store)
	}
	closeStoreExternalWorkloadManager(store)
	if store != nil {
		if err := store.Close(); err != nil {
			logutil.BgLogger().Warn("failed to close evicted keyspace store",
				zap.String("keyspace", store.GetKeyspace()),
				zap.Error(err))
		}
	}
}

func initStoreExternalWorkloadManager(ctx context.Context, store kv.Storage, cfg config.ExternalWorkload) {
	if !deploymode.IsStarter() || !cfg.Enable || store == nil {
		return
	}
	meta := store.GetCodec().GetKeyspaceMeta()
	if meta == nil {
		logutil.BgLogger().Warn("external workload controller enabled but keyspace meta is unavailable; continuing without external workload coordination",
			zap.String("keyspace", store.GetKeyspace()))
		return
	}
	mgr, err := extworkload.NewManager(ctx, meta, cfg)
	if err != nil {
		logutil.BgLogger().Warn("failed to initialize external workload manager for keyspace; continuing without external workload coordination",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Error(err))
		return
	}
	extworkload.SetManagerForStore(store, mgr)
}

func closeStoreExternalWorkloadManager(store kv.Storage) {
	mgr := extworkload.GetManagerFromStore(store)
	if mgr == nil {
		return
	}
	extworkload.SetManagerForStore(store, nil)
	if err := mgr.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close keyspace external workload manager",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Error(err))
	}
}

// Acquire returns a Handle for keyspaceName, lazily hydrating its thin runtime
// on first use. Concurrent Acquire calls for the same cold keyspace coalesce
// via singleflight.
func (m *Manager) Acquire(ctx context.Context, keyspaceName string) (*Handle, error) {
	if keyspaceName == "" {
		return nil, ErrEmptyKeyspace
	}

	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrManagerClosed
		}

		// Fast path: already hydrated and not being evicted.
		if entry, ok := m.entries[keyspaceName]; ok && !entry.evicting {
			entry.activeConns++
			entry.lastActiveAt = time.Now()
			m.mu.Unlock()
			return &Handle{mgr: m, entry: entry}, nil
		}

		// Wait for any in-flight eviction of this same keyspace to finish
		// tearing down Domain, DDL OwnerManager, and Storage before starting
		// re-hydration so teardown and re-open never race on per-keyspace
		// registries (domap, globalOwnerManagers, storeCache).
		if evictDone, ok := m.evicting[keyspaceName]; ok {
			m.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-evictDone:
			}
			continue
		}

		// Coalesce concurrent cold hydrations for the same keyspace.
		if call, ok := m.hydrating[keyspaceName]; ok {
			m.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-call.done:
			}
			if call.err != nil {
				return nil, call.err
			}
			// Loop around to atomically claim an activeConns reference on the
			// now-installed entry (or retry if it was evicted in the meantime).
			continue
		}

		// Enforce MaxActive by LRU-evicting an idle keyspace if needed.
		var lruEvict *runtimeEntry
		var lruEvictDone chan struct{}
		if m.cfg.MaxActive > 0 && len(m.entries)+len(m.hydrating) >= m.cfg.MaxActive {
			lruEvict = m.pickLRUIdleLocked()
			if lruEvict == nil {
				m.mu.Unlock()
				return nil, errors.Annotatef(ErrMaxActiveKeyspacesReached, "max=%d keyspace=%s", m.cfg.MaxActive, keyspaceName)
			}
			lruEvict.evicting = true
			delete(m.entries, lruEvict.keyspace)
			lruEvictDone = make(chan struct{})
			m.evicting[lruEvict.keyspace] = lruEvictDone
		}

		call := &hydrateCall{done: make(chan struct{})}
		m.hydrating[keyspaceName] = call
		m.wg.Add(1)
		m.mu.Unlock()

		// Run hydration in a detached manager-owned goroutine so a single
		// canceled client handshake cannot poison sibling connections coalesced
		// on the same cold keyspace.
		go func(evict *runtimeEntry, evictDone chan struct{}) {
			defer m.wg.Done()
			if evict != nil {
				m.closeEvicted(evict, "lru", evictDone)
			}
			hydrateCtx, cancelHydrate := context.WithTimeout(m.ctx, defaultHydrationTimeout)
			start := time.Now()
			store, dom, err := m.hydrateFn(hydrateCtx, keyspaceName)
			cancelHydrate()
			elapsed := time.Since(start)

			m.mu.Lock()
			hook := m.onHydrateFn
			m.mu.Unlock()
			if err == nil && hook != nil && dom != nil {
				hook(keyspaceName, dom)
			}

			m.mu.Lock()
			delete(m.hydrating, keyspaceName)
			if err != nil {
				call.err = err
				close(call.done)
				m.mu.Unlock()
				return
			}
			if m.closed {
				call.err = ErrManagerClosed
				close(call.done)
				m.mu.Unlock()
				m.closeRuntimeFn(store, dom)
				return
			}

			now := time.Now()
			entry := &runtimeEntry{
				keyspace:        keyspaceName,
				tenant:          newTenantRuntime(m.pod, keyspaceName, store, dom, now, elapsed),
				activeConns:     0,
				hydratedAt:      now,
				hydrateDuration: elapsed,
				lastActiveAt:    now,
				lastIdleAt:      now,
			}
			m.entries[keyspaceName] = entry
			call.entry = entry
			m.totalHydrations.Add(1)
			close(call.done)
			m.mu.Unlock()

			logutil.BgLogger().Info("hydrated thin keyspace runtime",
				zap.String("keyspace", keyspaceName),
				zap.Duration("cost", elapsed))
		}(lruEvict, lruEvictDone)

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.done:
		}
		if call.err != nil {
			return nil, call.err
		}
		// Loop around to atomically claim an activeConns reference on the
		// now-installed entry (or retry if it was evicted in the meantime).
	}
}

func (m *Manager) pickLRUIdleLocked() *runtimeEntry {
	var victim *runtimeEntry
	for _, entry := range m.entries {
		if entry.activeConns > 0 || entry.evicting {
			continue
		}
		if victim == nil || entry.lastIdleAt.Before(victim.lastIdleAt) {
			victim = entry
		}
	}
	return victim
}

func (m *Manager) release(entry *runtimeEntry) {
	m.mu.Lock()
	if entry.activeConns > 0 {
		entry.activeConns--
	}
	now := time.Now()
	entry.lastActiveAt = now
	if entry.activeConns == 0 {
		entry.lastIdleAt = now
	}
	m.mu.Unlock()
}

func (m *Manager) sweepLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.cfg.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			if m.cfg.DDLIdleTimeout > 0 {
				m.sleepIdleDDL(m.cfg.DDLIdleTimeout)
			}
			if m.cfg.IdleTimeout > 0 {
				m.sweepIdle(m.cfg.IdleTimeout)
			}
		}
	}
}

// SleepIdleDDLNow puts all hydrated keyspaces whose DDL runtime has been idle
// for at least ddlIdleTimeout to sleep, returning the number of slept runtimes.
func (m *Manager) SleepIdleDDLNow(ddlIdleTimeout time.Duration) int {
	return m.sleepIdleDDL(ddlIdleTimeout)
}

func (m *Manager) sleepIdleDDL(ddlIdleTimeout time.Duration) int {
	if ddlIdleTimeout <= 0 {
		return 0
	}
	m.mu.Lock()
	doms := make([]*domain.Domain, 0, len(m.entries))
	for _, entry := range m.entries {
		if entry.evicting || entry.tenant == nil {
			continue
		}
		if dom := entry.tenant.Domain(); dom != nil {
			doms = append(doms, dom)
		}
	}
	m.mu.Unlock()

	slept := 0
	for _, dom := range doms {
		if dom.SleepThinDDLIfIdle(ddlIdleTimeout) {
			slept++
		}
	}
	return slept
}

// EvictIdleNow immediately evicts all keyspaces that currently have zero active
// connections, returning the number of evicted runtimes.
func (m *Manager) EvictIdleNow() int {
	return m.sweepIdle(0)
}

func (m *Manager) sweepIdle(idleTimeout time.Duration) int {
	now := time.Now()
	type victim struct {
		entry *runtimeEntry
		done  chan struct{}
	}
	var victims []victim

	m.mu.Lock()
	for ks, entry := range m.entries {
		if entry.activeConns > 0 || entry.evicting {
			continue
		}
		if idleTimeout > 0 && now.Sub(entry.lastIdleAt) < idleTimeout {
			continue
		}
		entry.evicting = true
		delete(m.entries, ks)
		done := make(chan struct{})
		m.evicting[ks] = done
		victims = append(victims, victim{entry: entry, done: done})
	}
	m.mu.Unlock()

	for _, v := range victims {
		m.closeEvicted(v.entry, "idle_ttl", v.done)
	}
	return len(victims)
}

func (m *Manager) closeEvicted(entry *runtimeEntry, reason string, done chan struct{}) {
	defer func() {
		if done != nil {
			m.mu.Lock()
			if m.evicting[entry.keyspace] == done {
				delete(m.evicting, entry.keyspace)
			}
			close(done)
			m.mu.Unlock()
		}
	}()
	start := time.Now()
	if entry.tenant != nil {
		entry.tenant.close(m.closeRuntimeFn)
	}
	m.totalEvictions.Add(1)
	logutil.BgLogger().Info("evicted thin keyspace runtime",
		zap.String("keyspace", entry.keyspace),
		zap.String("reason", reason),
		zap.Duration("closeCost", time.Since(start)))
}

// SnapshotStatus returns a point-in-time status summary of all hydrated keyspaces.
func (m *Manager) SnapshotStatus() StatusSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	snap := StatusSnapshot{
		TotalHydrated:   len(m.entries),
		MaxActive:       m.cfg.MaxActive,
		IdleTimeout:     m.cfg.IdleTimeout.String(),
		SharedTransport: m.cfg.SharedTransport,
		TotalHydrations: m.totalHydrations.Load(),
		TotalEvictions:  m.totalEvictions.Load(),
		Runtimes:        make([]RuntimeStatus, 0, len(m.entries)),
	}
	for _, e := range m.entries {
		var (
			ddlState                 string
			activeQ, rejectedQ, memB int64
		)
		if e.tenant != nil {
			if dom := e.tenant.Domain(); dom != nil {
				ddlState = dom.ThinDDLState()
				activeQ, rejectedQ, memB = dom.ThinMetrics()
			}
		}
		st := RuntimeStatus{
			Keyspace:         e.keyspace,
			DDLState:         ddlState,
			ActiveConns:      e.activeConns,
			ActiveQueries:    activeQ,
			RejectedQueries:  rejectedQ,
			MemConsumedBytes: memB,
			HydratedAt:       e.hydratedAt,
			HydrateDuration:  e.hydrateDuration,
			HydrateMs:        float64(e.hydrateDuration.Microseconds()) / 1000.0,
			LastActiveAt:     e.lastActiveAt,
		}
		if e.activeConns > 0 {
			st.State = "active"
			snap.ActiveKeyspaces++
		} else {
			st.State = "warm_idle"
			snap.WarmIdleKeyspaces++
			idleAt := e.lastIdleAt
			st.LastIdleAt = &idleAt
		}
		snap.Runtimes = append(snap.Runtimes, st)
	}
	slices.SortFunc(snap.Runtimes, func(a, b RuntimeStatus) int {
		return strings.Compare(a.Keyspace, b.Keyspace)
	})
	return snap
}

// SetOnHydrateHook registers a callback invoked whenever a keyspace Domain is
// hydrated (and immediately for any runtimes already hydrated).
func (m *Manager) SetOnHydrateHook(fn func(keyspace string, dom *domain.Domain)) {
	type pair struct {
		ks  string
		dom *domain.Domain
	}
	m.mu.Lock()
	m.onHydrateFn = fn
	var existing []pair
	if fn != nil {
		for ks, e := range m.entries {
			if !e.evicting && e.tenant != nil {
				if dom := e.tenant.Domain(); dom != nil {
					existing = append(existing, pair{ks: ks, dom: dom})
				}
			}
		}
	}
	m.mu.Unlock()
	for _, p := range existing {
		fn(p.ks, p.dom)
	}
}

// AcquireHydratedForRPC pins an already-hydrated keyspace runtime matching
// keyspaceName or keyspaceID (falling back to any currently hydrated runtime
// ONLY when both keyspaceName and keyspaceID are unspecified) so TiDB's
// internal gRPC Coprocessor service can serve requests safely without racing
// against idle eviction or leaking cross-tenant Domains. Callers must call
// Release() on the returned Handle when done.
func (m *Manager) AcquireHydratedForRPC(keyspaceName string, keyspaceID uint32) (*Handle, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}

	var chosen *runtimeEntry
	switch {
	case keyspaceName != "":
		if e, ok := m.entries[keyspaceName]; ok && !e.evicting && e.tenant != nil && e.tenant.Domain() != nil {
			chosen = e
		}
	case keyspaceID != 0:
		for _, e := range m.entries {
			if e.evicting || e.tenant == nil || e.tenant.Domain() == nil {
				continue
			}
			if e.tenant.KeyspaceID() == keyspaceID {
				chosen = e
				break
			}
		}
	default:
		for _, e := range m.entries {
			if !e.evicting && e.tenant != nil && e.tenant.Domain() != nil {
				chosen = e
				break
			}
		}
	}
	if chosen == nil {
		return nil, false
	}
	chosen.activeConns++
	chosen.lastActiveAt = time.Now()
	return &Handle{mgr: m, entry: chosen}, true
}

// Close stops background sweeping, closes all hydrated TenantRuntimes, and
// releases Pod-level shared infrastructure when using the production hydrator.
func (m *Manager) Close() {
	if m.pod != nil {
		m.pod.Close()
		return
	}
	m.closeFromPod()
}

func (m *Manager) closeFromPod() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	toClose := make([]*runtimeEntry, 0, len(m.entries))
	for ks, e := range m.entries {
		e.evicting = true
		toClose = append(toClose, e)
		delete(m.entries, ks)
	}
	m.mu.Unlock()

	m.cancel()
	m.wg.Wait()

	for _, e := range toClose {
		if e.tenant != nil {
			e.tenant.close(m.closeRuntimeFn)
		}
	}
	if m.pod != nil {
		m.pod.releaseSharedInfra(m.customHydrator)
	}
}
