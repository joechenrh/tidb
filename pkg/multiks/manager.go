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
	"net/url"
	"runtime"
	"runtime/metrics"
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
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/naming"
	tikvcfg "github.com/tikv/client-go/v2/config"
	tikvutil "github.com/tikv/client-go/v2/util"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
)

var (
	errEmptyKeyspace             = errors.New("keyspace name must not be empty")
	errInvalidKeyspace           = errors.New("invalid keyspace name")
	errManagerClosed             = errors.New("multi-keyspace manager is closed")
	errMaxActiveKeyspacesReached = errors.New("maximum active keyspaces reached with no idle keyspaces to evict")
)

const (
	minSweepInterval        = 200 * time.Millisecond
	defaultSweepInterval    = 15 * time.Second
	defaultHydrationTimeout = 30 * time.Second
)

// Config configures a multi-keyspace Manager.
type Config struct {
	RequirePlacement          bool
	IdleTimeout               time.Duration
	DDLIdleTimeout            time.Duration
	FreezeIdleTimeout         time.Duration
	SweepInterval             time.Duration
	PerKeyspaceMaxConnections int
	MaxActive                 int
	SharedTransport           bool
	SharedPlanCacheMB         int64
	RunDDL                    bool
	LazyDDL                   bool
}

// ConfigFromGlobal builds a Config from global TiDB configuration.
func ConfigFromGlobal() Config {
	mk := config.GetGlobalConfig().MultiKeyspace
	var idleTimeout time.Duration
	if mk.IdleTimeout != "" {
		if d, err := time.ParseDuration(mk.IdleTimeout); err == nil && d >= 0 {
			idleTimeout = d
		}
	}
	var ddlIdleTimeout time.Duration
	if mk.DDLIdleTimeout != "" {
		if d, err := time.ParseDuration(mk.DDLIdleTimeout); err == nil && d >= 0 {
			ddlIdleTimeout = d
		}
	}
	freezeIdleTimeout, _ := time.ParseDuration(mk.FreezeIdleTimeout)
	return Config{
		FreezeIdleTimeout:         max(0, freezeIdleTimeout),
		RequirePlacement:          mk.RequirePlacement,
		IdleTimeout:               idleTimeout,
		DDLIdleTimeout:            ddlIdleTimeout,
		PerKeyspaceMaxConnections: mk.PerKeyspaceMaxConnections,
		MaxActive:                 mk.MaxActiveKeyspaces,
		SharedTransport:           mk.SharedTransport,
		SharedPlanCacheMB:         mk.SharedPlanCacheMB,
		RunDDL:                    mk.RunDDL,
		LazyDDL:                   mk.LazyDDL,
	}
}

// HydrateFunc opens storage and bootstraps a MultiKS Domain for keyspaceName.
type HydrateFunc func(ctx context.Context, keyspaceName string) (kv.Storage, *domain.Domain, error)

// CloseRuntimeFunc tears down a single keyspace runtime on eviction or shutdown.
type CloseRuntimeFunc func(store kv.Storage, dom *domain.Domain)

// RuntimeStatus describes one hydrated keyspace entry in StatusSnapshot.
type RuntimeStatus struct {
	FrozenBytes      uint64        `json:"frozen_bytes"`
	FrozenTables     int           `json:"frozen_tables"`
	ThawCount        int64         `json:"thaw_count"`
	LastThawMs       float64       `json:"last_thaw_ms"`
	ReadRU           float64       `json:"read_ru"`
	WriteRU          float64       `json:"write_ru"`
	PlacementEpoch   uint64        `json:"placement_epoch"`
	Pinned           bool          `json:"pinned"`
	InTransConns     int           `json:"in_trans_conns"`
	Keyspace         string        `json:"keyspace"`
	State            string        `json:"state"` // Retained for existing status clients.
	RuntimeState     string        `json:"runtime_state"`
	DDLState         string        `json:"ddl_state,omitempty"`
	ActiveConns      int64         `json:"active_conns"`
	ISV2Bytes        uint64        `json:"isv2_bytes"`
	ISV2CachedTables int           `json:"isv2_cached_tables"`
	ISV2Tables       int           `json:"isv2_tables"`
	ISV2UserTables   int           `json:"isv2_user_tables"`
	TotalQueries     int64         `json:"total_queries"`
	HeavyQueries     int64         `json:"heavy_queries"`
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
	ConnectedIdleKeyspaces int             `json:"connected_idle_keyspaces"`
	DrainingKeyspaces      int             `json:"draining_keyspaces"`
	ActiveKeyspaces        int             `json:"active_keyspaces"`
	FrozenKeyspaces        int             `json:"frozen_keyspaces"`
	WarmIdleKeyspaces      int             `json:"warm_idle_keyspaces"`
	TotalHydrated          int             `json:"total_hydrated"`
	MaxActive              int             `json:"max_active"`
	IdleTimeout            string          `json:"idle_timeout"`
	SharedTransport        bool            `json:"shared_transport"`
	TotalHydrations        int64           `json:"total_hydrations"`
	TotalEvictions         int64           `json:"total_evictions"`
	HeapAllocBytes         uint64          `json:"heap_alloc_bytes"`
	HeapInuseBytes         uint64          `json:"heap_inuse_bytes"`
	Goroutines             int             `json:"goroutines"`
	Runtimes               []RuntimeStatus `json:"runtimes"`
}

type runtimeEntry struct {
	ruDispatcher    *ruDispatcher
	ruClient        *ruClient
	ruCleanup       func()
	tenantCtx       CloudTenantContext
	keyspace        string
	keyspaceID      uint32
	activeConns     int64
	hydratedAt      time.Time
	hydrateDuration time.Duration
	lastActiveAt    time.Time
	lastIdleAt      time.Time

	mu    sync.RWMutex
	store kv.Storage
	dom   *domain.Domain
	guard *tenantGuard
}

func newRuntimeEntry(keyspace string, store kv.Storage, dom *domain.Domain) *runtimeEntry {
	name, ksID := kv.KeyspaceInfo(store)
	if name == "" {
		name = keyspace
	}
	return &runtimeEntry{
		keyspace:   keyspace,
		keyspaceID: ksID,
		tenantCtx:  CloudTenantContext{KeyspaceName: name, KeyspaceID: ksID},
		store:      store,
		dom:        dom,
	}
}

func (m *Manager) initRUInterceptor(ctx context.Context, e *runtimeEntry) error {
	if m.ruDispatcher == nil {
		return nil
	}
	e.ruDispatcher = m.ruDispatcher
	var controller rmclient.ResourceGroupKVInterceptor
	if m.ruFactory != nil {
		// Reserve may change the group while the factory runs. Recheck at publication.
		m.mu.Lock()
		if rec := m.placements[e.keyspace]; rec != nil {
			e.setTenantContext(rec.ctx)
		}
		m.mu.Unlock()
		var err error
		controller, e.ruCleanup, err = m.ruFactory(ctx, e.store, e.dom, e.tenantCtx)
		if err != nil {
			return err
		}
	} else if e.dom != nil {
		if ctrl := e.dom.ResourceGroupsController(); ctrl != nil {
			controller = ctrl
		}
	}
	if store, ok := e.store.(ruStore); ok {
		route := ruRoute{group: e.tenantCtx.EffectiveResourceGroup(), controller: controller, total: tikvutil.NewRUDetails()}
		var err error
		e.ruClient, err = m.ruDispatcher.bind(store, e.keyspaceID, route)
		return err
	}
	return nil
}

func (e *runtimeEntry) storage() kv.Storage {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.store
}

func (e *runtimeEntry) domain() *domain.Domain {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.dom
}

func (e *runtimeEntry) close(closeFn CloseRuntimeFunc) {
	e.mu.Lock()
	store := e.store
	dom := e.dom
	e.store = nil
	e.dom = nil
	e.mu.Unlock()

	if closeFn != nil {
		closeFn(store, dom)
	}
	if e.ruClient != nil {
		e.ruDispatcher.unbind(e.keyspaceID)
	}
	if e.ruCleanup != nil {
		e.ruCleanup()
	}
}

type hydrateCall struct {
	done chan struct{}
	err  error
}

// Handle represents a single active connection's reference to a hydrated keyspace.
// Callers must invoke Release() when the connection closes.
type Handle struct {
	tenantCtx   CloudTenantContext
	mgr         *Manager
	entry       *runtimeEntry
	releaseOnce sync.Once
}

// Keyspace returns the target keyspace name.
func (h *Handle) Keyspace() string {
	return h.entry.keyspace
}

// Store returns the keyspace's kv.Storage.
func (h *Handle) Store() kv.Storage {
	return h.entry.storage()
}

// Domain returns the keyspace's MultiKS *domain.Domain.
func (h *Handle) Domain() *domain.Domain {
	return h.entry.domain()
}

// Release decrements the keyspace's active connection count.
func (h *Handle) Release() {
	h.releaseOnce.Do(func() {
		h.mgr.release(h.entry)
	})
}

// Option customizes a Manager instance.
type Option func(*Manager)

type ruInterceptorFactory func(context.Context, kv.Storage, *domain.Domain, CloudTenantContext) (rmclient.ResourceGroupKVInterceptor, func(), error)

// WithRUInterceptorFactory overrides the domain controller for each hydrated tenant.
func WithRUInterceptorFactory(fn ruInterceptorFactory) Option {
	return func(m *Manager) { m.ruFactory = fn }
}

// WithHydrateFunc overrides the keyspace hydration function (primarily for tests).
func WithHydrateFunc(fn HydrateFunc) Option {
	return func(m *Manager) {
		m.hydrateFn = fn
	}
}

// WithCloseRuntimeFunc overrides runtime teardown (primarily for tests).
func WithCloseRuntimeFunc(fn CloseRuntimeFunc) Option {
	return func(m *Manager) {
		m.closeRuntimeFn = fn
	}
}

// Manager manages lazy hydration, reference counting, and TTL/LRU eviction of
// co-hosted keyspace runtimes.
type Manager struct {
	serverID          atomic.Uint64
	serverIDSession   *concurrency.Session
	connIDs           globalconn.Allocator
	planCache         plannercore.PrefixPlanCache
	ruDispatcher      *ruDispatcher
	ruFactory         ruInterceptorFactory
	cfg               Config
	hydrateSem        chan struct{}
	heavyQuerySem     chan struct{}
	hydrateFn         HydrateFunc
	closeRuntimeFn    CloseRuntimeFunc
	sessionMgrFactory func(string, *domain.Domain) sessmgr.Manager
	etcdPool          *etcdPool
	transportMu       sync.Mutex
	transport         *clusterTransport

	mu         sync.Mutex
	closed     bool
	placements map[string]*placementRecord
	entries    map[string]*runtimeEntry
	hydrating  map[string]*hydrateCall
	evicting   map[string]chan struct{}

	totalHydrations atomic.Int64
	totalEvictions  atomic.Int64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewManager creates and starts a multi-keyspace Manager.
func NewManager(cfg Config, opts ...Option) *Manager {
	if cfg.SweepInterval <= 0 {
		interval := defaultSweepInterval
		if cfg.IdleTimeout > 0 {
			interval = min(interval, cfg.IdleTimeout/2)
		}
		if cfg.DDLIdleTimeout > 0 {
			interval = min(interval, cfg.DDLIdleTimeout/2)
		}
		if cfg.FreezeIdleTimeout > 0 {
			interval = min(interval, cfg.FreezeIdleTimeout/2)
		}
		cfg.SweepInterval = max(interval, minSweepInterval)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:           cfg,
		heavyQuerySem: make(chan struct{}, max(1, runtime.GOMAXPROCS(0)/2)),
		hydrateSem:    make(chan struct{}, max(2, runtime.GOMAXPROCS(0)*2)),
		placements:    make(map[string]*placementRecord),
		entries:       make(map[string]*runtimeEntry),
		hydrating:     make(map[string]*hydrateCall),
		evicting:      make(map[string]chan struct{}),
		ctx:           ctx,
		cancel:        cancel,
	}
	global := config.GetGlobalConfig()
	if global.EnableGlobalKill {
		m.serverID.Store(randomServerID())
		m.connIDs = globalconn.NewGlobalAllocator(m.ServerID, global.Enable32BitsConnectionID)
	} else {
		m.connIDs = globalconn.NewSimpleAllocator()
	}
	if cfg.SharedPlanCacheMB > 0 {
		m.startPlanCache(cfg.SharedPlanCacheMB << 20)
	}
	if cfg.SharedTransport {
		m.etcdPool = newEtcdPool()
	}
	m.closeRuntimeFn = m.defaultCloseRuntime
	for _, opt := range opts {
		opt(m)
	}
	m.wg.Add(1)
	go m.sweepLoop()
	return m
}

func (m *Manager) clusterTransport(path string) (*clusterTransport, error) {
	m.transportMu.Lock()
	defer m.transportMu.Unlock()
	if m.transport != nil {
		return m.transport, nil
	}
	addrs, _, _, err := tikvcfg.ParsePath("tikv://" + path)
	if err != nil {
		return nil, err
	}
	tr, err := newClusterTransport(addrs, tikvcfg.GetGlobalConfig().Security)
	if err != nil {
		return nil, err
	}
	m.transport = tr
	return tr, nil
}

func (m *Manager) openStore(cfg *config.Config, ks string) (kv.Storage, error) {
	if cfg.Store == config.StoreTypeTiKV && m.cfg.SharedTransport {
		tr, err := m.clusterTransport(cfg.Path)
		if err != nil {
			return nil, err
		}
		return tr.openKeyspaceStore(ks)
	}
	v := url.Values{"keyspaceName": {ks}}
	if cfg.Store == config.StoreTypeTiKV {
		v.Set("disableGC", "true")
	}
	return kvstore.New(fmt.Sprintf("%s://%s?%s", cfg.Store, cfg.Path, v.Encode()))
}

func (m *Manager) startOwnerManager(store kv.Storage) error {
	if m.etcdPool == nil {
		return ddl.StartOwnerManager(m.ctx, store)
	}
	cli, raw, err := m.etcdPool.acquire(store)
	if err != nil {
		return err
	}
	// DDL only needs the namespaced view and takes ownership of it.
	if raw != nil {
		_ = raw.Close()
	}
	return ddl.StartOwnerManagerWithEtcdClient(m.ctx, store, cli)
}

func (m *Manager) defaultHydrate(ctx context.Context, ks string, guard *tenantGuard, factory func(*domain.Domain) sessmgr.Manager) (kv.Storage, *domain.Domain, error) {
	cfg := config.GetGlobalConfig()
	store, err := m.openStore(cfg, ks)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if m.cfg.RunDDL {
		if err := m.startOwnerManager(store); err != nil {
			_ = store.Close()
			return nil, nil, errors.Trace(err)
		}
	}
	extMgr := newExternalWorkloadManager(ctx, store, cfg.ExternalWorkload)
	opts := session.MultiKSBootstrapOptions{
		PodServerID:       m.ServerID(),
		PlanCache:         m.scopedPlanCache(store),
		BindingCache:      &multiKSBindingCache{},
		RunDDL:            m.cfg.RunDDL,
		LazyDDL:           m.cfg.LazyDDL,
		QueryGuard:        guard,
		ExtWorkloadMgr:    extMgr,
		SessionMgrFactory: factory,
	}
	if m.etcdPool != nil {
		opts.NewEtcdClients = m.etcdPool.acquire
	}
	dom, err := session.BootstrapSessionMultiKS(ctx, store, opts)
	if err != nil {
		if m.cfg.RunDDL {
			ddl.CloseOwnerManager(store)
		}
		closeExternalWorkloadManager(store, extMgr)
		_ = store.Close()
		return nil, nil, errors.Trace(err)
	}
	return store, dom, nil
}

func (m *Manager) defaultCloseRuntime(store kv.Storage, dom *domain.Domain) {
	if dom != nil {
		dom.Close()
		closeExternalWorkloadManager(store, dom.GetExternalWorkloadManager())
	}
	if m.cfg.RunDDL && store != nil {
		ddl.CloseOwnerManager(store)
	}
	if store != nil {
		if err := store.Close(); err != nil {
			logutil.BgLogger().Warn("failed to close evicted keyspace store",
				zap.String("keyspace", store.GetKeyspace()),
				zap.Error(err))
		}
	}
}

func newExternalWorkloadManager(ctx context.Context, store kv.Storage, cfg config.ExternalWorkload) extworkload.Manager {
	if !deploymode.IsStarter() || !cfg.Enable {
		return nil
	}
	meta := store.GetCodec().GetKeyspaceMeta()
	if meta == nil {
		logutil.BgLogger().Warn("external workload controller enabled but keyspace meta is unavailable; continuing without external workload coordination",
			zap.String("keyspace", store.GetKeyspace()))
		return nil
	}
	mgr, err := extworkload.NewManager(ctx, meta, cfg)
	if err != nil {
		logutil.BgLogger().Warn("failed to initialize external workload manager for keyspace; continuing without external workload coordination",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Error(err))
		return nil
	}
	return mgr
}

func closeExternalWorkloadManager(store kv.Storage, mgr extworkload.Manager) {
	if mgr == nil {
		return
	}
	if err := mgr.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close keyspace external workload manager",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Error(err))
	}
}

func validateKeyspace(keyspaceName string) error {
	if keyspaceName == "" {
		return errEmptyKeyspace
	}
	if strings.EqualFold(keyspaceName, keyspace.System) {
		return fmt.Errorf("%w: SYSTEM keyspace cannot be acquired in multi-keyspace pool mode", errInvalidKeyspace)
	}
	if err := naming.CheckKeyspaceName(keyspaceName); err != nil {
		return fmt.Errorf("%w: %w", errInvalidKeyspace, err)
	}
	return nil
}

// Acquire returns a Handle for keyspaceName, lazily hydrating its MultiKS runtime
// on first use. Concurrent Acquire calls for the same cold keyspace coalesce
// via singleflight.
func (m *Manager) Acquire(ctx context.Context, keyspaceName string) (*Handle, error) {
	if err := validateKeyspace(keyspaceName); err != nil {
		return nil, err
	}

	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, errManagerClosed
		}

		if err := m.placements[keyspaceName].admissionError(m.cfg.RequirePlacement); err != nil {
			m.mu.Unlock()
			return nil, err
		}
		if entry, ok := m.entries[keyspaceName]; ok {
			if limit := m.cfg.PerKeyspaceMaxConnections; limit > 0 && entry.activeConns >= int64(limit) {
				m.mu.Unlock()
				return nil, errors.Errorf("keyspace connection limit reached (multi-keyspace.per-keyspace-max-connections=%d)", limit)
			}
			entry.activeConns++
			entry.lastActiveAt = time.Now()
			h := &Handle{mgr: m, entry: entry, tenantCtx: entry.tenantCtx}
			m.mu.Unlock()
			if dom := h.Domain(); dom != nil {
				dom.ThawMultiKSMetadata()
			}
			return h, nil
		}

		// Serialize re-hydration after in-flight eviction so teardown and
		// re-open never race on per-keyspace registries.
		if evictDone, ok := m.evicting[keyspaceName]; ok {
			m.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-evictDone:
			}
			continue
		}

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
			continue
		}

		var lruEvict *runtimeEntry
		var lruEvictDone chan struct{}
		if m.cfg.MaxActive > 0 && len(m.entries)+len(m.hydrating) >= m.cfg.MaxActive {
			lruEvict = m.pickLRUIdleLocked()
			if lruEvict == nil {
				m.mu.Unlock()
				return nil, errors.Annotatef(errMaxActiveKeyspacesReached, "max=%d keyspace=%s", m.cfg.MaxActive, keyspaceName)
			}
			lruEvictDone = m.beginEvictionLocked(lruEvict.keyspace)
		}

		call := &hydrateCall{done: make(chan struct{})}
		m.hydrating[keyspaceName] = call
		m.wg.Add(1)
		sessionFactory := m.sessionMgrFactory
		m.mu.Unlock()

		// Hydrate on m.ctx in a detached goroutine so one canceled caller
		// cannot abort coalesced peers.
		go func(evict *runtimeEntry, evictDone chan struct{}) {
			defer m.wg.Done()
			if evict != nil {
				m.closeEvicted(evict, "lru", evictDone)
			}
			select {
			case m.hydrateSem <- struct{}{}:
				defer func() { <-m.hydrateSem }()
			case <-m.ctx.Done():
			}
			hydrateCtx, cancelHydrate := context.WithTimeout(m.ctx, defaultHydrationTimeout)
			start := time.Now()
			var store kv.Storage
			var dom *domain.Domain
			var guard *tenantGuard
			var err error
			if m.ctx.Err() != nil {
				err = errManagerClosed
			} else if m.hydrateFn != nil {
				store, dom, err = m.hydrateFn(hydrateCtx, keyspaceName)
				guard, _ = dom.QueryGuard().(*tenantGuard)
			} else {
				var factory func(*domain.Domain) sessmgr.Manager
				if sessionFactory != nil {
					factory = func(dom *domain.Domain) sessmgr.Manager { return sessionFactory(keyspaceName, dom) }
				}
				guard = newTenantGuard(keyspaceName, m.heavyQuerySem)
				store, dom, err = m.defaultHydrate(hydrateCtx, keyspaceName, guard, factory)
			}
			var entry *runtimeEntry
			if err == nil {
				entry = newRuntimeEntry(keyspaceName, store, dom)
				entry.guard = guard
				err = m.initRUInterceptor(hydrateCtx, entry)
			}
			cancelHydrate()
			elapsed := time.Since(start)

			m.mu.Lock()
			delete(m.hydrating, keyspaceName)
			rec := m.placements[keyspaceName]
			call.err = rec.admissionError(m.cfg.RequirePlacement)
			if call.err == nil {
				call.err = err
			}
			if call.err == nil && m.closed {
				call.err = errManagerClosed
			}
			if call.err != nil {
				if entry != nil {
					// A newer reservation must wait for cleanup without inheriting this call's error.
					m.evicting[keyspaceName] = call.done
					m.mu.Unlock()
					entry.close(m.closeRuntimeFn)
					m.mu.Lock()
					delete(m.evicting, keyspaceName)
				}
				close(call.done)
				m.mu.Unlock()
				return
			}
			if m.sessionMgrFactory != nil && (sessionFactory == nil || m.hydrateFn != nil) {
				dom.InfoSyncer().SetSessionManager(m.sessionMgrFactory(keyspaceName, dom))
			}
			entry.hydratedAt = time.Now()
			entry.lastActiveAt = entry.hydratedAt
			entry.lastIdleAt = entry.hydratedAt
			entry.hydrateDuration = elapsed
			if rec != nil {
				entry.setTenantContext(rec.ctx)
			}
			m.entries[keyspaceName] = entry
			m.totalHydrations.Add(1)
			close(call.done)
			m.mu.Unlock()

			logutil.BgLogger().Info("hydrated MultiKS keyspace runtime",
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
	}
}

func (m *Manager) isEvictableLocked(entry *runtimeEntry) bool {
	rec := m.placements[entry.keyspace]
	return entry.activeConns == 0 && (rec == nil || !rec.pinned)
}

func (m *Manager) pickLRUIdleLocked() *runtimeEntry {
	var victim *runtimeEntry
	for _, entry := range m.entries {
		if !m.isEvictableLocked(entry) {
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
	entry.activeConns--
	now := time.Now()
	entry.lastActiveAt = now
	if entry.activeConns == 0 {
		entry.lastIdleAt = now
		if rec := m.placements[entry.keyspace]; rec != nil {
			rec.wakeDrains()
			if rec.state == placementRevoked && !m.closed {
				done := m.beginEvictionLocked(entry.keyspace)
				m.mu.Unlock()
				m.closeEvicted(entry, "revoke", done)
				return
			}
		}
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
			if m.cfg.FreezeIdleTimeout > 0 {
				m.freezeIdle(m.cfg.FreezeIdleTimeout)
			}
			m.sweepIdle(false)
		}
	}
}

func (m *Manager) sleepIdleDDL(ddlIdleTimeout time.Duration) {
	m.mu.Lock()
	doms := make([]*domain.Domain, 0, len(m.entries))
	for _, entry := range m.entries {
		if dom := entry.domain(); dom != nil {
			doms = append(doms, dom)
		}
	}
	m.mu.Unlock()

	for _, dom := range doms {
		dom.SleepMultiKSDDLIfIdle(ddlIdleTimeout)
	}
}

// FreezeKeyspace freezes a single idle runtime, including pinned placements.
func (m *Manager) FreezeKeyspace(keyspaceName string) bool {
	m.mu.Lock()
	e := m.entries[keyspaceName]
	m.mu.Unlock()
	return e != nil && m.freezeEntry(e, time.Now())
}

// FreezeIdleNow freezes all idle runtimes regardless of the configured timeout.
func (m *Manager) FreezeIdleNow() int {
	return m.freezeIdle(0)
}

func (m *Manager) freezeIdle(timeout time.Duration) int {
	cutoff := time.Now().Add(-timeout)
	m.mu.Lock()
	candidates := make([]*runtimeEntry, 0, len(m.entries))
	for _, e := range m.entries {
		if e.activeConns == 0 && !e.lastIdleAt.After(cutoff) {
			candidates = append(candidates, e)
		}
	}
	m.mu.Unlock()
	count := 0
	for _, e := range candidates {
		if m.freezeEntry(e, cutoff) {
			count++
		}
	}
	return count
}

func (m *Manager) freezeEntry(e *runtimeEntry, cutoff time.Time) bool {
	idle := func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		rec := m.placements[e.keyspace]
		return !m.closed && m.entries[e.keyspace] == e && e.activeConns == 0 &&
			!e.lastIdleAt.After(cutoff) && (rec == nil || rec.state == placementAuthorized)
	}
	dom := e.domain()
	return dom != nil && !dom.IsMultiKSMetadataFrozen() && idle() && dom.FreezeMultiKSMetadata(idle)
}

// EvictKeyspace evicts the named runtime only if it is idle.
func (m *Manager) EvictKeyspace(keyspaceName string) bool {
	m.mu.Lock()
	entry, ok := m.entries[keyspaceName]
	if !ok || !m.isEvictableLocked(entry) {
		m.mu.Unlock()
		return false
	}
	done := m.beginEvictionLocked(keyspaceName)
	m.mu.Unlock()

	m.closeEvicted(entry, "explicit", done)
	return true
}

func (m *Manager) beginEvictionLocked(keyspaceName string) chan struct{} {
	delete(m.entries, keyspaceName)
	done := make(chan struct{})
	m.evicting[keyspaceName] = done
	return done
}

// EvictIdleNow immediately evicts unpinned keyspaces that currently have zero active
// connections, returning the number of evicted runtimes.
func (m *Manager) EvictIdleNow() int {
	return m.sweepIdle(true)
}

func (m *Manager) sweepIdle(immediate bool) int {
	now := time.Now()
	type victim struct {
		entry *runtimeEntry
		done  chan struct{}
	}
	var victims []victim

	m.mu.Lock()
	for ks, entry := range m.entries {
		if !m.isEvictableLocked(entry) {
			continue
		}
		timeout := m.cfg.IdleTimeout
		if entry.tenantCtx.MaxIdleTimeout > 0 {
			timeout = entry.tenantCtx.MaxIdleTimeout
		}
		if !immediate && (timeout <= 0 || now.Sub(entry.lastIdleAt) < timeout) {
			continue
		}
		done := m.beginEvictionLocked(ks)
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
		m.mu.Lock()
		if m.evicting[entry.keyspace] == done {
			delete(m.evicting, entry.keyspace)
		}
		close(done)
		m.mu.Unlock()
	}()
	start := time.Now()
	entry.close(m.closeRuntimeFn)
	m.totalEvictions.Add(1)
	logutil.BgLogger().Info("evicted MultiKS keyspace runtime",
		zap.String("keyspace", entry.keyspace),
		zap.String("reason", reason),
		zap.Duration("closeCost", time.Since(start)))
}

// SnapshotStatus returns a point-in-time status summary of all hydrated keyspaces.
func (m *Manager) SnapshotStatus() StatusSnapshot {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/unused:bytes"}}
	metrics.Read(samples)
	objects := samples[0].Value.Uint64()
	goroutines := runtime.NumGoroutine()

	m.mu.Lock()
	managers := make(map[string]sessmgr.Manager)
	domains := make([]*domain.Domain, 0, len(m.entries))
	snap := StatusSnapshot{
		TotalHydrated:   len(m.entries),
		MaxActive:       m.cfg.MaxActive,
		IdleTimeout:     m.cfg.IdleTimeout.String(),
		SharedTransport: m.cfg.SharedTransport,
		TotalHydrations: m.totalHydrations.Load(),
		TotalEvictions:  m.totalEvictions.Load(),
		HeapAllocBytes:  objects,
		HeapInuseBytes:  objects + samples[1].Value.Uint64(),
		Goroutines:      goroutines,
		Runtimes:        make([]RuntimeStatus, 0, len(m.entries)),
	}
	for _, e := range m.entries {
		st := RuntimeStatus{
			Keyspace:        e.keyspace,
			ActiveConns:     e.activeConns,
			HydratedAt:      e.hydratedAt,
			HydrateDuration: e.hydrateDuration,
			HydrateMs:       float64(e.hydrateDuration.Microseconds()) / 1000.0,
			LastActiveAt:    e.lastActiveAt,
		}
		if e.ruClient != nil {
			total := e.ruClient.route.Load().total
			st.ReadRU = total.RRU()
			st.WriteRU = total.WRU()
		}
		dom := e.domain()
		if dom != nil {
			st.DDLState = dom.MultiKSDDLState()
			if e.guard != nil {
				st.ActiveQueries, st.RejectedQueries, st.MemConsumedBytes = e.guard.metrics()
				st.TotalQueries, st.HeavyQueries = e.guard.queryTotals()
			}
			st.ISV2Bytes, st.ISV2CachedTables, st.ISV2Tables, st.ISV2UserTables = dom.MultiKSISV2Stats()
		}
		if rec := m.placements[e.keyspace]; rec != nil {
			st.PlacementEpoch = rec.ctx.PlacementEpoch
			st.Pinned = rec.pinned
			if rec.state == placementDraining {
				st.State = "draining"
			}
		}
		if e.activeConns == 0 {
			idleAt := e.lastIdleAt
			st.LastIdleAt = &idleAt
		} else if dom != nil && dom.InfoSyncer() != nil {
			managers[e.keyspace] = dom.InfoSyncer().GetSessionManager()
		}
		domains = append(domains, dom)
		snap.Runtimes = append(snap.Runtimes, st)
	}
	m.mu.Unlock()
	// ShowProcessList takes the server's connection lock.
	for i := range snap.Runtimes {
		st := &snap.Runtimes[i]
		st.classify(managers[st.Keyspace])
		// Freeze checks idleness under m.mu, so read its statistics outside m.mu.
		if dom := domains[i]; dom != nil {
			var frozen bool
			frozen, st.FrozenBytes, st.FrozenTables, st.ThawCount, st.LastThawMs = dom.MultiKSFreezeStats()
			if frozen && st.State == "warm_idle" {
				st.State = "frozen"
			}
		}
		st.RuntimeState = st.State
		switch st.State {
		case "draining":
			snap.DrainingKeyspaces++
		case "frozen":
			snap.FrozenKeyspaces++
		case "warm_idle":
			snap.WarmIdleKeyspaces++
		case "connected_idle":
			snap.ConnectedIdleKeyspaces++
		case "active":
			snap.ActiveKeyspaces++
		}
	}
	slices.SortFunc(snap.Runtimes, func(a, b RuntimeStatus) int {
		return strings.Compare(a.Keyspace, b.Keyspace)
	})
	return snap
}

func (st *RuntimeStatus) classify(sm sessmgr.Manager) {
	sleeping := false
	if sm != nil {
		procs := sm.ShowProcessList()
		sleeping = len(procs) > 0
		for _, p := range procs {
			if p.State&mysql.ServerStatusInTrans != 0 {
				st.InTransConns++
			}
			if p.Command != mysql.ComSleep {
				sleeping = false
			}
		}
	}
	switch {
	case st.State == "draining":
		return
	case st.ActiveConns == 0:
		st.State = "warm_idle"
	case sleeping && st.InTransConns == 0 && st.ActiveQueries == 0:
		st.State = "connected_idle"
	default:
		st.State = "active"
	}
}

// SetSessionManagerFactory binds tenant-scoped managers before serving connections,
// including domains warmed before the server was created.
func (m *Manager) SetSessionManagerFactory(fn func(string, *domain.Domain) sessmgr.Manager) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sessionMgrFactory = fn
	for ks, e := range m.entries {
		dom := e.domain()
		dom.InfoSyncer().SetSessionManager(fn(ks, dom))
	}
}

// AcquireHydratedForRPC pins a hydrated runtime until the caller releases the handle.
// At least one keyspace identifier is required and all supplied identifiers must match.
func (m *Manager) AcquireHydratedForRPC(keyspaceName string, keyspaceID uint32) (*Handle, bool) {
	m.mu.Lock()
	h := m.acquireHydratedLocked(keyspaceName, keyspaceID)
	m.mu.Unlock()
	if h == nil {
		return nil, false
	}
	if dom := h.Domain(); dom != nil {
		dom.ThawMultiKSMetadata()
	}
	return h, true
}

func (m *Manager) acquireHydratedLocked(keyspaceName string, keyspaceID uint32) *Handle {
	if m.closed {
		return nil
	}

	var chosen *runtimeEntry
	switch {
	case keyspaceName != "":
		e := m.entries[keyspaceName]
		if e == nil || e.domain() == nil || (keyspaceID != 0 && e.keyspaceID != keyspaceID) {
			return nil
		}
		chosen = e
	case keyspaceID != 0:
		for _, e := range m.entries {
			if e.domain() != nil && e.keyspaceID == keyspaceID {
				chosen = e
				break
			}
		}
	}
	if chosen == nil {
		return nil
	}
	if rec := m.placements[chosen.keyspace]; (rec == nil && m.cfg.RequirePlacement) || (rec != nil && rec.state == placementRevoked) {
		return nil
	}
	chosen.activeConns++
	chosen.lastActiveAt = time.Now()
	return &Handle{mgr: m, entry: chosen, tenantCtx: chosen.tenantCtx}
}

// Close stops background sweeping and closes all hydrated keyspace runtimes.
func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	toClose := make([]*runtimeEntry, 0, len(m.entries))
	for ks, e := range m.entries {
		toClose = append(toClose, e)
		delete(m.entries, ks)
	}
	inFlightEvicts := make([]<-chan struct{}, 0, len(m.evicting))
	for _, ch := range m.evicting {
		inFlightEvicts = append(inFlightEvicts, ch)
	}
	m.mu.Unlock()

	m.cancel()
	m.wg.Wait()
	for _, ch := range inFlightEvicts {
		<-ch
	}

	for _, e := range toClose {
		e.close(m.closeRuntimeFn)
	}
	if m.planCache != nil {
		m.planCache.Evict(true)
	}
	if m.serverIDSession != nil {
		if err := m.serverIDSession.Close(); err != nil {
			logutil.BgLogger().Warn("failed to revoke pod server ID lease", zap.Error(err))
		}
		if m.etcdPool == nil {
			_ = m.serverIDSession.Client().Close()
		}
	}
	if m.etcdPool != nil {
		m.etcdPool.Close()
	}
	if m.transport != nil {
		m.transport.Close()
	}
}
