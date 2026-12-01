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
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/store/driver"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// PodRuntime encapsulates the physical TiDB node / Pod-level shared
// infrastructure, homogeneous admission baseline, and Manager lifecycle for a
// multi-keyspace pool instance.
//
// Separating PodRuntime (O(1) per process) from TenantRuntime (1 per hydrated
// keyspace) makes ownership boundaries explicit: Pod-scoped resources outlive
// individual tenant hydrations/evictions and are torn down deterministically
// when PodRuntime.Close() is called.
type PodRuntime struct {
	cfg                 Config
	newCollationEnabled bool
	mdlEnabled          bool
	mgr                 *Manager

	closeOnce sync.Once
	closed    atomic.Bool
}

// NewPodRuntime creates a PodRuntime and its owning multi-keyspace Manager.
func NewPodRuntime(cfg Config, opts ...Option) *PodRuntime {
	pod := &PodRuntime{
		cfg:                 cfg,
		newCollationEnabled: collate.NewCollationEnabled(),
		mdlEnabled:          true,
	}
	allOpts := make([]Option, 0, len(opts)+1)
	allOpts = append(allOpts, withPodRuntime(pod))
	allOpts = append(allOpts, opts...)
	pod.mgr = NewManager(cfg, allOpts...)
	return pod
}

func withPodRuntime(pod *PodRuntime) Option {
	return func(m *Manager) {
		m.pod = pod
	}
}

// Config returns the Pod's multi-keyspace pool configuration.
func (p *PodRuntime) Config() Config {
	return p.cfg
}

// Manager returns the multi-keyspace Manager owned by this PodRuntime.
func (p *PodRuntime) Manager() *Manager {
	return p.mgr
}

// NewCollationBaseline returns the immutable new_collation_enabled baseline
// required of all co-hosted keyspaces admitted into this PodRuntime.
func (p *PodRuntime) NewCollationBaseline() bool {
	return p.newCollationEnabled
}

// MDLBaseline returns the homogeneous metadata-lock baseline required of all
// co-hosted keyspaces admitted into this PodRuntime.
func (p *PodRuntime) MDLBaseline() bool {
	return p.mdlEnabled
}

// Closed reports whether PodRuntime.Close has completed or started.
func (p *PodRuntime) Closed() bool {
	return p.closed.Load()
}

// Close shuts down all hydrated TenantRuntimes managed by this PodRuntime and
// releases Pod-level shared caches and cluster transports.
func (p *PodRuntime) Close() {
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		if p.mgr != nil {
			p.mgr.closeFromPod()
		}
	})
}

func (p *PodRuntime) releaseSharedInfra(customHydrator bool) {
	p.closed.Store(true)
	if !customHydrator {
		copr.CloseSharedCoprCache()
		kvstore.CloseSharedEtcdClients()
		driver.CloseSharedTransports()
	}
}

// TenantRuntime encapsulates the complete per-keyspace runtime state hydrated
// inside a PodRuntime. On idle TTL or LRU eviction, tearing down TenantRuntime
// clears all references to its Domain, KeyspaceVars, and Storage view so Go's
// GC can reclaim the entire tenant object graph as one cohesive unit.
type TenantRuntime struct {
	keyspace        string
	keyspaceID      uint32
	pod             *PodRuntime
	hydratedAt      time.Time
	hydrateDuration time.Duration

	mu    sync.RWMutex
	store kv.Storage
	dom   *domain.Domain
	vars  *vardef.KeyspaceVars
}

func newTenantRuntime(
	pod *PodRuntime,
	keyspace string,
	store kv.Storage,
	dom *domain.Domain,
	hydratedAt time.Time,
	hydrateDuration time.Duration,
) *TenantRuntime {
	var ksID uint32
	if store != nil {
		if codec := store.GetCodec(); codec != nil {
			ksID = uint32(codec.GetKeyspaceID())
		}
	}
	var vars *vardef.KeyspaceVars
	if dom != nil {
		vars = dom.KeyspaceVars()
	}
	return &TenantRuntime{
		keyspace:        keyspace,
		keyspaceID:      ksID,
		pod:             pod,
		hydratedAt:      hydratedAt,
		hydrateDuration: hydrateDuration,
		store:           store,
		dom:             dom,
		vars:            vars,
	}
}

// Keyspace returns the tenant's keyspace name.
func (t *TenantRuntime) Keyspace() string {
	return t.keyspace
}

// KeyspaceID returns the tenant's numeric API-v2 keyspace ID (or 0 in mock tests).
func (t *TenantRuntime) KeyspaceID() uint32 {
	return t.keyspaceID
}

// Pod returns the owning PodRuntime.
func (t *TenantRuntime) Pod() *PodRuntime {
	return t.pod
}

// Store returns the tenant's keyspace-scoped kv.Storage view, or nil after eviction.
func (t *TenantRuntime) Store() kv.Storage {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.store
}

// Domain returns the tenant's thin *domain.Domain, or nil after eviction.
func (t *TenantRuntime) Domain() *domain.Domain {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.dom
}

// Vars returns the tenant's isolated *vardef.KeyspaceVars, or nil after eviction.
func (t *TenantRuntime) Vars() *vardef.KeyspaceVars {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.vars
}

// HydratedAt returns the timestamp when this TenantRuntime finished hydrating.
func (t *TenantRuntime) HydratedAt() time.Time {
	return t.hydratedAt
}

// HydrateDuration returns the wall-clock latency taken to hydrate this TenantRuntime.
func (t *TenantRuntime) HydrateDuration() time.Duration {
	return t.hydrateDuration
}

func (t *TenantRuntime) close(closeFn CloseRuntimeFunc) {
	t.mu.Lock()
	store := t.store
	dom := t.dom
	t.store = nil
	t.dom = nil
	t.vars = nil
	t.mu.Unlock()

	if closeFn != nil {
		closeFn(store, dom)
	}
}
