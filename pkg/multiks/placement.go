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
	"errors"
	"strconv"
	"time"
)

var (
	// ErrKeyspaceDraining fences new connections while existing handles finish.
	ErrKeyspaceDraining = errors.New("keyspace is draining")
	// ErrKeyspaceRevoked fences all access until a newer reservation.
	ErrKeyspaceRevoked = errors.New("keyspace placement revoked")
	// ErrStalePlacementEpoch rejects superseded placement operations.
	ErrStalePlacementEpoch = errors.New("stale placement epoch")
)

// CloudTenantContext is a value snapshot of the placement at acquisition.
type CloudTenantContext struct {
	KeyspaceName   string        `json:"keyspace"`
	KeyspaceID     uint32        `json:"keyspace_id,omitempty"`
	TenantID       string        `json:"tenant_id,omitempty"`
	ProjectID      string        `json:"project_id,omitempty"`
	ClusterID      string        `json:"cluster_id,omitempty"`
	ExportID       string        `json:"export_id,omitempty"`
	ResourceGroup  string        `json:"resource_group,omitempty"`
	PlacementEpoch uint64        `json:"placement_epoch"`
	MaxIdleTimeout time.Duration `json:"max_idle_timeout_ns,omitempty"`
}

// EffectiveResourceGroup gives export-specific routing priority.
func (c CloudTenantContext) EffectiveResourceGroup() string {
	if c.ExportID != "" {
		return c.ExportID
	}
	if c.ResourceGroup != "" {
		return c.ResourceGroup
	}
	return strconv.FormatUint(uint64(c.KeyspaceID), 10)
}

// TenantContext stays fixed across subsequent reservations.
func (h *Handle) TenantContext() CloudTenantContext { return h.tenantCtx }

type placementState uint8

const (
	placementAuthorized placementState = iota
	placementDraining
	placementRevoked
)

type placementRecord struct {
	ctx       CloudTenantContext
	state     placementState
	pinned    bool
	drainedCh chan struct{}
}

func (p *placementRecord) admissionError(required bool) error {
	if p == nil && required {
		return errors.New("keyspace placement required")
	}
	if p != nil {
		switch p.state {
		case placementDraining:
			return ErrKeyspaceDraining
		case placementRevoked:
			return ErrKeyspaceRevoked
		}
	}
	return nil
}

func (p *placementRecord) wakeDrains() {
	if p.drainedCh != nil {
		close(p.drainedCh)
		p.drainedCh = nil
	}
}

func (e *runtimeEntry) setTenantContext(tenant CloudTenantContext) {
	if e.keyspaceID != 0 {
		tenant.KeyspaceID = e.keyspaceID
	} else if tenant.KeyspaceID == 0 {
		tenant.KeyspaceID = e.tenantCtx.KeyspaceID
	}
	e.tenantCtx = tenant
}

func (e *runtimeEntry) registerRU() {
	if e.ruClient != nil {
		e.ruClient.updateGroup(e.tenantCtx.EffectiveResourceGroup())
		return
	}
	if e.ruInterceptor == nil {
		return
	}
	group := e.tenantCtx.EffectiveResourceGroup()
	if group == e.ruGroup {
		return
	}
	e.ruDispatcher.register(e.ruGroup, group, e.ruInterceptor)
	e.ruGroup = group
}

// Reserve authorizes new handles. A failed warm restores the previous placement unless superseded.
func (m *Manager) Reserve(ctx context.Context, tenant CloudTenantContext, pin, warm bool) error {
	ks := tenant.KeyspaceName
	if err := validateKeyspace(ks); err != nil {
		return err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errManagerClosed
	}
	cur := m.placements[ks]
	if cur != nil {
		if cur.ctx.PlacementEpoch > tenant.PlacementEpoch || (cur.state != placementAuthorized && cur.ctx.PlacementEpoch == tenant.PlacementEpoch) {
			m.mu.Unlock()
			return ErrStalePlacementEpoch
		}
		cur.wakeDrains()
	}
	reservation := &placementRecord{ctx: tenant, state: placementAuthorized, pinned: pin}
	m.placements[ks] = reservation
	if e := m.entries[ks]; e != nil {
		e.setTenantContext(tenant)
		e.registerRU()
		warm = false // A hydrated runtime needs no temporary connection slot.
	}
	m.mu.Unlock()
	if warm {
		h, err := m.Acquire(ctx, ks)
		if err != nil {
			m.mu.Lock()
			if m.placements[ks] == reservation {
				if cur == nil {
					delete(m.placements, ks)
				} else {
					m.placements[ks] = cur
				}
				if e := m.entries[ks]; e != nil {
					e.tenantCtx = CloudTenantContext{KeyspaceName: ks, KeyspaceID: e.keyspaceID}
					if cur != nil {
						e.setTenantContext(cur.ctx)
					}
					e.registerRU()
				}
			}
			m.mu.Unlock()
			return err
		}
		h.Release()
	}
	return nil
}

func (m *Manager) fenceLocked(ks string, epoch uint64, state placementState) (*placementRecord, error) {
	if m.closed {
		return nil, errManagerClosed
	}
	p := m.placements[ks]
	if p != nil {
		if p.ctx.PlacementEpoch > epoch {
			return nil, ErrStalePlacementEpoch
		}
		// A repeated drain must not reopen RPC admission after revoke.
		if p.ctx.PlacementEpoch == epoch && (p.state == state || p.state == placementRevoked) {
			return p, nil
		}
		p.wakeDrains()
	}
	next := &placementRecord{state: state, ctx: CloudTenantContext{KeyspaceName: ks}}
	if p != nil {
		next.ctx = p.ctx
	}
	next.ctx.PlacementEpoch = epoch
	m.placements[ks] = next
	return next, nil
}

// Drain leaves admission fenced on timeout. A retry can finish the drain.
func (m *Manager) Drain(ctx context.Context, ks string, epoch uint64) error {
	if err := validateKeyspace(ks); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	p, err := m.fenceLocked(ks, epoch, placementDraining)
	if err != nil {
		return err
	}
	for {
		if m.closed {
			return errManagerClosed
		}
		if m.placements[ks] != p {
			return ErrStalePlacementEpoch
		}
		e := m.entries[ks]
		var wait chan struct{}
		switch {
		case m.hydrating[ks] != nil:
			wait = m.hydrating[ks].done
		case m.evicting[ks] != nil:
			wait = m.evicting[ks]
		case e == nil:
			p.state = placementRevoked
			return nil
		case e.activeConns > 0:
			if p.drainedCh == nil {
				p.drainedCh = make(chan struct{})
			}
			wait = p.drainedCh
		default:
			wait = m.beginEvictionLocked(ks)
			go m.closeEvicted(e, "drain", wait)
		}
		m.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
		case <-m.ctx.Done():
		}
		m.mu.Lock()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// Revoke fences RPCs as well as new connections without waiting for handles.
func (m *Manager) Revoke(ks string, epoch uint64) error {
	if err := validateKeyspace(ks); err != nil {
		return err
	}
	m.mu.Lock()
	if _, err := m.fenceLocked(ks, epoch, placementRevoked); err != nil {
		m.mu.Unlock()
		return err
	}
	e := m.entries[ks]
	if e == nil || e.activeConns != 0 {
		m.mu.Unlock()
		return nil
	}
	done := m.beginEvictionLocked(ks)
	m.mu.Unlock()
	m.closeEvicted(e, "revoke", done)
	return nil
}
