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
	"math/rand/v2"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/pingcap/tidb/pkg/util/logutil"
	tikvcfg "github.com/tikv/client-go/v2/config"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
)

// PodRuntime owns the multi-keyspace Manager and tears down process-wide
// shared caches and cluster transports when Close is called.
type PodRuntime struct {
	mgr       *Manager
	closeOnce sync.Once
}

// GBK and GB18030 defaults must match the pod before any tenant reads them.
var initPodCollation = sync.OnceFunc(func() {
	collate.SetNewCollationEnabledForTest(collate.NewCollationEnabled())
})

// NewPodRuntime creates a PodRuntime and its multi-keyspace Manager.
func NewPodRuntime(cfg Config, opts ...Option) (*PodRuntime, error) {
	initPodCollation()
	opts = append(opts, func(m *Manager) { m.ruDispatcher = &ruDispatcher{byID: make(map[uint32]*ruClient)} })
	p := &PodRuntime{mgr: NewManager(cfg, opts...)}
	global := config.GetGlobalConfig()
	if global.EnableGlobalKill && global.Store == config.StoreTypeTiKV && global.Path != "" {
		if err := p.mgr.acquireServerID(global.Path); err != nil {
			p.Close()
			return nil, err
		}
	}
	security := global.Security
	if security.SessionTokenSigningCert != "" && security.SessionTokenSigningKey != "" {
		sessionstates.SetCertPath(security.SessionTokenSigningCert)
		sessionstates.SetKeyPath(security.SessionTokenSigningKey)
		sessionstates.ReloadSigningCert()
		p.mgr.wg.Go(p.loadSigningCertLoop)
	}
	return p, nil
}

func (p *PodRuntime) loadSigningCertLoop() {
	ticker := time.NewTicker(sessionstates.GetLoadCertInterval())
	defer ticker.Stop()
	for {
		select {
		case <-p.mgr.ctx.Done():
			return
		case <-ticker.C:
			sessionstates.ReloadSigningCert()
		}
	}
}

// Manager returns the multi-keyspace Manager owned by this PodRuntime.
func (p *PodRuntime) Manager() *Manager {
	return p.mgr
}

// Close shuts down all hydrated keyspace runtimes and releases shared caches
// and cluster transports.
func (p *PodRuntime) Close() {
	p.closeOnce.Do(func() {
		p.mgr.Close()
		copr.CloseSharedCoprCache()
	})
}

// ServerID identifies the pod before the handshake selects a keyspace.
func (m *Manager) ServerID() uint64 { return m.serverID.Load() }

// NextConnID allocates from the same pool for all tenants.
func (m *Manager) NextConnID() uint64 { return m.connIDs.NextID() }

// ReleaseConnID returns a disconnected client's ID to the pod.
func (m *Manager) ReleaseConnID(id uint64) { m.connIDs.Release(id) }

func randomServerID() uint64 {
	return 1 + rand.Uint64N(globalconn.MaxServerID32) // #nosec G404
}

func (m *Manager) acquireServerID(path string) (err error) {
	addrs, _, _, err := tikvcfg.ParsePath("tikv://" + path)
	if err != nil {
		return err
	}
	tlsConfig, err := tikvcfg.GetGlobalConfig().Security.ToTLSConfig()
	if err != nil {
		return err
	}
	var cli *clientv3.Client
	if m.etcdPool != nil {
		entry, _, err := m.etcdPool.acquireEntry(addrs, tlsConfig, 1)
		if err != nil {
			return err
		}
		// Use the base client so revoking the pod lease cannot affect a shared TTL bucket.
		cli = entry.cli
	} else {
		cli, err = kvstore.NewEtcdCliWithTLS(addrs, tlsConfig)
		if err != nil {
			return err
		}
		defer func() {
			if err != nil && m.serverIDSession == nil {
				_ = cli.Close()
			}
		}()
	}
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Second)
	defer cancel()
	grant, err := cli.Grant(ctx, 60)
	if err != nil {
		return err
	}
	session, err := concurrency.NewSession(cli, concurrency.WithLease(grant.ID))
	if err != nil {
		return err
	}
	m.serverIDSession = session
	for range 3 {
		id := randomServerID()
		ok, err := domain.TryAcquireServerID(ctx, cli, session.Lease(), id)
		if err != nil {
			return err
		}
		if ok {
			m.serverID.Store(id)
			m.wg.Go(func() {
				select {
				case <-m.ctx.Done():
				case <-session.Done():
					logutil.BgLogger().Fatal("lost multi-keyspace server ID lease", zap.Uint64("serverID", id))
				}
			})
			return nil
		}
	}
	return errors.New("failed to reserve a unique multi-keyspace server ID after three attempts")
}
