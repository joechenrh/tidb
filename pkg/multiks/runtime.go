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
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/tikv/client-go/v2/tikv"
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
func NewPodRuntime(cfg Config, opts ...Option) *PodRuntime {
	initPodCollation()
	dispatcher := NewMultiKeyspaceRUDispatcher()
	opts = append(opts, func(m *Manager) { m.ruDispatcher = dispatcher })
	p := &PodRuntime{mgr: NewManager(cfg, opts...)}
	tikv.SetResourceControlInterceptor(dispatcher)
	security := config.GetGlobalConfig().Security
	if security.SessionTokenSigningCert != "" && security.SessionTokenSigningKey != "" {
		sessionstates.SetCertPath(security.SessionTokenSigningCert)
		sessionstates.SetKeyPath(security.SessionTokenSigningKey)
		sessionstates.ReloadSigningCert()
		p.mgr.wg.Go(p.loadSigningCertLoop)
	}
	return p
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

// RUDispatcher returns the pod-wide KV interceptor.
func (p *PodRuntime) RUDispatcher() *MultiKeyspaceRUDispatcher { return p.mgr.ruDispatcher }

// Manager returns the multi-keyspace Manager owned by this PodRuntime.
func (p *PodRuntime) Manager() *Manager {
	return p.mgr
}

// Close shuts down all hydrated keyspace runtimes and releases shared caches
// and cluster transports.
func (p *PodRuntime) Close() {
	p.closeOnce.Do(func() {
		p.mgr.Close()
		tikv.UnsetResourceControlInterceptor()
		copr.CloseSharedCoprCache()
	})
}
