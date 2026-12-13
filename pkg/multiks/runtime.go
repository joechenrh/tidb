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

	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/store/driver"
)

// PodRuntime owns the multi-keyspace Manager and tears down process-wide
// shared caches and cluster transports when Close is called.
type PodRuntime struct {
	mgr       *Manager
	closeOnce sync.Once
}

// NewPodRuntime creates a PodRuntime and its multi-keyspace Manager.
func NewPodRuntime(cfg Config, opts ...Option) *PodRuntime {
	return &PodRuntime{
		mgr: NewManager(cfg, opts...),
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
		kvstore.CloseSharedEtcdClients()
		driver.CloseSharedTransports()
	})
}
