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
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx"
)

func (m *Manager) startPlanCache(hardLimit int64) {
	softLimit := int64(float64(hardLimit) * 0.8)
	m.planCache = plannercore.NewInstancePlanCache(softLimit, hardLimit)
	m.wg.Go(func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-m.ctx.Done():
				return
			case <-ticker.C:
				if m.planCache.MemUsage() > softLimit {
					m.planCache.Evict(false)
				}
			}
		}
	})
}

func (m *Manager) scopedPlanCache(store kv.Storage) sessionctx.InstancePlanCache {
	if m.planCache == nil {
		return nil
	}
	// Include the physical ID to isolate deleted and recreated keyspaces.
	var ksID uint32
	if codec := store.GetCodec(); codec != nil {
		ksID = uint32(codec.GetKeyspaceID())
	}
	prefix := store.UUID() + "\x00" + strconv.FormatUint(uint64(ksID), 10) + "\x00" + store.GetKeyspace() + "\x00"
	return &scopedInstancePlanCache{shared: m.planCache, prefix: prefix}
}

// scopedInstancePlanCache isolates one keyspace's plans inside a single
// manager-owned plan cache via key prefixing.
type scopedInstancePlanCache struct {
	prefix string
	shared plannercore.PrefixPlanCache
}

func (s *scopedInstancePlanCache) Get(key string, paramTypes any) (any, bool) {
	return s.shared.Get(s.prefix+key, paramTypes)
}

func (s *scopedInstancePlanCache) Put(key string, value, paramTypes any) bool {
	return s.shared.Put(s.prefix+key, value, paramTypes)
}

func (s *scopedInstancePlanCache) All() []any {
	return s.shared.AllWithPrefix(s.prefix)
}

func (s *scopedInstancePlanCache) Evict(evictAll bool) (string, int) {
	if evictAll {
		n := s.shared.EvictByPrefix(s.prefix)
		return fmt.Sprintf("evicted keyspace prefix %q", s.prefix), n
	}
	return s.shared.Evict(false)
}

func (s *scopedInstancePlanCache) Size() int64 {
	return int64(len(s.All()))
}

func (s *scopedInstancePlanCache) MemUsage() int64 {
	return s.shared.MemUsage()
}

func (s *scopedInstancePlanCache) GetLimits() (int64, int64) {
	return s.shared.GetLimits()
}

func (s *scopedInstancePlanCache) SetLimits(_, _ int64) {
	// Only the manager controls the shared budget.
}

// multiKSBindingCache is a zero-goroutine BindingCache backed by an ordinary Go map
// for multi-keyspace pool mode. Maps are lazily allocated on first SetBinding so
// keyspaces with no bindings incur zero heap allocations and zero goroutines.
type multiKSBindingCache struct {
	mu          sync.RWMutex
	bindings    map[string]*bindinfo.Binding
	digestBiMap bindinfo.DigestBiMap
	memUsage    int64
	maxCost     int64
}

func (c *multiKSBindingCache) MatchingBinding(sctx sessionctx.Context, noDBDigest string, tableNames []*ast.TableName) (*bindinfo.Binding, bool) {
	c.mu.RLock()
	if len(c.bindings) == 0 {
		c.mu.RUnlock()
		return nil, false
	}
	digests := c.digestBiMap.NoDBDigest2SQLDigest(noDBDigest)
	if len(digests) == 0 {
		c.mu.RUnlock()
		return nil, false
	}
	possibleBindings := make([]*bindinfo.Binding, 0, len(digests))
	for _, sqlDigest := range digests {
		if b, ok := c.bindings[sqlDigest]; ok {
			possibleBindings = append(possibleBindings, b)
		}
	}
	c.mu.RUnlock()
	if len(possibleBindings) == 0 {
		return nil, false
	}
	return bindinfo.CrossDBMatchBindings(sctx, tableNames, possibleBindings)
}

func (c *multiKSBindingCache) GetBinding(sqlDigest string) *bindinfo.Binding {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.bindings[sqlDigest]
}

func (c *multiKSBindingCache) GetAllBindings() []*bindinfo.Binding {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.bindings) == 0 {
		return nil
	}
	res := make([]*bindinfo.Binding, 0, len(c.bindings))
	for _, b := range c.bindings {
		res = append(res, b)
	}
	return res
}

func (c *multiKSBindingCache) SetBinding(sqlDigest string, binding *bindinfo.Binding) error {
	p := parser.New()
	stmt, err := p.ParseOneStmt(binding.BindSQL, binding.Charset, binding.Collation)
	if err != nil {
		return err
	}
	_, noDBDigest := bindinfo.NormalizeStmtForBinding(stmt, "", true)
	newSize := int64(binding.Size())
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxCost > 0 && newSize > c.maxCost {
		return nil
	}
	if c.bindings == nil {
		c.bindings = make(map[string]*bindinfo.Binding)
		c.digestBiMap = bindinfo.NewDigestBiMap()
	}
	c.removeLocked(sqlDigest)
	c.evictLocked(newSize)
	c.bindings[sqlDigest] = binding
	c.memUsage += newSize
	c.digestBiMap.Add(noDBDigest, sqlDigest)
	return nil
}

func (c *multiKSBindingCache) RemoveBinding(sqlDigest string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeLocked(sqlDigest)
}

func (c *multiKSBindingCache) removeLocked(sqlDigest string) {
	if old, ok := c.bindings[sqlDigest]; ok {
		c.memUsage -= int64(old.Size())
		delete(c.bindings, sqlDigest)
		c.digestBiMap.Del(sqlDigest)
	}
}

func (c *multiKSBindingCache) SetMemCapacity(capacity int64) {
	c.mu.Lock()
	c.maxCost = capacity
	c.evictLocked(0)
	c.mu.Unlock()
}

func (c *multiKSBindingCache) evictLocked(incoming int64) {
	if c.maxCost <= 0 {
		return
	}
	for digest := range c.bindings {
		if c.memUsage+incoming <= c.maxCost {
			break
		}
		c.removeLocked(digest)
	}
}

func (c *multiKSBindingCache) GetMemUsage() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.memUsage
}

func (c *multiKSBindingCache) GetMemCapacity() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.maxCost
}

func (c *multiKSBindingCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.bindings)
}

func (c *multiKSBindingCache) Close() {
	c.mu.Lock()
	c.bindings = nil
	c.digestBiMap = nil
	c.memUsage = 0
	c.mu.Unlock()
}
