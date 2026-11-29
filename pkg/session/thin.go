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

package session

import (
	"context"
	"sync"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	thinProcessInitMu   sync.Mutex
	thinProcessInitDone bool
)

// BootstrapThinKeyspaceSession hydrates a lightweight Domain for a single
// keyspace inside a multi-keyspace TiDB pool. If the keyspace has never been
// bootstrapped, it performs initial schema bootstrap once; otherwise it takes
// the fast hydration path with minimal sessions and zero heavy background loops
// (no DXF, no stats auto-analyze/owner, no TTL, no MV service, no GC worker,
// no runaway sync loop, no plan replayer workers, no telemetry).
func BootstrapThinKeyspaceSession(ctx context.Context, store kv.Storage, runDDL bool) (_ *domain.Domain, err error) {
	if err = initLegacyECDSASessionToken(store, false); err != nil {
		return nil, err
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnBootstrap)
	ver := getStoreBootstrapVersionWithCache(store)
	if kerneltype.IsNextGen() {
		if err = bootstrapSchemas(store); err != nil {
			return nil, err
		}
	}
	if err = InitDDLTables(store); err != nil {
		return nil, err
	}
	if err = InitTiDBSchemaCacheSize(store); err != nil {
		return nil, err
	}
	if ver < currentBootstrapVersion {
		logutil.BgLogger().Info("bootstrapping new keyspace in thin multi-keyspace mode",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Int64("currVer", ver),
			zap.Int64("targetVer", currentBootstrapVersion))
		if err = runInBootstrapSession(store, ver, domainCreateOptions{thinMode: true}); err != nil {
			return nil, err
		}
		if err = initLegacyECDSASessionToken(store, false); err != nil {
			return nil, err
		}
	}

	if _, err = initMDLVariable(store, mdlInitEnableOnNull); err != nil {
		return nil, err
	}

	// Process-wide timezone and collation flags only need to be initialized once
	// across co-hosted keyspaces, avoiding a throwaway temporary Domain on every
	// cold-wake hydration.
	thinProcessInitMu.Lock()
	needGlobalInit := !thinProcessInitDone
	thinProcessInitMu.Unlock()
	if needGlobalInit {
		if err = initGlobalVarFromSystemDB(ctx, store); err != nil {
			return nil, err
		}
		thinProcessInitMu.Lock()
		thinProcessInitDone = true
		thinProcessInitMu.Unlock()
	}

	dom, err := domap.getWithEtcdClient(store, nil, nil, domainCreateOptions{thinMode: true})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			dom.Close()
		}
	}()

	sessions, err := createThinSessions(store, dom)
	if err != nil {
		return nil, err
	}

	if err = dom.StartThin(runDDL); err != nil {
		return nil, err
	}

	cfg := config.GetGlobalConfig()
	if !cfg.Security.SkipGrantTable {
		if err = dom.LoadPrivilegeLoop(sessions[thinPrivilegeSession]); err != nil {
			return nil, err
		}
	}
	if err = dom.LoadSysVarCacheLoop(sessions[thinSysvarSession]); err != nil {
		return nil, err
	}
	if err = dom.InitBindingHandle(); err != nil {
		return nil, err
	}
	if err = dom.LoadStatsThin(ctx); err != nil {
		return nil, err
	}
	dom.InitInstancePlanCache()
	return dom, nil
}

const (
	thinPrivilegeSession = iota
	thinSysvarSession
	thinSessionCount
)

func createThinSessions(store kv.Storage, dom *domain.Domain) ([]*session, error) {
	sessions := make([]*session, thinSessionCount)
	dom.SetOnClose(func() {
		for _, s := range sessions {
			if s != nil {
				s.Close()
			}
		}
		domap.Delete(store)
	})
	for i := range sessions {
		s, err := createSessionWithOpt(store, dom, dom.GetSchemaValidator(), dom.InfoCache(), nil)
		if err != nil {
			return nil, err
		}
		sessions[i] = s
		s.GetSessionVars().InRestrictedSQL = true
	}
	return sessions, nil
}
