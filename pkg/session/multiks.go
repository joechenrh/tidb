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
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	pd "github.com/tikv/pd/client"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// MultiKSBootstrapOptions supplies the services owned by a tenant runtime.
type MultiKSBootstrapOptions struct {
	PodServerID    uint64
	PlanCache      sessionctx.InstancePlanCache
	BindingCache   bindinfo.BindingCache
	QueryGuard     domain.QueryGuard
	RunDDL         bool
	LazyDDL        bool
	ExtWorkloadMgr extworkload.Manager
	// NewEtcdClients supplies a fresh namespaced and unprefixed pair for each
	// bootstrap or runtime domain, including retries after a failed Init.
	NewEtcdClients    func(kv.Storage) (*clientv3.Client, *clientv3.Client, error)
	SessionMgr        sessmgr.Manager
	SessionMgrFactory func(*domain.Domain) sessmgr.Manager
}

// BootstrapSessionMultiKS starts a tenant domain outside the global domain map.
func BootstrapSessionMultiKS(ctx context.Context, store kv.Storage, opts MultiKSBootstrapOptions) (_ *domain.Domain, err error) {
	if err = initLegacyECDSASessionToken(store, false); err != nil {
		return nil, err
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnBootstrap)
	ver, err := getStoreBootstrapVersionWithCache(store)
	if err != nil {
		return nil, err
	}
	if kerneltype.IsNextGen() {
		if err = bootstrapSchemas(store); err != nil {
			return nil, err
		}
	}
	if err = InitDDLTables(store); err != nil {
		return nil, err
	}
	domOpts := domainCreateOptions{
		multiKSMode:    true,
		podServerID:    opts.PodServerID,
		multiKSCtx:     ctx,
		extWorkloadMgr: opts.ExtWorkloadMgr,
		newEtcdClients: opts.NewEtcdClients,
	}
	if ver < currentBootstrapVersion {
		logutil.BgLogger().Info("bootstrapping new keyspace in multi-keyspace mode",
			zap.String("keyspace", store.GetKeyspace()),
			zap.Int64("currVer", ver),
			zap.Int64("targetVer", currentBootstrapVersion))
		if err = runInBootstrapSession(store, ver, domOpts); err != nil {
			return nil, err
		}
		if err = initLegacyECDSASessionToken(store, false); err != nil {
			return nil, err
		}
	} else if err = checkAndInitMultiKSMDL(store); err != nil {
		return nil, err
	}

	dom, err := newDomain(store, nil, nil, domOpts)
	if err != nil {
		return nil, err
	}
	if opts.SessionMgrFactory != nil {
		opts.SessionMgr = opts.SessionMgrFactory(dom)
	}
	if opts.SessionMgr != nil && dom.InfoSyncer() != nil {
		dom.InfoSyncer().SetSessionManager(opts.SessionMgr)
	}
	defer func() {
		if err != nil {
			dom.Close()
		}
	}()

	if err = validateAndInitMultiKSSystemDBBaseline(ctx, store, dom); err != nil {
		return nil, err
	}

	if err = dom.StartMultiKS(opts.RunDDL, opts.LazyDDL, opts.QueryGuard); err != nil {
		return nil, err
	}

	cfg := config.GetGlobalConfig()
	if err = dom.LoadPrivilegeAndSysVarMultiKS(!cfg.Security.SkipGrantTable); err != nil {
		return nil, err
	}
	if err = dom.LoadBindingHandle(opts.BindingCache); err != nil {
		return nil, err
	}
	if err = dom.LoadStatsMultiKS(ctx); err != nil {
		return nil, err
	}
	if opts.PlanCache != nil {
		cache := opts.PlanCache
		dom.SetInstancePlanCacheMultiKS(cache, func() { cache.Evict(true) })
	} else {
		dom.SetInstancePlanCacheMultiKS(plannercore.NewInstancePlanCache(0, 0), nil)
	}
	InitializeExternalWorkloadGCV2(ctx, store, dom, opts.ExtWorkloadMgr)
	return dom, nil
}

// InitializeExternalWorkloadGCV2 initializes the keyspace-level GCV2 task on
// the external workload controller using the store's effective tidb_gc_life_time,
// detaching and closing mgr on failure so TiDB continues without external coordination.
func InitializeExternalWorkloadGCV2(ctx context.Context, store kv.Storage, dom *domain.Domain, mgr extworkload.Manager) {
	if diagnosticmode.Enabled() || !extworkload.IsMaster(mgr) || !pd.IsKeyspaceUsingKeyspaceLevelGC(mgr.Meta()) {
		return
	}
	se, err := CreateSessionWithDomain(store, dom)
	if err != nil {
		logutil.BgLogger().Warn("failed to open session for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	defer se.Close()
	gcLifeTimeVal, err := variable.GetSysVar(vardef.TiDBGCLifetime).GetGlobalFromHook(ctx, se.GetSessionVars())
	if err != nil {
		logutil.BgLogger().Warn("failed to load GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	gcLifeTime, err := time.ParseDuration(gcLifeTimeVal)
	if err != nil {
		logutil.BgLogger().Warn("failed to parse GC life time for external workload GCV2 init; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
		return
	}
	if err := mgr.InitializeGCV2(ctx, gcLifeTime); err != nil {
		logutil.BgLogger().Warn("failed to initialize external workload GCV2 task; detaching manager",
			zap.String("keyspace", store.GetKeyspace()), zap.Error(err))
		detachExternalWorkloadManager(dom, mgr)
	}
}

func detachExternalWorkloadManager(dom *domain.Domain, mgr extworkload.Manager) {
	dom.SetExternalWorkloadManager(nil)
	if err := mgr.Close(); err != nil {
		logutil.BgLogger().Warn("failed to close detached external workload manager", zap.Error(err))
	}
}

// checkAndInitMultiKSMDL enforces homogeneous MDL=ON admission across co-hosted
// keyspaces in a multi-keyspace TiDB pool.
func checkAndInitMultiKSMDL(store kv.Storage) error {
	_, err := initMDLVariable(store, mdlInitRequireEnabled)
	return err
}

// Tenant hydration must never change process-wide collation or time zone.
func validateAndInitMultiKSSystemDBBaseline(ctx context.Context, store kv.Storage, dom *domain.Domain) error {
	sess, err := createSessionWithOpt(store, dom, dom.GetSchemaValidator(), dom.InfoCache(), nil)
	if err != nil {
		return err
	}
	defer sess.Close()

	ksNewCollation, err := loadCollationParameter(ctx, sess)
	if err != nil {
		return err
	}
	podNewCollation := collate.NewCollationEnabled()
	if ksNewCollation != podNewCollation {
		return errors.Errorf(
			"cannot hydrate keyspace %q in shared multi-keyspace pool: persisted new_collation_enabled=%v mismatches pod baseline %v (route heterogeneous keyspace to a dedicated TiDB instance)",
			store.GetKeyspace(), ksNewCollation, podNewCollation,
		)
	}

	tz, err := sess.getTableValue(ctx, mysql.TiDBTable, tidbSystemTZ)
	if err != nil {
		return err
	}
	podTZ, err := timeutil.GetSystemTZ()
	if err != nil {
		podTZ = timeutil.InferSystemTZ()
	}
	if tz != podTZ {
		return errors.New("persisted system_tz mismatches pod baseline")
	}
	return nil
}
