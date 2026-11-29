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

package domain

import (
	"context"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/statistics/handle"
)

const (
	// ngaut/pools.NewResourcePool creates sessions lazily on demand; capacity only
	// sizes the channel buffer (a few KB). Keep capacity large enough for DDL's
	// workerPool + delRange + jobScheduler + nested SubmitBatch sessions, and use a
	// shorter idle timeout so burst DDL sessions are quickly recycled.
	thinDDLSessionPoolCap     = 64
	thinDDLSessionIdleTimeout = 30 * time.Second
)

// StartThin starts only the minimal services needed to serve full client SQL
// (and optional lightweight DDL) for a co-hosted keyspace inside a
// multi-keyspace TiDB pool. Heavy background loops (DXF, Runaway sync, TopN
// slow query, topology sync, log backup, replica check, RU writer, serverID
// keeper) are intentionally omitted.
func (do *Domain) StartThin(runDDL bool) error {
	if runDDL {
		sysFac := func() (pools.Resource, error) {
			return do.sysExecutorFactory(do)
		}
		sysCtxPool := pools.NewResourcePool(sysFac, thinDDLSessionPoolCap, thinDDLSessionPoolCap, thinDDLSessionIdleTimeout)
		if err := do.ddl.Start(ddl.Normal, sysCtxPool); err != nil {
			return err
		}
		do.minJobIDRefresher = do.ddl.GetMinJobIDRefresher()
		do.isSyncer.SetMinJobIDRefresher(do.minJobIDRefresher)
	}

	do.wg.Run(func() {
		do.isSyncer.SyncLoop(do.ctx)
	}, "loadSchemaInLoop")

	if runDDL {
		do.wg.Run(func() {
			do.isSyncer.MDLCheckLoop(do.ctx)
		}, "mdlCheckLoop")
		do.wg.Run(func() {
			do.info.ServerInfoSyncer().ServerInfoSyncLoop(do.store, do.exit)
		}, "infoSyncerKeeper")
	}

	return nil
}

// LoadStatsThin initializes a minimal StatsHandle with zero background workers
// (no auto-analyze, no stats owner campaign, no delta dumpers, no sub-loaders).
func (do *Domain) LoadStatsThin(ctx context.Context) error {
	statsHandle, err := handle.NewHandle(
		ctx,
		0,
		do.advancedSysSessionPool,
		&do.sysProcesses,
		nil,
		do.NextConnID,
		do.ReleaseConnID,
	)
	if err != nil {
		return err
	}
	close(statsHandle.InitStatsDone)
	do.statsHandle.Store(statsHandle)
	if do.ddl != nil {
		do.ddl.RegisterStatsHandle(statsHandle)
	}
	return nil
}
