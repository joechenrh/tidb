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

package vardef

import (
	"github.com/pingcap/tidb/pkg/sessionctx/slowlogrule"
	"go.uber.org/atomic"
)

// KeyspaceVars holds tenant-scoped atomic system variable states so co-hosted
// keyspaces in a multi-keyspace TiDB pool can independently modify and read
// database-level GLOBAL system variables without mutating process-wide globals.
//
// In classic single-tenant mode, Domain and SessionVars share
// DefaultKeyspaceVars(), whose fields back the legacy package-level vardef
// pointers for 100% backward compatibility.
type KeyspaceVars struct {
	// Read-only and SQL compatibility switches.
	RestrictedReadOnly  atomic.Bool
	SuperReadOnly       atomic.Bool
	EnableNoopVariables atomic.Bool
	EnableBatchDML      atomic.Bool

	// DDL & schema cache parameters.
	EnableFastCreateTable   atomic.Bool
	EnableCheckConstraint   atomic.Bool
	EnableForeignKey        atomic.Bool
	DDLReorgMaxWriteSpeed   atomic.Int64
	SchemaVersionCacheLimit atomic.Int64
	TableCacheLease         atomic.Int64

	// Optimizer, binding, paging & slow-log rule parameters.
	PagingSizeBytes            atomic.Int64
	EnableBindingUsage         atomic.Bool
	IgnoreInlistPlanDigest     atomic.Bool
	AnalyzeColumnOptions       atomic.String
	AnalyzeSampledNDVThreshold atomic.Int64
	PersistAnalyzeOptions      atomic.Bool
	StatsLoadPseudoTimeout     atomic.Bool
	StatsLoadSyncWait          atomic.Int64
	GlobalSlowLogRules         atomic.Pointer[slowlogrule.GlobalSlowLogRules]

	// Cloud external-workload (TTL & Auto-Analyze) tenant parameters.
	EnableTTLJob                       atomic.Bool
	TTLEnableIndexScan                 atomic.Bool
	TTLScanBatchSize                   atomic.Int64
	TTLDeleteBatchSize                 atomic.Int64
	TTLDeleteRateLimit                 atomic.Int64
	TTLJobScheduleWindowStartTime      atomic.Time
	TTLJobScheduleWindowEndTime        atomic.Time
	TTLScanWorkerCount                 atomic.Int32
	TTLDeleteWorkerCount               atomic.Int32
	TTLRunningTasks                    atomic.Int32
	RunAutoAnalyze                     atomic.Bool
	EnableAutoAnalyzePriorityQueue     atomic.Bool
	AutoAnalyzePartitionBatchSize      atomic.Int64
	MaxAutoAnalyzeTime                 atomic.Int64
	AutoAnalyzeConcurrency             atomic.Int32

	// Prepared statement, privilege & password policy parameters.
	MaxPreparedStmtCountValue          atomic.Int64
	PreparedStmtCount                  atomic.Int64
	PasswordValidationLength           atomic.Int32
	PasswordValidationMixedCaseCount   atomic.Int32
	PasswordValidationNumberCount      atomic.Int32
	PasswordValidationSpecialCharCount atomic.Int32
	PasswordHistory                    atomic.Int64
	PasswordReuseInterval              atomic.Int64
	AccelerateUserCreationUpdate       atomic.Bool
}

var defaultKeyspaceVars = NewKeyspaceVars()

// NewKeyspaceVars allocates a fresh KeyspaceVars initialized to TiDB's canonical
// system variable defaults.
func NewKeyspaceVars() *KeyspaceVars {
	kv := &KeyspaceVars{}
	kv.RestrictedReadOnly.Store(DefTiDBRestrictedReadOnly)
	kv.SuperReadOnly.Store(DefTiDBSuperReadOnly)
	kv.EnableNoopVariables.Store(DefTiDBEnableNoopVariables)
	kv.EnableBatchDML.Store(false)

	kv.EnableFastCreateTable.Store(DefTiDBEnableFastCreateTable)
	kv.EnableCheckConstraint.Store(DefTiDBEnableCheckConstraint)
	kv.EnableForeignKey.Store(true)
	kv.DDLReorgMaxWriteSpeed.Store(DefTiDBDDLReorgMaxWriteSpeed)
	kv.SchemaVersionCacheLimit.Store(DefTiDBSchemaVersionCacheLimit)
	kv.TableCacheLease.Store(DefTiDBTableCacheLease)

	kv.PagingSizeBytes.Store(DefPagingSizeBytes)
	kv.EnableBindingUsage.Store(DefTiDBEnableBindingUsage)
	kv.IgnoreInlistPlanDigest.Store(DefTiDBIgnoreInlistPlanDigest)
	kv.AnalyzeColumnOptions.Store(DefTiDBAnalyzeColumnOptions)
	kv.AnalyzeSampledNDVThreshold.Store(DefTiDBAnalyzeSampledNDVThreshold)
	kv.PersistAnalyzeOptions.Store(DefTiDBPersistAnalyzeOptions)
	kv.StatsLoadPseudoTimeout.Store(DefTiDBStatsLoadPseudoTimeout)
	kv.StatsLoadSyncWait.Store(DefTiDBStatsLoadSyncWait)
	kv.GlobalSlowLogRules.Store(&slowlogrule.GlobalSlowLogRules{
		RulesMap: make(map[int64]*slowlogrule.SlowLogRules),
	})

	kv.EnableTTLJob.Store(DefTiDBTTLJobEnable)
	kv.TTLEnableIndexScan.Store(DefTiDBTTLEnableIndexScan)
	kv.TTLScanBatchSize.Store(DefTiDBTTLScanBatchSize)
	kv.TTLDeleteBatchSize.Store(DefTiDBTTLDeleteBatchSize)
	kv.TTLDeleteRateLimit.Store(DefTiDBTTLDeleteRateLimit)
	kv.TTLJobScheduleWindowStartTime.Store(mustParseTime(FullDayTimeFormat, DefTiDBTTLJobScheduleWindowStartTime))
	kv.TTLJobScheduleWindowEndTime.Store(mustParseTime(FullDayTimeFormat, DefTiDBTTLJobScheduleWindowEndTime))
	kv.TTLScanWorkerCount.Store(DefTiDBTTLScanWorkerCount)
	kv.TTLDeleteWorkerCount.Store(DefTiDBTTLDeleteWorkerCount)
	kv.TTLRunningTasks.Store(DefTiDBTTLRunningTasks)
	kv.RunAutoAnalyze.Store(DefTiDBEnableAutoAnalyze)
	kv.EnableAutoAnalyzePriorityQueue.Store(DefTiDBEnableAutoAnalyzePriorityQueue)
	kv.AutoAnalyzePartitionBatchSize.Store(DefTiDBAutoAnalyzePartitionBatchSize)
	kv.MaxAutoAnalyzeTime.Store(DefTiDBMaxAutoAnalyzeTime)
	kv.AutoAnalyzeConcurrency.Store(DefTiDBAutoAnalyzeConcurrency)

	kv.MaxPreparedStmtCountValue.Store(DefMaxPreparedStmtCount)
	kv.PasswordValidationLength.Store(8)
	kv.PasswordValidationMixedCaseCount.Store(1)
	kv.PasswordValidationNumberCount.Store(1)
	kv.PasswordValidationSpecialCharCount.Store(1)
	kv.PasswordHistory.Store(DefPasswordReuseHistory)
	kv.PasswordReuseInterval.Store(DefPasswordReuseTime)
	kv.AccelerateUserCreationUpdate.Store(DefTiDBAccelerateUserCreationUpdate)
	return kv
}

// DefaultKeyspaceVars returns the process-default KeyspaceVars instance used in
// classic single-tenant mode and standalone unit tests.
func DefaultKeyspaceVars() *KeyspaceVars {
	return defaultKeyspaceVars
}
