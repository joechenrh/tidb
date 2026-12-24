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

package server

import (
	"crypto/tls"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// MultiKeyspaceDriver routes MySQL and status traffic to co-hosted keyspaces.
type MultiKeyspaceDriver interface {
	IDriver
	ServerID() uint64
	NextConnID() uint64
	ReleaseConnID(uint64)
	ResolveKeyspace(user string, attrs map[string]string, bound string) (keyspace, bareUser string, err error)
	RegisterHTTPHandlers(*mux.Router)
	// ResolveRPCDomain pins an already hydrated domain until release, or returns nil, nil.
	ResolveRPCDomain(name string, id uint32) (dom *domain.Domain, release func())
	SetSessionManagerFactory(func(string, *domain.Domain) sessmgr.Manager)
}

// keyspaceSessionManager wraps *Server to enforce strict per-keyspace isolation
// for SHOW PROCESSLIST, INFORMATION_SCHEMA.PROCESSLIST/TIDB_TRX, SESSION_CONNECT_ATTRS,
// KILL, and MDL/flashback checks so co-hosted tenants can never observe or kill
// sibling keyspaces' connections.
type keyspaceSessionManager struct {
	internalSessionRegistry
	server              *Server
	keyspace            string
	dom                 *domain.Domain
	lastPrintMDLLogNano atomic.Int64
}

var (
	_ sessmgr.Manager           = (*keyspaceSessionManager)(nil)
	_ sessmgr.NormalCloseKiller = (*keyspaceSessionManager)(nil)
)

func (s *Server) newKeyspaceSessionManager(keyspace string, dom *domain.Domain) sessmgr.Manager {
	ksm := &keyspaceSessionManager{
		internalSessionRegistry: internalSessionRegistry{internalSessions: make(map[any]struct{})},
		server:                  s,
		keyspace:                keyspace,
		dom:                     dom,
	}
	ksm.lastPrintMDLLogNano.Store(time.Now().UnixNano())
	return ksm
}

func (m *keyspaceSessionManager) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	return m.server.showProcessList(m.keyspace, m.dom)
}

func (m *keyspaceSessionManager) ShowTxnList() []*txninfo.TxnInfo {
	return m.server.showTxnList(m.keyspace)
}

func (m *keyspaceSessionManager) GetProcessInfo(id uint64) (*sessmgr.ProcessInfo, bool) {
	return m.server.getProcessInfo(id, m.keyspace, m.dom)
}

func (m *keyspaceSessionManager) Kill(connectionID uint64, query bool, maxExecutionTime bool, runaway bool) {
	m.killScoped(connectionID, query, maxExecutionTime, runaway, "")
}

func (m *keyspaceSessionManager) KillWithNormalCloseMsg(connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string) {
	m.killScoped(connectionID, query, maxExecutionTime, runaway, normalCloseMsg)
}

func (m *keyspaceSessionManager) killScoped(connectionID uint64, query bool, maxExecutionTime bool, runaway bool, normalCloseMsg string) {
	m.server.rwlock.RLock()
	conn, ok := m.server.clients[connectionID]
	sameKS := ok && conn.keyspaceName == m.keyspace
	m.server.rwlock.RUnlock()

	if ok {
		if !sameKS {
			logutil.BgLogger().Warn("blocked cross-keyspace kill attempt",
				zap.String("callerKeyspace", m.keyspace),
				zap.String("targetKeyspace", conn.keyspaceName),
				zap.Uint64("conn", connectionID))
			return
		}
		m.server.kill(connectionID, query, maxExecutionTime, runaway, normalCloseMsg)
		return
	}
	if m.dom != nil {
		metrics.ServerEventCounter.WithLabelValues(metrics.EventKill).Inc()
		m.dom.SysProcTracker().KillSysProcess(connectionID)
	}
}

func (m *keyspaceSessionManager) KillAllConnections() {
	logutil.BgLogger().Info("kill all connections for keyspace",
		zap.String("category", "server"),
		zap.String("keyspace", m.keyspace))
	m.server.killAllConnections(m.keyspace, m.dom)
}

func (m *keyspaceSessionManager) UpdateTLSConfig(cfg *tls.Config) {
	m.server.UpdateTLSConfig(cfg)
}

func (m *keyspaceSessionManager) GetTLSConfig() *tls.Config {
	return m.server.GetTLSConfig()
}

func (m *keyspaceSessionManager) ServerID() uint64 {
	if m.dom != nil {
		return m.dom.ServerID()
	}
	return m.server.ServerID()
}

func (m *keyspaceSessionManager) CheckOldRunningTxn(jobs map[int64]*mdldef.JobMDL) {
	m.server.checkOldRunningTxn(jobs, m.keyspace, &m.lastPrintMDLLogNano)
}

func (m *keyspaceSessionManager) KillNonFlashbackClusterConn() {
	m.server.killNonFlashbackClusterConn(m.keyspace, m.Kill)
}

func (m *keyspaceSessionManager) GetConAttrs(user *auth.UserIdentity) map[uint64]map[string]string {
	return m.server.getConAttrs(user, m.keyspace)
}

func (m *keyspaceSessionManager) GetStatusVars() map[uint64]map[string]string {
	return m.server.getStatusVars(m.keyspace)
}
