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
	"context"
	"crypto/tls"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const keyspaceConnectAttr = "keyspace"

// MultiKeyspaceDriver implements IDriver by lazily acquiring a thin keyspace
// runtime from multiks.Manager for each incoming MySQL connection and releasing
// it automatically when TiDBContext.Close runs.
type MultiKeyspaceDriver struct {
	mgr *multiks.Manager
}

var _ IDriver = (*MultiKeyspaceDriver)(nil)

// NewMultiKeyspaceDriver creates a new MultiKeyspaceDriver backed by mgr.
func NewMultiKeyspaceDriver(mgr *multiks.Manager) *MultiKeyspaceDriver {
	return &MultiKeyspaceDriver{mgr: mgr}
}

// attachServer binds s to d's runtime manager so every hydrated keyspace
// Domain receives a strictly keyspace-scoped SessionManager on its InfoSyncer
// rather than the unscoped global Server.
func (d *MultiKeyspaceDriver) attachServer(s *Server) {
	d.mgr.SetOnHydrateHook(func(keyspace string, dom *domain.Domain) {
		s.attachDomainKeyspaceSessionManager(keyspace, dom)
	})
}

// OpenCtx implements IDriver. Multi-keyspace connections must use
// openCtxForKeyspace so a target keyspace is supplied.
func (*MultiKeyspaceDriver) OpenCtx(
	uint64, uint32, uint8, string, *tls.ConnectionState, *extension.SessionExtensions,
) (*TiDBContext, error) {
	return nil, errors.New("keyspace is required in multi-keyspace mode: connect as '<keyspace>.<user>' or set connection attribute 'keyspace'")
}

func (d *MultiKeyspaceDriver) openCtxForKeyspace(
	ctx context.Context,
	keyspaceName string,
	connID uint64,
	capability uint32,
	collation uint8,
	_ string,
	tlsState *tls.ConnectionState,
	extensions *extension.SessionExtensions,
) (*TiDBContext, error) {
	handle, err := d.mgr.Acquire(ctx, keyspaceName)
	if err != nil {
		return nil, err
	}
	tc, err := initDriverSessionCtx(handle.Store(), connID, capability, collation, tlsState, extensions, handle.Release)
	if err != nil {
		handle.Release()
		return nil, err
	}
	return tc, nil
}

// ExtractKeyspaceAndUser extracts the target keyspace name and bare username
// from a MySQL handshake. Explicit connection attribute "keyspace" takes
// precedence; otherwise the Starter convention "<keyspace>.<user>" is parsed.
func ExtractKeyspaceAndUser(user string, attrs map[string]string) (keyspaceName string, bareUser string) {
	if attrs != nil {
		if ks := strings.TrimSpace(attrs[keyspaceConnectAttr]); ks != "" {
			if prefix := ks + "."; strings.HasPrefix(user, prefix) && len(user) > len(prefix) {
				return ks, user[len(prefix):]
			}
			return ks, user
		}
	}
	if idx := strings.IndexByte(user, '.'); idx > 0 && idx < len(user)-1 {
		return user[:idx], user[idx+1:]
	}
	return "", user
}

// keyspaceSessionManager wraps *Server to enforce strict per-keyspace isolation
// for SHOW PROCESSLIST, INFORMATION_SCHEMA.PROCESSLIST/TIDB_TRX, SESSION_CONNECT_ATTRS,
// KILL, and MDL/flashback checks so co-hosted tenants can never observe or kill
// sibling keyspaces' connections.
type keyspaceSessionManager struct {
	server              *Server
	keyspace            string
	dom                 *domain.Domain
	lastPrintMDLLogNano atomic.Int64
}

var (
	_ sessmgr.Manager           = (*keyspaceSessionManager)(nil)
	_ sessmgr.NormalCloseKiller = (*keyspaceSessionManager)(nil)
)

func (s *Server) attachDomainKeyspaceSessionManager(keyspace string, dom *domain.Domain) sessmgr.Manager {
	ksm := &keyspaceSessionManager{
		server:   s,
		keyspace: keyspace,
		dom:      dom,
	}
	ksm.lastPrintMDLLogNano.Store(time.Now().UnixNano())
	if dom != nil && dom.InfoSyncer() != nil {
		dom.InfoSyncer().SetSessionManager(ksm)
	}
	return ksm
}

func (s *Server) newKeyspaceSessionManager(keyspace string, se sessionctx.Context) sessmgr.Manager {
	var dom *domain.Domain
	if se != nil {
		dom = domain.GetDomain(se)
	}
	if dom != nil && dom.InfoSyncer() != nil {
		if sm := dom.InfoSyncer().GetSessionManager(); sm != nil && sm != s {
			return sm
		}
	}
	return s.attachDomainKeyspaceSessionManager(keyspace, dom)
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

func (m *keyspaceSessionManager) StoreInternalSession(se any) {
	m.server.StoreInternalSession(se)
}

func (m *keyspaceSessionManager) DeleteInternalSession(se any) {
	m.server.DeleteInternalSession(se)
}

func (m *keyspaceSessionManager) ContainsInternalSession(se any) bool {
	return m.server.ContainsInternalSession(se)
}

func (m *keyspaceSessionManager) InternalSessionCount() int {
	return m.server.InternalSessionCount()
}

func (m *keyspaceSessionManager) GetInternalSessionStartTSList() []uint64 {
	return m.server.GetInternalSessionStartTSList()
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
