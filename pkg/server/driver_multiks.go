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
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/infoschema/issyncer/mdldef"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/logutil"
	tlsutil "github.com/pingcap/tidb/pkg/util/tls"
	"go.uber.org/zap"
)

const keyspaceConnectAttr = "keyspace"

// MultiKeyspaceDriver implements KeyspaceAwareDriver by lazily acquiring a thin
// keyspace runtime from multiks.Manager for each incoming MySQL connection and
// releasing it automatically when TiDBContext.Close runs.
type MultiKeyspaceDriver struct {
	mgr *multiks.Manager
}

var _ KeyspaceAwareDriver = (*MultiKeyspaceDriver)(nil)

// NewMultiKeyspaceDriver creates a new MultiKeyspaceDriver backed by mgr.
func NewMultiKeyspaceDriver(mgr *multiks.Manager) *MultiKeyspaceDriver {
	return &MultiKeyspaceDriver{mgr: mgr}
}

// Manager returns the underlying multi-keyspace runtime Manager.
func (d *MultiKeyspaceDriver) Manager() *multiks.Manager {
	return d.mgr
}

// AttachServer binds s to d's runtime manager so every hydrated keyspace
// Domain receives a strictly keyspace-scoped SessionManager on its InfoSyncer
// rather than the unscoped global Server.
func (d *MultiKeyspaceDriver) AttachServer(s *Server) {
	if d == nil || d.mgr == nil || s == nil {
		return
	}
	d.mgr.SetOnHydrateHook(func(keyspace string, dom *domain.Domain) {
		s.ensureDomainKeyspaceSessionManager(keyspace, dom)
	})
}

// OpenCtx implements IDriver. Multi-keyspace connections must use
// OpenCtxForKeyspace so a target keyspace is supplied.
func (*MultiKeyspaceDriver) OpenCtx(
	uint64, uint32, uint8, string, *tls.ConnectionState, *extension.SessionExtensions,
) (*TiDBContext, error) {
	return nil, errors.New("keyspace is required in multi-keyspace mode: connect as '<keyspace>.<user>' or set connection attribute 'keyspace'")
}

// OpenCtxForKeyspace acquires the target keyspace runtime and opens a session
// bound to that keyspace's storage and thin Domain.
func (d *MultiKeyspaceDriver) OpenCtxForKeyspace(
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

	se, err := session.CreateSession(handle.Store())
	if err != nil {
		handle.Release()
		return nil, err
	}
	se.SetTLSState(tlsState)
	if err = se.SetCollation(int(collation)); err != nil {
		se.Close()
		handle.Release()
		return nil, err
	}
	se.SetClientCapability(capability)
	se.SetConnectionID(connID)
	if deploymode.IsStarter() {
		if err = se.GetSessionVars().SetSystemVar(vardef.MaxAllowedPacket, strconv.FormatUint(config.GetMaxAllowedPacket(), 10)); err != nil {
			se.Close()
			handle.Release()
			return nil, err
		}
	}
	tc := &TiDBContext{
		Session: se,
		stmts:   make(map[int]*TiDBStatement),
		onClose: handle.Release,
	}
	se.SetSessionStatesHandler(sessionstates.StatePrepareStmt, tc)
	se.SetExtensions(extensions)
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

func (s *Server) ensureDomainKeyspaceSessionManager(keyspace string, dom *domain.Domain) *keyspaceSessionManager {
	if dom != nil && dom.InfoSyncer() != nil {
		if existing, ok := dom.InfoSyncer().GetSessionManager().(*keyspaceSessionManager); ok && existing.server == s && existing.keyspace == keyspace && existing.dom == dom {
			return existing
		}
	}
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
	return s.ensureDomainKeyspaceSessionManager(keyspace, dom)
}

func (m *keyspaceSessionManager) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	rs := make(map[uint64]*sessmgr.ProcessInfo)
	m.server.rwlock.RLock()
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		if pi := client.ctx.ShowProcess(); pi != nil {
			rs[pi.ID] = pi
		}
	}
	m.server.rwlock.RUnlock()
	if m.dom != nil {
		maps.Copy(rs, m.dom.SysProcTracker().GetSysProcessList())
	}
	return rs
}

func (m *keyspaceSessionManager) ShowTxnList() []*txninfo.TxnInfo {
	m.server.rwlock.RLock()
	defer m.server.rwlock.RUnlock()
	rs := make([]*txninfo.TxnInfo, 0)
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		if client.ctx.Session != nil {
			info := client.ctx.Session.TxnInfo()
			if info != nil && info.ProcessInfo != nil {
				rs = append(rs, info)
			}
		}
	}
	return rs
}

func (m *keyspaceSessionManager) GetProcessInfo(id uint64) (*sessmgr.ProcessInfo, bool) {
	m.server.rwlock.RLock()
	conn, ok := m.server.clients[id]
	var sameKS bool
	if ok {
		sameKS = conn.keyspaceName == m.keyspace
	}
	m.server.rwlock.RUnlock()
	if ok {
		if !sameKS {
			return &sessmgr.ProcessInfo{}, false
		}
		return conn.ctx.ShowProcess(), true
	}
	if m.dom != nil {
		if pinfo, ok2 := m.dom.SysProcTracker().GetSysProcessList()[id]; ok2 {
			return pinfo, true
		}
	}
	return &sessmgr.ProcessInfo{}, false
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
	m.server.rwlock.Lock()
	defer m.server.rwlock.Unlock()
	for _, conn := range m.server.clients {
		if conn.keyspaceName != m.keyspace {
			continue
		}
		conn.setStatus(connStatusShutdown)
		if err := conn.closeWithoutLock(); err != nil {
			terror.Log(err)
		}
		if conn.bufReadConn != nil {
			if err := conn.bufReadConn.SetReadDeadline(time.Now()); err != nil {
				logutil.BgLogger().Warn("error setting read deadline for kill.", zap.Error(err))
			}
		}
		killQuery(conn, false, false)
	}
	if m.dom != nil {
		tracker := m.dom.SysProcTracker()
		for connID := range tracker.GetSysProcessList() {
			tracker.KillSysProcess(connID)
		}
	}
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
	m.server.rwlock.RLock()
	defer m.server.rwlock.RUnlock()
	printLog := false
	nowNano := time.Now().UnixNano()
	lastNano := m.lastPrintMDLLogNano.Load()
	if nowNano-lastNano > int64(10*time.Second) && m.lastPrintMDLLogNano.CompareAndSwap(lastNano, nowNano) {
		printLog = true
	}
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		se := client.ctx.Session
		if se != nil {
			variable.RemoveLockDDLJobs(se.GetSessionVars(), jobs, printLog)
		}
	}
}

func (m *keyspaceSessionManager) KillNonFlashbackClusterConn() {
	m.server.rwlock.RLock()
	var connIDs []uint64
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		if client.ctx.Session != nil {
			processInfo := client.ctx.Session.ShowProcess()
			if processInfo == nil || processInfo.StmtCtx == nil {
				connIDs = append(connIDs, client.connectionID)
				continue
			}
			ddlPlan, ok := processInfo.StmtCtx.GetPlan().(*core.DDL)
			if !ok {
				connIDs = append(connIDs, client.connectionID)
				continue
			}
			_, ok = ddlPlan.Statement.(*ast.FlashBackToTimestampStmt)
			if !ok {
				connIDs = append(connIDs, client.connectionID)
			}
		}
	}
	m.server.rwlock.RUnlock()
	for _, id := range connIDs {
		m.Kill(id, false, false, false)
	}
}

func (m *keyspaceSessionManager) GetConAttrs(user *auth.UserIdentity) map[uint64]map[string]string {
	m.server.rwlock.RLock()
	defer m.server.rwlock.RUnlock()
	rs := make(map[uint64]map[string]string)
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		if user != nil {
			if user.Username != client.user || user.Hostname != client.peerHost {
				continue
			}
		}
		if pi := client.ctx.ShowProcess(); pi != nil {
			rs[pi.ID] = client.attrs
		}
	}
	return rs
}

func (m *keyspaceSessionManager) GetStatusVars() map[uint64]map[string]string {
	m.server.rwlock.RLock()
	defer m.server.rwlock.RUnlock()
	rs := make(map[uint64]map[string]string)
	for _, client := range m.server.clients {
		if client.keyspaceName != m.keyspace {
			continue
		}
		if pi := client.ctx.ShowProcess(); pi != nil {
			if connState := client.getTLSState(); connState != nil {
				rs[pi.ID] = map[string]string{
					"Ssl_cipher":  tlsutil.CipherSuiteName(connState.CipherSuite),
					"Ssl_version": tlsutil.VersionName(connState.Version),
				}
			}
		}
	}
	return rs
}
