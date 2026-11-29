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
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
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
