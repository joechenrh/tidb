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
	"context"
	"crypto/tls"
	"strings"

	"github.com/gorilla/mux"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
)

type mysqlDriver struct {
	*Manager
}

// NewDriver routes connections through mgr and pins each runtime for the session lifetime.
func NewDriver(mgr *Manager) server.MultiKeyspaceDriver {
	return &mysqlDriver{Manager: mgr}
}

func (d *mysqlDriver) RegisterHTTPHandlers(router *mux.Router) {
	router.HandleFunc("/multi-keyspace/status", d.StatusHandler()).Name("MultiKeyspaceStatus")
	router.HandleFunc("/multi-keyspace/freeze", d.FreezeHandler()).Name("MultiKeyspaceFreeze")
	router.HandleFunc("/multi-keyspace/evict", d.EvictHandler()).Name("MultiKeyspaceEvict")
	router.PathPrefix("/multi-keyspace/placements/").HandlerFunc(d.PlacementHandler()).Name("MultiKeyspacePlacement")
}

func (d *mysqlDriver) ResolveRPCDomain(name string, id uint32) (*domain.Domain, func()) {
	h, ok := d.AcquireHydratedForRPC(name, id)
	if !ok {
		return nil, nil
	}
	return h.Domain(), h.Release
}

func (*mysqlDriver) ResolveKeyspace(user string, attrs map[string]string, bound string) (string, string, error) {
	ks, bareUser := ExtractKeyspaceAndUser(user, attrs)
	switch {
	case ks == "" && bound == "":
		return "", "", errors.New("keyspace is required in multi-keyspace mode: specify username as '<keyspace>.<user>' or connection attribute 'keyspace'")
	case ks == "":
		return bound, user, nil
	case bound != "" && ks != bound:
		return "", "", errors.Errorf("cannot switch keyspace from %q to %q via COM_CHANGE_USER", bound, ks)
	}
	return ks, bareUser, nil
}

// OpenCtx pins the selected tenant until the connection closes.
func (d *mysqlDriver) OpenCtx(ctx context.Context, connID uint64, capability uint32, collation uint8, _ string, keyspaceName string, tlsState *tls.ConnectionState,
	extensions *extension.SessionExtensions,
) (*server.TiDBContext, error) {
	handle, err := d.Acquire(ctx, keyspaceName)
	if err != nil {
		return nil, err
	}
	se, err := session.CreateSessionWithDomain(handle.Store(), handle.Domain())
	if err != nil {
		handle.Release()
		return nil, err
	}
	se.SetSessionManager(handle.Domain().InfoSyncer().GetSessionManager())
	tc, err := server.NewTiDBContext(se, connID, capability, collation, tlsState, extensions, handle.Release)
	if err != nil {
		handle.Release()
		return nil, err
	}
	if tenant := handle.TenantContext(); tenant.ExportID != "" || tenant.ResourceGroup != "" {
		vars := se.GetSessionVars()
		vars.PlacementResourceGroup = tenant.EffectiveResourceGroup()
		vars.SetResourceGroupName(vars.PlacementResourceGroup)
		vars.StmtCtx.ResourceGroupName = vars.ResourceGroupName
	}
	return tc, nil
}

// ExtractKeyspaceAndUser extracts the target keyspace name and bare username
// from a MySQL handshake. Explicit connection attribute "keyspace" takes
// precedence; otherwise the Starter convention "<keyspace>.<user>" is parsed.
func ExtractKeyspaceAndUser(user string, attrs map[string]string) (keyspaceName string, bareUser string) {
	if attrs != nil {
		if ks := strings.TrimSpace(attrs["keyspace"]); ks != "" {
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
