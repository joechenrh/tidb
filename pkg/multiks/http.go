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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// StatusHandler returns an HTTP handler exposing multi-keyspace pool status
// at GET /multi-keyspace/status.
func (m *Manager) StatusHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		m.writeStatus(w)
	}
}

func (m *Manager) writeStatus(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(m.SnapshotStatus()); err != nil {
		logutil.BgLogger().Warn("failed to encode multi-keyspace status", zap.Error(err))
	}
}

// FreezeHandler freezes the requested idle keyspace or all idle keyspaces if omitted.
func (m *Manager) FreezeHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ks := r.URL.Query().Get("keyspace")
		frozen := 0
		if ks == "" {
			frozen = m.FreezeIdleNow()
		} else if m.FreezeKeyspace(ks) {
			frozen = 1
		}
		w.Header().Set("Content-Type", "application/json")
		status := m.SnapshotStatus()
		if err := json.NewEncoder(w).Encode(map[string]any{"frozen": frozen, "keyspace": ks, "total_hydrated": status.TotalHydrated, "status": status}); err != nil {
			logutil.BgLogger().Warn("failed to encode multi-keyspace freeze response", zap.Error(err))
		}
	}
}

// EvictHandler evicts the requested idle keyspace or all idle keyspaces if omitted.
func (m *Manager) EvictHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		evicted := 0
		ks := r.URL.Query().Get("keyspace")
		if ks == "" {
			evicted = m.EvictIdleNow()
		} else if m.EvictKeyspace(ks) {
			evicted = 1
		}
		w.Header().Set("Content-Type", "application/json")
		// The placement controller checks for the target's absence before moving it.
		m.mu.Lock()
		total := len(m.entries)
		runtimes := make([]RuntimeStatus, 0, 1)
		if e := m.entries[ks]; e != nil {
			st := RuntimeStatus{Keyspace: ks, ActiveConns: e.activeConns}
			st.classify(nil)
			runtimes = append(runtimes, st)
		}
		m.mu.Unlock()
		if err := json.NewEncoder(w).Encode(map[string]any{
			"evicted": evicted, "keyspace": ks, "total_hydrated": total,
			"status": map[string]any{"total_hydrated": total, "total_evictions": m.totalEvictions.Load(), "runtimes": runtimes},
		}); err != nil {
			logutil.BgLogger().Warn("failed to encode multi-keyspace evict response", zap.Error(err))
		}
	}
}

// PlacementHandler handles placement changes for a single keyspace.
func (m *Manager) PlacementHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		path, ok := strings.CutPrefix(r.URL.Path, "/multi-keyspace/placements/")
		ks, action, found := strings.Cut(path, "/")
		if !ok || !found || validateKeyspace(ks) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		valid := func(body any) bool { return dec.Decode(body) == nil && dec.Decode(new(any)) == io.EOF }
		ctx := r.Context()
		var result PlacementResult
		var err error
		switch action {
		case "reserve":
			var body struct {
				CloudTenantContext
				Epoch *uint64 `json:"placement_epoch"`
				Pin   bool    `json:"pin"`
				Warm  bool    `json:"warm"`
			}
			if !valid(&body) || body.Epoch == nil || body.KeyspaceName != "" && body.KeyspaceName != ks || body.MaxIdleTimeout < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body.KeyspaceName = ks
			body.PlacementEpoch = *body.Epoch
			result, err = m.Reserve(ctx, body.CloudTenantContext, body.Pin, body.Warm)
		case "drain", "revoke":
			var body struct {
				Epoch   *uint64 `json:"epoch"`
				Timeout string  `json:"timeout"`
			}
			if !valid(&body) || body.Epoch == nil || action == "revoke" && body.Timeout != "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if action == "revoke" {
				result, err = m.Revoke(ks, *body.Epoch)
				break
			}
			if body.Timeout != "" {
				d, parseErr := time.ParseDuration(body.Timeout)
				if parseErr != nil || d <= 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, d)
				defer cancel()
			}
			result, err = m.Drain(ctx, ks, *body.Epoch)
		default:
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch {
		case err == nil:
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(result); err != nil {
				logutil.BgLogger().Warn("failed to encode placement response", zap.Error(err))
			}
		case errors.Is(err, ErrStalePlacementEpoch):
			w.WriteHeader(http.StatusConflict)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			w.WriteHeader(http.StatusGatewayTimeout)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}
}
