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
	"encoding/json"
	"net/http"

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
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(m.SnapshotStatus()); err != nil {
			logutil.BgLogger().Warn("failed to encode multi-keyspace status", zap.Error(err))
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
		if ks := r.URL.Query().Get("keyspace"); ks == "" {
			evicted = m.EvictIdleNow()
		} else if m.EvictKeyspace(ks) {
			evicted = 1
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"evicted": evicted,
			"status":  m.SnapshotStatus(),
		}); err != nil {
			logutil.BgLogger().Warn("failed to encode multi-keyspace evict response", zap.Error(err))
		}
	}
}
