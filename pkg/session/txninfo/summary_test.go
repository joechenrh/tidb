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

package txninfo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestTrxHistoryRecorderKeyspaceIsolation(t *testing.T) {
	recorder := newTrxHistoryRecorder(4)
	recorder.SetMinDuration(0)

	startTS := oracle.GoTimeToTS(time.Now().Add(-2 * time.Second))
	digests := []string{"d1", "d2"}

	// Identical SQL digest sequences in ks_a and ks_b must be retained separately
	// and never collide in the LRU map.
	recorder.OnTrxEnd(&TxnInfo{
		StartTS:       startTS,
		KeyspaceName:  "ks_a",
		AllSQLDigests: digests,
	})
	recorder.OnTrxEnd(&TxnInfo{
		StartTS:       startTS,
		KeyspaceName:  "ks_b",
		AllSQLDigests: digests,
	})
	recorder.OnTrxEnd(&TxnInfo{
		StartTS:       startTS,
		KeyspaceName:  "ks_a",
		AllSQLDigests: []string{"d3"},
	})

	require.Len(t, recorder.DumpTrxSummary(), 3)
	require.Len(t, recorder.DumpTrxSummaryForKeyspace("ks_a"), 2)
	require.Len(t, recorder.DumpTrxSummaryForKeyspace("ks_b"), 1)
	require.Empty(t, recorder.DumpTrxSummaryForKeyspace("ks_c"))

	// Resize to 1 keeps only the most recently recorded entry ("ks_a", ["d3"]).
	recorder.ResizeSummaries(1)
	require.Len(t, recorder.DumpTrxSummaryForKeyspace("ks_a"), 1)
	require.Empty(t, recorder.DumpTrxSummaryForKeyspace("ks_b"))

	recorder.Clean()
	require.Empty(t, recorder.DumpTrxSummary())
	require.Empty(t, recorder.DumpTrxSummaryForKeyspace("ks_a"))
}
