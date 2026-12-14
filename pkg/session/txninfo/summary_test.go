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
	a := NewTrxHistoryRecorder(2, 0)
	b := NewTrxHistoryRecorder(1, 0)
	startTS := oracle.GoTimeToTS(time.Now().Add(-2 * time.Second))
	info := &TxnInfo{StartTS: startTS, AllSQLDigests: []string{"d1", "d2"}}
	a.OnTrxEnd(info)
	b.OnTrxEnd(info)
	a.OnTrxEnd(&TxnInfo{StartTS: startTS, AllSQLDigests: []string{"d3"}})
	require.Len(t, a.DumpTrxSummary(), 2)
	a.ResizeSummaries(1)
	require.Equal(t, `["d3"]`, a.DumpTrxSummary()[0][1].GetString())
	a.Clean()
	require.Empty(t, a.DumpTrxSummary())
	require.Equal(t, `["d1","d2"]`, b.DumpTrxSummary()[0][1].GetString())
}
