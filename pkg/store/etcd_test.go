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

package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type spyEtcdWatcher struct {
	clientv3.Watcher
	closed  int
	lastCtx context.Context
}

func (s *spyEtcdWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	s.lastCtx = ctx
	ch := make(chan clientv3.WatchResponse)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}

func (s *spyEtcdWatcher) Close() error {
	s.closed++
	return nil
}

type spyEtcdLease struct {
	clientv3.Lease
	closed int
}

func (s *spyEtcdLease) Close() error {
	s.closed++
	return nil
}

func TestBorrowedEtcdViewDoesNotCloseBase(t *testing.T) {
	w := &spyEtcdWatcher{}
	l := &spyEtcdLease{}
	base := clientv3.NewCtxClient(context.Background())
	base.Watcher = w
	base.Lease = l

	view1 := newBorrowedEtcdView(base, "/keyspaces/tidb/1")
	view2 := newBorrowedEtcdView(base, "")

	// A Watch started with context.Background() on view1 must be canceled when view1 closes.
	_ = view1.Watch(context.Background(), "/tidb/ddl/sysvar")
	require.NotNil(t, w.lastCtx)
	require.NoError(t, w.lastCtx.Err())

	// NewCtxClient.Close cancels its child context and returns c.ctx.Err() when conn == nil.
	require.ErrorIs(t, view1.Close(), context.Canceled)
	require.ErrorIs(t, view1.Ctx().Err(), context.Canceled)
	<-w.lastCtx.Done()
	require.ErrorIs(t, w.lastCtx.Err(), context.Canceled)
	// Base client and sibling view remain open and underlying watcher/lease are not closed.
	require.NoError(t, base.Ctx().Err())
	require.NoError(t, view2.Ctx().Err())
	require.Equal(t, 0, w.closed)
	require.Equal(t, 0, l.closed)

	require.ErrorIs(t, view2.Close(), context.Canceled)
	require.Equal(t, 0, w.closed)
	require.Equal(t, 0, l.closed)
	_ = base.Close()
}
