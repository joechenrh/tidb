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

package driver

import (
	"context"
	"github.com/pingcap/kvproto/pkg/pdpb"
	tikvcfg "github.com/tikv/client-go/v2/config"
	"google.golang.org/grpc"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
	"google.golang.org/grpc/metadata"
)

type fakeSharedRPCClient struct {
	closed     atomic.Bool
	lastCtx    context.Context
	lastReq    *tikvrpc.Request
	listener   tikv.ClientEventListener
	sendCalled atomic.Int32
}

func (f *fakeSharedRPCClient) Close() error {
	f.closed.Store(true)
	return nil
}

func (f *fakeSharedRPCClient) CloseAddr(string) error {
	return nil
}

func (f *fakeSharedRPCClient) SendRequest(
	ctx context.Context,
	_ string,
	req *tikvrpc.Request,
	_ time.Duration,
) (*tikvrpc.Response, error) {
	f.sendCalled.Add(1)
	f.lastCtx = ctx
	f.lastReq = req
	return &tikvrpc.Response{
		Resp: &kvrpcpb.GetResponse{Value: []byte("ok")},
	}, nil
}

func (f *fakeSharedRPCClient) SendRequestAsync(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	cb async.Callback[*tikvrpc.Response],
) {
	resp, err := f.SendRequest(ctx, addr, req, time.Second)
	cb.Invoke(resp, err)
}

func (f *fakeSharedRPCClient) SetEventListener(l tikv.ClientEventListener) {
	f.listener = l
}

type transportPDServer struct {
	pdpb.UnimplementedPDServer
	keyspacepb.UnimplementedKeyspaceServer
	addr         string
	alphaStarted chan struct{}
	releaseAlpha chan struct{}
	alphaLoads   atomic.Int32
}

func (s *transportPDServer) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	leader := &pdpb.Member{MemberId: 1, ClientUrls: []string{s.addr}}
	return &pdpb.GetMembersResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, Members: []*pdpb.Member{leader}, Leader: leader}, nil
}

func (s *transportPDServer) LoadKeyspace(_ context.Context, req *keyspacepb.LoadKeyspaceRequest) (*keyspacepb.LoadKeyspaceResponse, error) {
	if req.Name == "ks_alpha" && s.alphaLoads.Add(1) == 1 {
		close(s.alphaStarted)
		<-s.releaseAlpha
	}
	id := uint32(101)
	if req.Name == "ks_beta" {
		id = 202
	}
	return &keyspacepb.LoadKeyspaceResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, Keyspace: &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}, Name: req.Name, State: keyspacepb.KeyspaceState_ENABLED,
	}}, nil
}

func (*transportPDServer) GetGCState(_ context.Context, req *pdpb.GetGCStateRequest) (*pdpb.GetGCStateResponse, error) {
	return &pdpb.GetGCStateResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, GcState: &pdpb.GCState{KeyspaceScope: req.KeyspaceScope}}, nil
}

func (*transportPDServer) Tso(stream pdpb.PD_TsoServer) error {
	var logical int64
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		logical += int64(req.Count)
		if err := stream.Send(&pdpb.TsoResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, Count: req.Count, Timestamp: &pdpb.Timestamp{Physical: time.Now().UnixMilli(), Logical: logical}}); err != nil {
			return err
		}
	}
}

func TestClusterTransport(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	addr := "http://" + listener.Addr().String()
	pd := &transportPDServer{addr: addr, alphaStarted: make(chan struct{}), releaseAlpha: make(chan struct{})}
	pdpb.RegisterPDServer(server, pd)
	keyspacepb.RegisterKeyspaceServer(server, pd)
	go server.Serve(listener)
	defer server.Stop()
	tr, err := NewClusterTransport([]string{addr}, tikvcfg.Security{})
	require.NoError(t, err)
	defer tr.Close()
	_, err = tr.OpenKeyspaceStore("")
	require.ErrorContains(t, err, "keyspace name")
	type result struct {
		store *tikvStore
		err   error
	}
	open := func(name string) <-chan result {
		ch := make(chan result, 1)
		go func() {
			store, err := tr.OpenKeyspaceStore(name)
			st, _ := store.(*tikvStore)
			ch <- result{st, err}
		}()
		return ch
	}
	first := open("ks_alpha")
	select {
	case <-pd.alphaStarted:
	case <-time.After(5 * time.Second):
		close(pd.releaseAlpha)
		t.Fatal("alpha did not reach PD")
	}
	second := open("ks_alpha")
	other := open("ks_beta")
	var b result
	select {
	case b = <-other:
		close(pd.releaseAlpha)
	case <-time.After(2 * time.Second):
		close(pd.releaseAlpha)
		t.Error("beta blocked behind alpha")
		b = <-other
	}
	a, again := <-first, <-second
	require.NoError(t, a.err)
	require.NoError(t, again.err)
	require.NoError(t, b.err)
	require.Same(t, a.store, again.store)
	require.EqualValues(t, 1, pd.alphaLoads.Load())
	alpha, beta := a.store, b.store
	for _, cached := range ListCachedStores() {
		require.NotSame(t, alpha, cached)
		require.NotSame(t, beta, cached)
	}
	require.NotEqual(t, alpha.GetCodec().GetKeyspaceID(), beta.GetCodec().GetKeyspaceID())
	require.False(t, alpha.enableGC)
	require.NoError(t, alpha.Close())
	_, err = beta.CurrentVersion("global")
	require.NoError(t, err)
	reopened, err := tr.OpenKeyspaceStore("ks_alpha")
	require.NoError(t, err)
	require.NotSame(t, alpha, reopened)
	require.NoError(t, reopened.Close())
	require.NoError(t, beta.Close())
	tr.Close()
	_, err = tr.OpenKeyspaceStore("ks_alpha")
	require.ErrorContains(t, err, "closed")
}

func TestSharedTransportKeyspaceCodecClient(t *testing.T) {
	shared := &fakeSharedRPCClient{}

	codec1, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 101},
		Name:     "ks_101",
	})
	require.NoError(t, err)
	codec2, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 202},
		Name:     "ks_202",
	})
	require.NoError(t, err)

	cli1 := newKeyspaceRPCClient(shared, codec1)
	cli2 := newKeyspaceRPCClient(shared, codec2)

	// Send request on ks_101 and verify keyspace metadata + API v2 prefix encoding.
	rawKey := []byte("hello")
	req1 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: rawKey})
	resp, err := cli1.SendRequest(context.Background(), "127.0.0.1:20160", req1, time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), resp.Resp.(*kvrpcpb.GetResponse).Value)

	md, ok := metadata.FromOutgoingContext(shared.lastCtx)
	require.True(t, ok)
	require.Equal(t, []string{"101"}, md.Get(keyspaceIDMetadataKey))
	require.Equal(t, codec1.EncodeKey(rawKey), shared.lastReq.Get().Key)

	// Send request on ks_202 and verify different keyspace prefix & metadata on same shared client.
	req2 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: rawKey})
	_, err = cli2.SendRequest(context.Background(), "127.0.0.1:20160", req2, time.Second)
	require.NoError(t, err)
	md, ok = metadata.FromOutgoingContext(shared.lastCtx)
	require.True(t, ok)
	require.Equal(t, []string{"202"}, md.Get(keyspaceIDMetadataKey))
	require.Equal(t, codec2.EncodeKey(rawKey), shared.lastReq.Get().Key)
	require.NotEqual(t, codec1.EncodeKey(rawKey), codec2.EncodeKey(rawKey))

	// Closing per-keyspace clients leaves the shared RPC client open until transport close.
	require.NoError(t, cli1.Close())
	require.False(t, shared.closed.Load())
	require.NoError(t, cli2.Close())
	require.False(t, shared.closed.Load())
}
