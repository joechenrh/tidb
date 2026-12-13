// Copyright 2021 PingCAP, Inc.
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

package keyspace

import (
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

func TestSetKeyspaceNameInConf(t *testing.T) {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = ""
	})

	keyspaceNameInCfg := "test_keyspace_cfg"

	// Set KeyspaceName in conf
	c1 := config.GetGlobalConfig()
	c1.KeyspaceName = keyspaceNameInCfg

	getKeyspaceName := GetKeyspaceNameBySettings()
	// Check the keyspaceName which get from GetKeyspaceNameBytesBySettings, equals keyspaceNameInCfg which is in conf.
	// The cfg.keyspaceName get higher weights than KEYSPACE_NAME in system env.
	require.Equal(t, keyspaceNameInCfg, getKeyspaceName)
	require.Equal(t, false, IsKeyspaceNameEmpty(getKeyspaceName))

	// Make sure genKeyspaceNameOnce is called only once in this test.
	keyspaceNameBytes = nil
	genKeyspaceNameOnce = sync.Once{}
	getKeyspaceNameByte := GetKeyspaceNameBytesBySettings()
	if kerneltype.IsNextGen() {
		require.Equal(t, []byte(keyspaceNameInCfg), getKeyspaceNameByte)
	} else {
		require.Nil(t, getKeyspaceNameByte)
	}
}

func TestNoKeyspaceNameSet(t *testing.T) {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = ""
	})

	getKeyspaceName := GetKeyspaceNameBySettings()
	require.Equal(t, "", getKeyspaceName)
	require.Equal(t, true, IsKeyspaceNameEmpty(getKeyspaceName))

	// Make sure genKeyspaceNameOnce is called only once in this test.
	keyspaceNameBytes = nil
	genKeyspaceNameOnce = sync.Once{}
	getKeyspaceNameByte := GetKeyspaceNameBytesBySettings()
	if kerneltype.IsNextGen() {
		require.Equal(t, []byte(""), getKeyspaceNameByte)
	} else {
		require.Nil(t, getKeyspaceNameByte)
	}
}

func TestUsernamePolicy(t *testing.T) {
	restoreConfig := config.RestoreFunc()
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		restoreConfig()
		if kerneltype.IsNextGen() {
			require.NoError(t, deploymode.Set(originalMode))
		}
	})

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "ks"
	})

	policy := GetUsernamePolicy()
	require.NoError(t, policy.ValidateUsername("user"))
	require.Empty(t, policy.GetUsernameVariants("user"))
	require.Empty(t, policy.GetOriginalUsername("ks.user"))

	if !kerneltype.IsNextGen() {
		return
	}

	require.NoError(t, deploymode.Set(deploymode.Starter))
	policy = GetUsernamePolicy()
	require.NoError(t, policy.ValidateUsername("ks.user"))
	require.True(t, policy.ValidateUsernameFormat("other.user"))
	require.False(t, policy.ValidateUsernameFormat("other.user.extra"))
	require.True(t, terror.ErrorEqual(policy.ValidateUsername("user"), exeerrors.ErrUserNameNeedPrefix))
	require.Equal(t, []string{"ks.user"}, policy.GetUsernameVariants("user"))
	require.Empty(t, policy.GetUsernameVariants("ks.user"))
	require.Equal(t, []string{"ks.other.user"}, policy.GetUsernameVariants("other.user"))
	require.Equal(t, []string{"ks.other.user.extra"}, policy.GetUsernameVariants("other.user.extra"))
	require.Equal(t, "user", policy.GetOriginalUsername("ks.user"))

	// Explicit keyspace policy must remain independent of global config.KeyspaceName.
	policyA := GetUsernamePolicyForKeyspace("ks_a")
	policyB := GetUsernamePolicyForKeyspace("ks_b")
	policyEmpty := GetUsernamePolicyForKeyspace("")
	require.NoError(t, policyA.ValidateUsername("ks_a.user"))
	require.True(t, terror.ErrorEqual(policyA.ValidateUsername("ks_b.user"), exeerrors.ErrUserNameNeedPrefix))
	require.NoError(t, policyB.ValidateUsername("ks_b.user"))
	require.True(t, terror.ErrorEqual(policyB.ValidateUsername("ks_a.user"), exeerrors.ErrUserNameNeedPrefix))
	require.Equal(t, []string{"ks_a.user"}, policyA.GetUsernameVariants("user"))
	require.Equal(t, []string{"ks_b.user"}, policyB.GetUsernameVariants("user"))
	require.Equal(t, "user", policyA.GetOriginalUsername("ks_a.user"))
	require.Equal(t, "", policyB.GetOriginalUsername("ks_a.user"))
	require.NoError(t, policyEmpty.ValidateUsername("user"))
	require.Empty(t, policyEmpty.GetUsernameVariants("user"))
}

func BenchmarkGetKeyspaceNameBytesBySettings(b *testing.B) {
	if !kerneltype.IsNextGen() {
		b.Skip("NextGen is not enabled, skipping benchmark")
		return
	}

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "benchmark_keyspace"
	})

	var result []byte
	keyspaceNameBytes = nil
	genKeyspaceNameOnce = sync.Once{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result = GetKeyspaceNameBytesBySettings()
	}
	_ = result
}
