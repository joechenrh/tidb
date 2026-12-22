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

// Package multiks manages the lifecycle of co-hosted keyspace runtimes inside a
// single Starter-only (deploy-mode = "starter") multi-keyspace TiDB server process.
//
// Each keyspace runtime is lazily hydrated on first client connection using a
// MultiKS Domain backed by a shared PD/TiKV/etcd transport, reference-counted while
// client sessions are active, and automatically evicted after its idle TTL or
// when the configured active-keyspace LRU capacity is reached.
package multiks
