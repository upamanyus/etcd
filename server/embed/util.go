// Copyright 2016 The etcd Authors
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

package embed

import (
	"path/filepath"

	"go.etcd.io/etcd/server/v3/storage/wal"
)

func isMemberInitialized(cfg *Config) bool {
	walDir := cfg.WalDir
	if walDir == "" {
		walDir = filepath.Join(cfg.Dir, "member", "wal")
	}
	if !wal.Exist(walDir) {
		return false
	}
	// A WAL that holds no saved state (a crash after wal.Create and before the first Save
	// completed) is discarded at bootstrap, which then bootstraps the member as new, from the
	// initial cluster configuration: load it. When the WAL cannot be read, bootstrap keeps it,
	// so the member is initialized. Residual case: when this read fails and bootstrap's own read
	// then succeeds, bootstrap discards the WAL without the initial cluster configuration loaded
	// and that one start fails ("couldn't find local name ... in the initial cluster
	// configuration"); the WAL is gone by then, so the next start loads it and succeeds.
	unsaved, err := wal.Unsaved(cfg.GetLogger(), walDir)
	return err != nil || !unsaved
}
