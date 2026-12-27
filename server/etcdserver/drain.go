// Copyright 2026 The etcd Authors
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

package etcdserver

import (
	"context"

	"go.etcd.io/etcd/server/v3/etcdserver/errors"
)

// attach makes stopping the server wait for a matching s.wg.Done before it
// closes the store and the backend. It returns false if the server is stopping.
func (s *EtcdServer) attach() bool {
	s.wgMu.RLock() // this blocks with ongoing close(s.stopping)
	defer s.wgMu.RUnlock()
	select {
	case <-s.stopping:
		return false
	default:
	}
	// now safe to add since waitgroup wait has not started yet
	s.wg.Add(1)
	return true
}

// Attach makes stopping the server wait until detach is called before it closes
// the store and the backend, and cancels the returned context then. It fails if
// the server is stopping. It is for HTTP handlers, around their reads: a gRPC
// server is registered as a whole, with StopServing. Start must have been called.
func (s *EtcdServer) Attach(ctx context.Context) (_ context.Context, detach func(), err error) {
	if !s.attach() {
		return nil, nil, errors.ErrStopped
	}
	ctx, cancel := context.WithCancel(ctx)
	unlink := context.AfterFunc(s.ctx, cancel)
	return ctx, func() {
		unlink()
		cancel()
		s.wg.Done()
	}, nil
}

// StopServing registers f, which stops a front end that serves requests from s
// and returns once none of its request handlers runs. The server calls f when
// it stops, before it closes the store and the backend. If it is stopping
// already, StopServing calls f itself.
func (s *EtcdServer) StopServing(f func()) {
	if !s.attach() {
		f()
		return
	}
	go func() {
		defer s.wg.Done()
		<-s.stopping
		f()
	}()
}
