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
	"net/http"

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

// StopServing registers f, which stops a front end that serves requests from s
// and returns once none of its request handlers runs. The server calls f when
// it stops, before it closes the store and the backend.
func (s *EtcdServer) StopServing(f func()) {
	s.GoAttach(func() {
		<-s.stopping
		f()
	})
}

// TrackHandler returns h as a handler whose requests the server waits for when
// it stops. It cancels their contexts, and refuses requests from then on. Do not
// use it for handlers that may block on the client.
func (s *EtcdServer) TrackHandler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.attach() {
			http.Error(w, errors.ErrStopped.Error(), http.StatusServiceUnavailable)
			return
		}
		defer s.wg.Done()
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(s.ctx, cancel)()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}
