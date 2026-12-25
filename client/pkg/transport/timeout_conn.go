// Copyright 2015 The etcd Authors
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

package transport

import (
	"net"
	"sync"
	"time"
)

// timeoutConn applies a timeout to every Read and Write. Like on a net.Conn
// whose deadline has passed, a Read that failed keeps failing until a new
// deadline is set: a reader may drop the error of a Read (bufio.Reader.ReadLine
// does after part of a line) and rely on the next Read to report it again.
type timeoutConn struct {
	net.Conn
	writeTimeout time.Duration
	readTimeout  time.Duration

	mu      sync.Mutex
	readErr error // of the last Read; cleared by SetReadDeadline and SetDeadline
}

func (c *timeoutConn) Write(b []byte) (n int, err error) {
	if c.writeTimeout > 0 {
		if err := c.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return 0, err
		}
	}
	return c.Conn.Write(b)
}

func (c *timeoutConn) Read(b []byte) (n int, err error) {
	if c.readTimeout <= 0 {
		return c.Conn.Read(b)
	}
	if err := c.startRead(); err != nil {
		return 0, err
	}
	n, err = c.Conn.Read(b)
	if err != nil {
		c.mu.Lock()
		c.readErr = err
		c.mu.Unlock()
	}
	return n, err
}

func (c *timeoutConn) startRead() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readErr != nil {
		return c.readErr
	}
	return c.Conn.SetReadDeadline(time.Now().Add(c.readTimeout))
}

func (c *timeoutConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readErr = nil
	return c.Conn.SetReadDeadline(t)
}

func (c *timeoutConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readErr = nil
	return c.Conn.SetDeadline(t)
}
