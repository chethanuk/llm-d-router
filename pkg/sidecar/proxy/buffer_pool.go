/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package proxy

import "sync"

// proxyBufferSize matches the default copy buffer of httputil.ReverseProxy.
const proxyBufferSize = 32 * 1024

type proxyBufferPool struct {
	pool sync.Pool
}

// sharedProxyBufferPool outlives the proxies, one of which is built per target.
var sharedProxyBufferPool = &proxyBufferPool{}

func (p *proxyBufferPool) Get() []byte {
	if buf, ok := p.pool.Get().(*[]byte); ok {
		return *buf
	}
	return make([]byte, proxyBufferSize)
}

func (p *proxyBufferPool) Put(buf []byte) {
	p.pool.Put(&buf)
}
