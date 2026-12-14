package main

import (
	"crypto/rand"
	"crypto/tls"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	webParallel = 20
	webTimeout  = 12 * time.Second
	webSmall    = 10 << 10
	webMedium   = 100 << 10
	webLarge    = 1 << 20
)

// IDs encode the fixed workload. Cold requests cycle through the sizes, then
// one small reuse probe and a page of distinct medium resources share one H2 connection.
func webSize(id, cold int) int {
	if id < cold {
		return [...]int{webSmall, webMedium, webLarge}[id%3]
	}
	if id == cold {
		return webSmall
	}
	return webMedium
}

func (s *server) registerWeb() {
	var mu sync.Mutex
	var owner string
	used := make([]bool, s.p.HTTPSRequests+1+webParallel)
	// Different immutable windows avoid generating or compressing data on the measured path.
	data := make([]byte, webLarge+len(used)-1)
	rand.Read(data)
	s.mux.HandleFunc("GET /web/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.ContentLength != 0 || r.ProtoMajor != 2 || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.TLS.NegotiatedProtocol != "h2" {
			http.Error(w, "expected TLS 1.3 HTTP/2 GET", http.StatusBadRequest)
			return
		}
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil || id < 0 || id >= len(used) {
			http.NotFound(w, r)
			return
		}
		a := s.current()
		if a == nil {
			http.Error(w, "inactive session", http.StatusForbidden)
			return
		}
		mu.Lock()
		if owner != a.token {
			owner = a.token
			clear(used)
		}
		repeated := used[id]
		used[id] = true
		mu.Unlock()
		if repeated {
			http.Error(w, "resource already requested", http.StatusConflict)
			return
		}
		n := webSize(id, s.p.HTTPSRequests)
		if !a.take(int64(n)) {
			http.Error(w, "payload limit", http.StatusTooManyRequests)
			return
		}
		http.NewResponseController(w).SetWriteDeadline(time.Now().Add(webTimeout))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "no-store, no-transform")
		w.Header().Set("Content-Length", strconv.Itoa(n))
		body := data[id : id+n]
		for len(body) > 0 && r.Context().Err() == nil {
			written, err := w.Write(body[:min(len(body), 32<<10)])
			if err != nil {
				return
			}
			body = body[written:]
		}
	})
}
