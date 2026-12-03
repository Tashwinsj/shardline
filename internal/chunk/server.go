package chunk

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// Server stores chunk bodies on a local directory.
type Server struct {
	dir string
	srv *http.Server
	ln  net.Listener
}

// New prepares a chunk server rooted at dir.
func New(dir string) *Server {
	return &Server{dir: dir}
}

// Dir is the on-disk root.
func (s *Server) Dir() string { return s.dir }

// Listen serves HTTP on addr (for example 127.0.0.1:0) and returns host:port.
func (s *Server) Listen(addr string) (string, error) {
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return "", err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/chunks/", s.handle)
	s.ln = ln
	s.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = s.srv.Serve(ln) }()
	deadline := time.Now().Add(2 * time.Second)
	var dialErr error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return ln.Addr().String(), nil
		}
		dialErr = err
		time.Sleep(10 * time.Millisecond)
	}
	_ = s.Close()
	if dialErr == nil {
		dialErr = fmt.Errorf("chunk server did not accept")
	}
	return "", dialErr
}

// Close stops the server.
func (s *Server) Close() error {
	if s.srv != nil {
		return s.srv.Close()
	}
	if s.ln != nil {
		return s.ln.Close()
	}
	return nil
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	id := path.Base(strings.TrimPrefix(r.URL.Path, "/chunks/"))
	if id == "." || id == "/" || id == "" || strings.Contains(id, "..") {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	fp := filepath.Join(s.dir, id)
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := os.WriteFile(fp, body, 0o644); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		body, err := os.ReadFile(fp)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
	default:
		http.Error(w, "method", http.StatusMethodNotAllowed)
	}
}
