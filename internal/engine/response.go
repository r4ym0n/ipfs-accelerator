package engine

import "net/http"

// Bytes accepted by net/http, not proof of receipt at the far end.
type responseStats struct {
	http.ResponseWriter
	status int
	sent   int
	failed bool
}

func (s *responseStats) WriteHeader(code int) {
	if s.status != 0 {
		return
	}
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}
func (s *responseStats) Write(data []byte) (int, error) {
	if s.status == 0 {
		s.WriteHeader(http.StatusOK)
	}
	n, err := s.ResponseWriter.Write(data)
	s.sent += n
	if err != nil || n != len(data) {
		s.failed = true
	}
	return n, err
}
func (s *responseStats) Unwrap() http.ResponseWriter { return s.ResponseWriter }
