// Package healthcheck implements the `-healthcheck` flag of the app and
// store binaries, used as the Docker healthcheck command.
package healthcheck

import (
	"net/http"
	"strings"
	"time"
)

// Probe GETs http://127.0.0.1<port>/healthz for a listen address such as
// ":9001" and returns a process exit code: 0 if it answered 200, else 1.
func Probe(listen string) int {
	addr := listen
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://" + addr + "/healthz")
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
