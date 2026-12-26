package cli

import (
	"net/http"
	"strings"
	"testing"
)

func TestContract_forwards_and_client_network_flags(t *testing.T) {
	t.Run("forwards_create_and_reallocate_and_reset", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":9,"name":"web","listen_port":20001,"port_auto":true}`)))
		})
		out, err := runCLI(t, cliArgs(got, "forwards", "create", "--tunnel", "1", "--name", "web", "--target", "93.184.216.34:443")...)
		if err != nil {
			t.Fatalf("create err=%v", err)
		}
		if got.Method != http.MethodPost || got.Path != "/api/direct-forwards" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}
		if !strings.Contains(got.Body, `"tunnel_id":1`) || !strings.Contains(out, "20001") {
			t.Errorf("body=%s out=%s", got.Body, out)
		}

		got2 := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":9,"listen_port":20002}`)))
		})
		out2, err := runCLI(t, cliArgs(got2, "forwards", "reallocate-port", "9", "--mode", "random")...)
		if err != nil {
			t.Fatalf("realloc err=%v", err)
		}
		if got2.Method != http.MethodPost || got2.Path != "/api/direct-forwards/9/reallocate-port" {
			t.Errorf("got %s %s", got2.Method, got2.Path)
		}
		if !strings.Contains(got2.Body, `"mode":"random"`) || !strings.Contains(out2, "20002") {
			t.Errorf("body=%s out=%s", got2.Body, out2)
		}

		got3 := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"reset":true}`)))
		})
		if _, err := runCLI(t, cliArgs(got3, "forwards", "reset-traffic", "9")...); err != nil {
			t.Fatalf("reset err=%v", err)
		}
		if got3.Method != http.MethodPost || got3.Path != "/api/direct-forwards/9/reset-traffic" {
			t.Errorf("got %s %s", got3.Method, got3.Path)
		}
	})

	t.Run("clients_update_network_flags", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"updated":true}`)))
		})
		_, err := runCLI(t, cliArgs(got, "clients", "update", "c-1",
			"--public-ipv4", "203.0.113.10",
			"--port-range", "20000-20100",
			"--port-alloc-mode", "random",
			"--allow-private-egress")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		for _, want := range []string{`"public_ipv4":"203.0.113.10"`, `"port_range":"20000-20100"`, `"port_alloc_mode":"random"`, `"allow_private_egress":true`} {
			if !strings.Contains(got.Body, want) {
				t.Errorf("missing %s in body=%s", want, got.Body)
			}
		}
	})
}
