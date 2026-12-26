package cli

import (
	"net/http"
	"strings"
	"testing"
)

func TestContract_tunnels_list_create_rotate_diagnose(t *testing.T) {
	t.Run("list", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`[{"id":1,"name":"dt-1","enabled":true,"protocol":"tls","runtime_status":"running","forward_count":2,"nodes":[{"role":"entry"},{"role":"exit"}]}]`)))
		})
		out, err := runCLI(t, cliArgs(got, "tunnels", "list")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if got.Method != http.MethodGet || got.Path != "/api/direct-tunnels" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}
		for _, want := range []string{"dt-1", "tls", "running"} {
			if !strings.Contains(out, want) {
				t.Errorf("missing %q in:\n%s", want, out)
			}
		}
	})

	t.Run("create_shorthand", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":2,"name":"t-quick","protocol":"tls","runtime_status":"pending"}`)))
		})
		out, err := runCLI(t, cliArgs(got, "tunnels", "create", "--name", "t-quick", "--entry", "c1", "--exit", "c2", "--exit-port", "31000")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if got.Method != http.MethodPost || got.Path != "/api/direct-tunnels" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}
		if !strings.Contains(got.Body, `"client_id":"c2"`) || !strings.Contains(got.Body, `"listen_port":31000`) {
			t.Errorf("unexpected body: %s", got.Body)
		}
		if !strings.Contains(out, "t-quick") {
			t.Errorf("unexpected out: %s", out)
		}
	})

	t.Run("rotate_and_diagnose", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"rotated":true}`)))
		})
		if _, err := runCLI(t, cliArgs(got, "tunnels", "rotate-secrets", "3")...); err != nil {
			t.Fatalf("rotate err=%v", err)
		}
		if got.Method != http.MethodPost || got.Path != "/api/direct-tunnels/3/rotate-secrets" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}

		got2 := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"tunnel_id":3,"request_id":1,"nodes":[{"client_name":"c1","role":"entry","status":"ok","message":"ok"}]}`)))
		})
		out, err := runCLI(t, cliArgs(got2, "tunnels", "diagnose", "3", "--target", "example.com:443")...)
		if err != nil {
			t.Fatalf("diagnose err=%v", err)
		}
		if got2.Method != http.MethodPost || got2.Path != "/api/direct-tunnels/3/diagnose" {
			t.Errorf("got %s %s", got2.Method, got2.Path)
		}
		if !strings.Contains(got2.Body, `"target_addr":"example.com:443"`) || !strings.Contains(out, "entry") {
			t.Errorf("body=%s out=%s", got2.Body, out)
		}
	})
}
