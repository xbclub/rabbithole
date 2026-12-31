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
		out, err := runCLI(t, cliArgs(got, "tunnels", "create", "--name", "t-quick", "--entry", "c1", "--exit", "c2", "--exit-port", "31000", "--exit-connect-ip", "203.0.113.10:28888")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if got.Method != http.MethodPost || got.Path != "/api/direct-tunnels" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}
		if !strings.Contains(got.Body, `"client_id":"c2"`) || !strings.Contains(got.Body, `"listen_port":31000`) || !strings.Contains(got.Body, `"connect_ip":"203.0.113.10:28888"`) {
			t.Errorf("unexpected body: %s", got.Body)
		}
		if !strings.Contains(out, "t-quick") {
			t.Errorf("unexpected out: %s", out)
		}
	})

	t.Run("create_multi_entry_flags_and_dedup", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":5,"name":"t-multi","protocol":"tls","runtime_status":"pending"}`)))
		})
		_, err := runCLI(t, cliArgs(got, "tunnels", "create", "--name", "t-multi", "--entry", "c1, c2", "--entry", "c2", "--entry", "c3", "--exit", "c9")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		wantPrefix := `"nodes":[{"client_id":"c1","role":"entry","hop_index":0},{"client_id":"c2","role":"entry","hop_index":0},{"client_id":"c3","role":"entry","hop_index":0},{"client_id":"c9","role":"exit","hop_index":1`
		if !strings.Contains(got.Body, wantPrefix) {
			t.Errorf("expected deduplicated multi-entry nodes in order, got: %s", got.Body)
		}
	})

	t.Run("get_shows_connect_ip_mode_and_shared_columns", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":2,"name":"t-quick","protocol":"tls","enabled":true,"runtime_status":"running","nodes":[{"id":11,"client_name":"node-a","role":"entry","hop_index":0,"listen_port":0,"shared_relay_port":17200,"effective_relay_port":17200,"connect_ip":"","connect_mode":"forward","resolved_connect_mode":"forward","use_shared_relay":false,"reverse_use_shared_relay":true,"client_online":true},{"id":12,"client_name":"node-mid","role":"middle","hop_index":1,"listen_port":21000,"shared_relay_port":17200,"effective_relay_port":21000,"connect_ip":"","connect_mode":"forward","resolved_connect_mode":"forward","use_shared_relay":false,"reverse_use_shared_relay":true,"client_online":true},{"id":13,"client_name":"node-b","role":"exit","hop_index":2,"listen_port":0,"shared_relay_port":0,"effective_relay_port":0,"connect_ip":"203.0.113.10:28888","connect_mode":"auto","resolved_connect_mode":"reverse","use_shared_relay":false,"reverse_use_shared_relay":false,"client_online":true}]}`)))
		})
		out, err := runCLI(t, cliArgs(got, "tunnels", "get", "2")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if got.Method != http.MethodGet || got.Path != "/api/direct-tunnels/2" {
			t.Errorf("got %s %s", got.Method, got.Path)
		}
		for _, want := range []string{"mode", "shared", "connect_ip", "reverse", "yes(:17200)", "203.0.113.10:28888"} {
			if !strings.Contains(out, want) {
				t.Errorf("missing %q in:\n%s", want, out)
			}
		}
		if strings.Contains(out, "yes(:21000)") {
			t.Errorf("asymmetric middle must not display dedicated port 21000 as shared relay:\n%s", out)
		}
	})

	t.Run("create_reverse_with_entry_port_and_multi_entry_guard", func(t *testing.T) {
		got := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":6,"name":"t-rev","protocol":"tls","runtime_status":"pending"}`)))
		})
		_, err := runCLI(t, cliArgs(got, "tunnels", "create",
			"--name", "t-rev", "--entry", "c1", "--entry-port", "27000", "--entry-connect-ip", "203.0.113.1:27000",
			"--exit", "c2", "--connect-mode", "reverse")...)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		for _, want := range []string{`"listen_port":27000`, `"connect_ip":"203.0.113.1:27000"`, `"connect_mode":"reverse"`} {
			if !strings.Contains(got.Body, want) {
				t.Errorf("missing %q in body: %s", want, got.Body)
			}
		}

		gotErr := captureServer(t, func(w http.ResponseWriter) {
			t.Error("multi-entry with --entry-port must fail locally")
		})
		_, err = runCLI(t, cliArgs(gotErr, "tunnels", "create",
			"--name", "t-bad", "--entry", "c1", "--entry", "c2", "--entry-port", "27000",
			"--exit", "c3", "--connect-mode", "reverse")...)
		if err == nil {
			t.Fatalf("expected error when combining multiple --entry with --entry-port")
		}
		if gotErr.Method != "" {
			t.Errorf("unexpected HTTP request sent: %s %s", gotErr.Method, gotErr.Path)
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
