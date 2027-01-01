package cli

import (
	"net/http"
	"os"
	"path/filepath"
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

		got4 := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"tunnel_id":1,"forward_id":9,"forward_name":"web","listen_port":20001,"request_id":1,"nodes":[{"client_name":"c1","role":"entry","status":"ok","message":"探测正常","results":[{"node_id":2,"addr":"1.2.3.4:31000","ok":true,"rtt_ms":8}]},{"client_name":"c2","role":"exit","status":"ok","message":"探测正常","results":[{"node_id":2,"addr":"93.184.216.34:443","ok":true,"rtt_ms":14}]}]}`)))
		})
		out4, err := runCLI(t, cliArgs(got4, "forwards", "diagnose", "9")...)
		if err != nil {
			t.Fatalf("diagnose err=%v", err)
		}
		if got4.Method != http.MethodPost || got4.Path != "/api/direct-forwards/9/diagnose" {
			t.Errorf("got %s %s", got4.Method, got4.Path)
		}
		for _, want := range []string{"1.2.3.4:31000", "8ms", "93.184.216.34:443", "14ms"} {
			if !strings.Contains(out4, want) {
				t.Errorf("missing %q in:\n%s", want, out4)
			}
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

	t.Run("forwards_preferred_exits_create_list_and_update", func(t *testing.T) {
		gotCreate := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":12,"name":"us-home","listen_port":20010,"port_auto":false}`)))
		})
		_, err := runCLI(t, cliArgs(gotCreate, "forwards", "create",
			"--tunnel", "2", "--name", "us-home", "--target", "203.0.113.10:443",
			"--preferred-exits", " ex-bgw , ex-hk , ex-bgw ")...)
		if err != nil {
			t.Fatalf("create err=%v", err)
		}
		if !strings.Contains(gotCreate.Body, `"preferred_exit_client_ids":["ex-bgw","ex-hk"]`) {
			t.Errorf("expected normalized preferred_exit_client_ids, got body=%s", gotCreate.Body)
		}

		gotList := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`[{"id":12,"tunnel_id":2,"name":"us-home","protocol":"tcp+udp","listen_port":20010,"remote_addrs":["203.0.113.10:443"],"preferred_exit_client_ids":["ex-bgw","ex-hk"],"enabled":true,"runtime_status":"running","bytes_in":10,"bytes_out":20},{"id":13,"tunnel_id":2,"name":"plain","protocol":"tcp","listen_port":20011,"remote_addrs":["1.1.1.1:443"],"preferred_exit_client_ids":[],"enabled":true,"runtime_status":"running","bytes_in":0,"bytes_out":0}]`)))
		})
		listOut, err := runCLI(t, cliArgs(gotList, "forwards", "list", "--tunnel", "2")...)
		if err != nil {
			t.Fatalf("list err=%v", err)
		}
		for _, want := range []string{"preferred_exits", "ex-bgw,ex-hk", "plain"} {
			if !strings.Contains(listOut, want) {
				t.Errorf("missing %q in list output:\n%s", want, listOut)
			}
		}
		var plainLine string
		for _, line := range strings.Split(listOut, "\n") {
			if strings.Contains(line, "plain") {
				plainLine = line
				break
			}
		}
		plainCols := strings.Fields(plainLine)
		if len(plainCols) < 7 || plainCols[6] != "-" {
			t.Errorf("expected plain row preferred_exits column to be '-', got cols=%q line=%q", plainCols, plainLine)
		}

		specFile := filepath.Join(t.TempDir(), "fwd-update.json")
		specJSON := `{"tunnel_id":2,"name":"us-home","enabled":true,"protocol":"tcp+udp","listen_port":20010,"remote_addrs":["203.0.113.10:443"],"preferred_exit_client_ids":["ex-hk"]}`
		if err := os.WriteFile(specFile, []byte(specJSON), 0o600); err != nil {
			t.Fatalf("write spec file: %v", err)
		}
		gotUpd := captureServer(t, func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(envelopeOK(`{"id":12,"name":"us-home","listen_port":20010}`)))
		})
		if _, err := runCLI(t, cliArgs(gotUpd, "forwards", "update", "12", "-f", specFile)...); err != nil {
			t.Fatalf("update err=%v", err)
		}
		if gotUpd.Method != http.MethodPut || gotUpd.Path != "/api/direct-forwards/12" {
			t.Errorf("got %s %s", gotUpd.Method, gotUpd.Path)
		}
		if !strings.Contains(gotUpd.Body, `"preferred_exit_client_ids":["ex-hk"]`) {
			t.Errorf("expected preferred_exit_client_ids in update body=%s", gotUpd.Body)
		}
	})
}
