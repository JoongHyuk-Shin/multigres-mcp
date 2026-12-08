package db

import (
	"crypto/tls"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestURLCannotChangeTheProtocol(t *testing.T) {
	url := "postgres://u:p@gateway:15432/db?default_query_exec_mode=simple_protocol"
	for _, readOnly := range []bool{true, false} {
		cfg, err := connConfig(url, readOnly, nil)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.DefaultQueryExecMode != pgx.QueryExecModeExec {
			t.Errorf("read only %t: the protocol is %v", readOnly, cfg.DefaultQueryExecMode)
		}
	}
}

func TestURLCannotChangeTheSettingsTheServerConnectsWith(t *testing.T) {
	ours := map[string]string{"client_encoding": "UTF8", "standard_conforming_strings": "on", "application_name": ApplicationName}
	for _, c := range []struct{ query, readOnlyName, options string }{
		{"client_encoding=SJIS&standard_conforming_strings=off&application_name=other&default_transaction_read_only=off&options=-c%20default_transaction_read_only%3Doff", "default_transaction_read_only", "-c default_transaction_read_only=off"},
		{"Client_Encoding=SJIS&STANDARD_CONFORMING_STRINGS=off&Application_Name=other&Default_Transaction_Read_Only=off&options=-c%20Default_Transaction_Read_Only%3Doff", "Default_Transaction_Read_Only", "-c Default_Transaction_Read_Only=off"},
	} {
		d, err := Open(Options{URL: "postgres://u:p@gateway:15432/db?" + c.query, Writable: true})
		if err != nil {
			t.Fatal(err)
		}
		for pool, cfg := range map[string]*pgxpool.Config{"read": d.read.Config(), "write": d.write.Config(), "cancel": d.canceler.pool.Config()} {
			params := cfg.ConnConfig.RuntimeParams
			for key, value := range params {
				for name, want := range ours {
					if strings.EqualFold(key, name) && (key != name || value != want) {
						t.Errorf("%s, %s pool: the connection sends %s=%s", c.query, pool, key, value)
					}
				}
			}
			for name, want := range ours {
				if got := params[name]; got != want {
					t.Errorf("%s, %s pool: %s is %q, want %q", c.query, pool, name, got, want)
				}
			}
			if pool == "write" {
				if got := params[c.readOnlyName]; got != "off" {
					t.Errorf("%s, write pool: %s is %q, want the URL's off, since the server does not set it for writes", c.query, c.readOnlyName, got)
				}
				continue
			}
			for key, value := range params {
				if strings.EqualFold(key, "default_transaction_read_only") {
					t.Errorf("%s, %s pool: the connection sends %s=%s next to its own -c default_transaction_read_only=on", c.query, pool, key, value)
				}
			}
			if want := c.options + " " + readOnlyOption; params["options"] != want {
				t.Errorf("%s, %s pool: options is %q, want the URL's options followed by ours, %q", c.query, pool, params["options"], want)
			}
		}
		d.Close()
	}
}

func TestRetargetMovesEveryAttemptToTheNode(t *testing.T) {
	attempts := map[string]int{"prefer": 2, "allow": 2, "disable": 1, "require": 1, "verify-full": 1}
	for mode, want := range attempts {
		cfg, err := connConfig("postgres://u:p@gateway:15432/db?sslmode="+mode, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		retarget(cfg, "node-a", 25432)
		targets := []struct {
			host string
			port uint16
			tls  *tls.Config
		}{{cfg.Host, cfg.Port, cfg.TLSConfig}}
		for _, fallback := range cfg.Fallbacks {
			targets = append(targets, struct {
				host string
				port uint16
				tls  *tls.Config
			}{fallback.Host, fallback.Port, fallback.TLSConfig})
		}
		if len(targets) != want {
			t.Fatalf("%s: %d attempts, want %d", mode, len(targets), want)
		}
		for _, target := range targets {
			if target.host != "node-a" || target.port != 25432 {
				t.Fatalf("%s: an attempt goes to %s:%d", mode, target.host, target.port)
			}
			if target.tls != nil && target.tls.ServerName != "node-a" {
				t.Fatalf("%s: TLS checks the name %q", mode, target.tls.ServerName)
			}
		}
	}
}

func TestAServerEncodingOtherThanUTF8LeavesLongOrNonASCIINamesUnchecked(t *testing.T) {
	cut := "a" + strings.Repeat("가", 20)
	sixty, fiftyNine := strings.Repeat("a", 60), strings.Repeat("b", 59)
	got := namesReadByEncoding([]string{cut, "é", sixty, fiftyNine, "relname"}, "EUC_KR")
	want := []string{strconv.Quote(cut), strconv.Quote("é"), strconv.Quote(sixty)}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
