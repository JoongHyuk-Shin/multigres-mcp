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
	for _, query := range []string{
		"client_encoding=SJIS&standard_conforming_strings=off&application_name=other",
		"Client_Encoding=SJIS&STANDARD_CONFORMING_STRINGS=off&Application_Name=other",
	} {
		d, err := Open(Options{URL: "postgres://u:p@gateway:15432/db?" + query, Writable: true})
		if err != nil {
			t.Fatal(err)
		}
		for pool, cfg := range map[string]*pgxpool.Config{"read": d.read.Config(), "write": d.write.Config(), "cancel": d.canceler.pool.Config()} {
			for key, value := range cfg.ConnConfig.RuntimeParams {
				for name, want := range ours {
					if strings.EqualFold(key, name) && (key != name || value != want) {
						t.Errorf("%s, %s pool: the connection sends %s=%s", query, pool, key, value)
					}
				}
			}
			for name, want := range ours {
				if got := cfg.ConnConfig.RuntimeParams[name]; got != want {
					t.Errorf("%s, %s pool: %s is %q, want %q", query, pool, name, got, want)
				}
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
