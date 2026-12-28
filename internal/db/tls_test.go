package db

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAServerIsSentNothingUntilItsCertificateNamesTheHostConnectedTo(t *testing.T) {
	ca := systemAuthority(t)
	for _, c := range []struct {
		name, gateway, node, query string
		certificateNames           []string
		want                       bool
	}{
		{"gateway by name, its certificate", "localhost", "", "sslmode=verify-ca", []string{"localhost"}, true},
		{"gateway by name, another's certificate", "localhost", "", "sslmode=verify-ca", []string{"other.test"}, false},
		{"gateway by address, its certificate", "127.0.0.1", "", "sslmode=verify-ca", []string{"127.0.0.1"}, true},
		{"gateway by address, another's certificate", "127.0.0.1", "", "sslmode=verify-ca", []string{"127.0.0.9"}, false},
		{"gateway without server names, another's certificate", "localhost", "", "sslmode=verify-ca&sslsni=0", []string{"other.test"}, false},
		{"gateway, another's certificate from the given root", "localhost", "", "sslmode=verify-ca&sslrootcert=" + ca.file, []string{"other.test"}, true},

		{"node by name, its certificate", "gateway.test", "localhost", "sslmode=verify-ca", []string{"localhost"}, true},
		{"node by name, the gateway's certificate", "gateway.test", "localhost", "sslmode=verify-ca", []string{"gateway.test"}, false},
		{"node by name, another's certificate", "gateway.test", "localhost", "sslmode=verify-ca", []string{"other.test"}, false},
		{"node by name behind a gateway address, its certificate", "192.0.2.1", "localhost", "sslmode=verify-ca", []string{"localhost"}, true},
		{"node by name behind a gateway address, the gateway's certificate", "192.0.2.1", "localhost", "sslmode=verify-ca", []string{"192.0.2.1"}, false},
		{"node without server names, its certificate", "gateway.test", "localhost", "sslmode=verify-ca&sslsni=0", []string{"localhost"}, true},
		{"node without server names, the gateway's certificate", "gateway.test", "localhost", "sslmode=verify-ca&sslsni=0", []string{"gateway.test"}, false},
		{"node by address, its certificate", "gateway.test", "127.0.0.1", "sslmode=verify-ca", []string{"127.0.0.1"}, true},
		{"node by address, the gateway's certificate", "gateway.test", "127.0.0.1", "sslmode=verify-ca", []string{"gateway.test"}, false},
		{"node by address behind a gateway address, its certificate", "192.0.2.1", "127.0.0.1", "sslmode=verify-ca", []string{"127.0.0.1"}, true},
		{"node by address behind a gateway address, the gateway's certificate", "192.0.2.1", "127.0.0.1", "sslmode=verify-ca", []string{"192.0.2.1"}, false},
		{"node, another's certificate from the given root", "gateway.test", "localhost", "sslmode=verify-ca&sslrootcert=" + ca.file, []string{"other.test"}, true},
		{"node, full verification, its certificate", "gateway.test", "localhost", "sslmode=verify-full", []string{"localhost"}, true},
		{"node, full verification, the gateway's certificate", "gateway.test", "localhost", "sslmode=verify-full", []string{"gateway.test"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			server := listenTLS(t, ca.issue(t, c.certificateNames...))
			err := connectOnce(c.gateway, c.node, server.port, c.query)
			if got := server.seen(t); got.startup != c.want {
				t.Errorf("the server received a startup packet: %t, want %t (client error: %v)", got.startup, c.want, err)
			}
		})
	}
}

func TestEveryServerReceivesTheClientCertificateOfTheURL(t *testing.T) {
	ca := systemAuthority(t)
	certFile, keyFile := ca.issueFiles(t, "client.test")
	query := "sslmode=verify-full&sslcert=" + certFile + "&sslkey=" + keyFile
	for _, c := range []struct{ gateway, node string }{{"localhost", ""}, {"gateway.test", "localhost"}} {
		server := listenTLS(t, ca.issue(t, "localhost"))
		err := connectOnce(c.gateway, c.node, server.port, query)
		if got := server.seen(t); got.clientCertificates != 1 {
			t.Errorf("gateway %s, node %q: the server received %d client certificates, want 1 (client error: %v)", c.gateway, c.node, got.clientCertificates, err)
		}
	}
}

func TestAGatewayIsNotReachedUnencryptedWhenTheClientCertificateStopsLoading(t *testing.T) {
	ca := systemAuthority(t)
	_, anotherKey := ca.issueFiles(t, "client.test")
	for name, spoil := range map[string]func(keyFile string) error{
		"key removed":        os.Remove,
		"key of another one": func(keyFile string) error { return os.Rename(anotherKey, keyFile) },
	} {
		t.Run(name, func(t *testing.T) {
			certFile, keyFile := ca.issueFiles(t, "client.test")
			server := listenTLS(t, ca.issue(t, "localhost"))
			d, err := Open(Options{URL: "postgres://u:p@localhost:" + strconv.Itoa(server.port) + "/db?sslmode=prefer&sslcert=" + certFile + "&sslkey=" + keyFile})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if err := spoil(keyFile); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = d.Read(ctx, Plan{Timeout: time.Second}, func(context.Context, *Tx) error { return nil })
			for _, got := range server.stop() {
				if got.unencrypted {
					t.Errorf("the server received an unencrypted startup packet (client error: %v)", err)
				}
			}
			if err == nil || !strings.Contains(err.Error(), "unable to") {
				t.Errorf("client error: %v, want the reason the client certificate does not load", err)
			}
		})
	}
}

func TestAGatewayThatAsksForNoClientCertificateIsReachedWithoutTheFilesWhenOnlyTLSIsAllowed(t *testing.T) {
	ca := systemAuthority(t)
	certFile, keyFile := ca.issueFiles(t, "client.test")
	server := listenAsking(t, ca.issue(t, "localhost"), tls.NoClientCert)
	d, err := Open(Options{URL: "postgres://u:p@localhost:" + strconv.Itoa(server.port) + "/db?sslmode=require&sslcert=" + certFile + "&sslkey=" + keyFile})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := os.Remove(keyFile); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = d.Read(ctx, Plan{Timeout: time.Second}, func(context.Context, *Tx) error { return nil })
	if all := server.stop(); len(all) != 1 || !all[0].startup || all[0].unencrypted {
		t.Errorf("the server received %+v, want one encrypted startup packet (client error: %v)", all, err)
	}
}

func TestANodeIsSentAServerNameOnlyWhenTheURLAllowsIt(t *testing.T) {
	ca := systemAuthority(t)
	for _, c := range []struct{ gateway, query, want string }{
		{"gateway.test", "sslmode=require", "localhost"},
		{"gateway.test", "sslmode=require&sslsni=0", ""},
		{"192.0.2.1", "sslmode=require&sslsni=0", ""},
		{"192.0.2.1", "sslmode=verify-ca&sslsni=0&sslrootcert=" + ca.file, ""},
	} {
		server := listenTLS(t, ca.issue(t, "localhost"))
		err := connectOnce(c.gateway, "localhost", server.port, c.query)
		if got := server.seen(t); !got.startup || got.serverName != c.want {
			t.Errorf("gateway %s, %s: startup packet %t, server name %q, want %q (client error: %v)", c.gateway, c.query, got.startup, got.serverName, c.want, err)
		}
	}
}

func connectOnce(gateway, node string, port int, query string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nothing := func(context.Context, *Tx) error { return nil }
	plan := Plan{Timeout: time.Second}
	if node != "" {
		return ReadNode(ctx, "postgres://u:p@"+gateway+":1/db?"+query, node, port, plan, nothing)
	}
	d, err := Open(Options{URL: "postgres://u:p@" + net.JoinHostPort(gateway, strconv.Itoa(port)) + "/db?" + query})
	if err != nil {
		return err
	}
	defer d.Close()
	_, err = d.Read(ctx, plan, nothing)
	return err
}

const sslRequestCode = 80877103

type received struct {
	startup            bool
	unencrypted        bool
	serverName         string
	clientCertificates int
}

type tlsServer struct {
	port     int
	received chan received
	listener net.Listener
}

func (s tlsServer) stop() []received {
	_ = s.listener.Close()
	var all []received
	for got := range s.received {
		all = append(all, got)
	}
	return all
}

func (s tlsServer) seen(t *testing.T) received {
	t.Helper()
	select {
	case got := <-s.received:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("no connection reached the server")
		return received{}
	}
}

func listenTLS(t *testing.T, certificate tls.Certificate) tlsServer {
	t.Helper()
	return listenAsking(t, certificate, tls.RequestClientCert)
}

func listenAsking(t *testing.T, certificate tls.Certificate, clientAuth tls.ClientAuthType) tlsServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := tlsServer{port: listener.Addr().(*net.TCPAddr).Port, received: make(chan received, 8), listener: listener}
	go func() {
		defer close(server.received)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			server.received <- receiveStartup(conn, certificate, clientAuth)
			_ = conn.Close()
		}
	}()
	return server
}

func receiveStartup(conn net.Conn, certificate tls.Certificate, clientAuth tls.ClientAuthType) received {
	var got received
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	header := make([]byte, 8)
	if _, err := io.ReadFull(conn, header); err != nil {
		return got
	}
	if binary.BigEndian.Uint32(header[4:]) != sslRequestCode {
		got.startup, got.unencrypted = true, true
		return got
	}
	if _, err := conn.Write([]byte{'S'}); err != nil {
		return got
	}
	encrypted := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{certificate}, ClientAuth: clientAuth})
	if err := encrypted.Handshake(); err != nil {
		return got
	}
	got.serverName = encrypted.ConnectionState().ServerName
	got.clientCertificates = len(encrypted.ConnectionState().PeerCertificates)
	_, err := io.ReadFull(encrypted, make([]byte, 8))
	got.startup = err == nil
	return got
}

type authority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	file        string
}

var newAuthority = sync.OnceValues(func() (authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return authority{}, err
	}
	template := certificateTemplate("multigres-mcp test authority")
	template.IsCA, template.BasicConstraintsValid = true, true
	template.KeyUsage = x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return authority{}, err
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return authority{}, err
	}
	return authority{certificate: certificate, key: key}, nil
})

func systemAuthority(t *testing.T) authority {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("SSL_CERT_FILE names the system roots on Linux")
	}
	ca, err := newAuthority()
	if err != nil {
		t.Fatal(err)
	}
	ca.file = filepath.Join(t.TempDir(), "authority.crt")
	if err := os.WriteFile(ca.file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.certificate.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SSL_CERT_FILE", ca.file)
	return ca
}

func (a authority) issue(t *testing.T, names ...string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := certificateTemplate(names[0])
	for _, name := range names {
		if address := net.ParseIP(name); address != nil {
			template.IPAddresses = append(template.IPAddresses, address)
		} else {
			template.DNSNames = append(template.DNSNames, name)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func (a authority) issueFiles(t *testing.T, name string) (certFile, keyFile string) {
	t.Helper()
	certificate := a.issue(t, name)
	keyDER, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
	for file, block := range map[string]*pem.Block{
		certFile: {Type: "CERTIFICATE", Bytes: certificate.Certificate[0]},
		keyFile:  {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}

func certificateTemplate(name string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
}
