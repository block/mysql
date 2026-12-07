// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDSNRequirePQTLS(t *testing.T) {
	cfg, err := ParseDSN("user:password@tcp(localhost:3306)/db?tls=true&requirePQTLS=true")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.RequirePQTLS {
		t.Fatal("requirePQTLS=true did not set RequirePQTLS")
	}

	cfg, err = ParseDSN("user:password@tcp(localhost:3306)/db?requirePQTLS=false")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RequirePQTLS {
		t.Fatal("requirePQTLS=false set RequirePQTLS")
	}

	if _, err := ParseDSN("user:password@tcp(localhost:3306)/db?tls=true&requirePQTLS=maybe"); err == nil {
		t.Fatal("requirePQTLS=maybe parsed")
	}

	// FormatDSN writes the parameter only when it differs from the default,
	// whichever the default is, and the result parses back to the same value.
	for _, v := range []bool{false, true} {
		cfg := NewConfig()
		cfg.Addr = "localhost:3306"
		cfg.TLSConfig = "true"
		cfg.RequirePQTLS = v
		dsn := cfg.FormatDSN()
		param := "requirePQTLS=" + strconv.FormatBool(v)
		if got, want := strings.Contains(dsn, param), v != defaultRequirePQTLS; got != want {
			t.Errorf("RequirePQTLS=%v: FormatDSN() = %q; contains %q = %v, want %v", v, dsn, param, got, want)
		}
		parsed, err := ParseDSN(dsn)
		if err != nil {
			t.Fatalf("ParseDSN(%q): %v", dsn, err)
		}
		if parsed.RequirePQTLS != v {
			t.Errorf("ParseDSN(%q).RequirePQTLS = %v, want %v", dsn, parsed.RequirePQTLS, v)
		}
	}

	if NewConfig().RequirePQTLS != defaultRequirePQTLS {
		t.Error("NewConfig does not use defaultRequirePQTLS")
	}
}

func TestRequirePQTLSConfig(t *testing.T) {
	register := func(t *testing.T, c *tls.Config) string {
		t.Helper()
		name := "pq-test-" + strings.ReplaceAll(t.Name(), "/", "-")
		if err := RegisterTLSConfig(name, c); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { DeregisterTLSConfig(name) })
		return name
	}
	verify := func([][]byte, [][]*x509.Certificate) error { return nil }

	for _, tc := range []struct {
		name string
		addr string
		tls  func(t *testing.T) string // DSN tls value; "" leaves it out
		want error
	}{
		{name: "no tls", want: errPQTLSNoTLS},
		{name: "tls=false", tls: func(*testing.T) string { return "false" }, want: errPQTLSNoTLS},
		{name: "tls=preferred", tls: func(*testing.T) string { return "preferred" }, want: errPQTLSFallback},
		{name: "tls=true with fallback", tls: func(*testing.T) string { return "true&allowFallbackToPlaintext=true" }, want: errPQTLSFallback},
		{name: "tls=skip-verify", tls: func(*testing.T) string { return "skip-verify" }, want: errPQTLSSkipVerify},
		{name: "TLS 1.2 only", tls: func(t *testing.T) string {
			return register(t, &tls.Config{MaxVersion: tls.VersionTLS12})
		}, want: errPQTLSVersion},
		{name: "classical curves only", tls: func(t *testing.T) string {
			return register(t, &tls.Config{CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256}})
		}, want: errPQTLSCurves},
		{name: "tls=true", tls: func(*testing.T) string { return "true" }},
		{name: "mixed curves", tls: func(t *testing.T) string {
			return register(t, &tls.Config{CurvePreferences: []tls.CurveID{tls.X25519, tls.X25519MLKEM768}})
		}},
		{name: "custom verification", tls: func(t *testing.T) string {
			return register(t, &tls.Config{InsecureSkipVerify: true, VerifyPeerCertificate: verify})
		}},
		{name: "RDS auto-TLS", addr: "db.cluster-abc123.us-east-1.rds.amazonaws.com:3306"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := tc.addr
			if addr == "" {
				addr = "localhost:3306"
			}
			dsn := "user:password@tcp(" + addr + ")/db?requirePQTLS=true"
			if tc.tls != nil {
				dsn += "&tls=" + tc.tls(t)
			}
			// The RDS endpoint passes with no tls parameter at all, because
			// it gets TLS automatically.
			if _, err := ParseDSN(dsn); !errors.Is(err, tc.want) {
				t.Fatalf("ParseDSN(%q) error = %v, want %v", dsn, err, tc.want)
			}

			// The same check applies to a Config handed to NewConnector.
			cfg := NewConfig()
			cfg.Addr = addr
			cfg.RequirePQTLS = true
			if tc.tls != nil {
				if err := parseDSNParams(cfg, "tls="+tc.tls(t)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := NewConnector(cfg); !errors.Is(err, tc.want) {
				t.Fatalf("NewConnector error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRequirePQTLSBeforeConnect(t *testing.T) {
	cfg := NewConfig()
	dialed := false
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		dialed = true
		return nil, errors.New("dialed")
	}
	if err := cfg.Apply(BeforeConnect(func(_ context.Context, c *Config) error {
		c.RequirePQTLS = true
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	c, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Connect(t.Context()); !errors.Is(err, errPQTLSNoTLS) || dialed {
		t.Fatalf("Connect error = %v (dialed: %v), want %v before dialing", err, dialed, errPQTLSNoTLS)
	}
}

func TestPQTLSConfig(t *testing.T) {
	base := &tls.Config{
		MinVersion:       tls.VersionTLS12,
		CurvePreferences: []tls.CurveID{tls.X25519, tls.X25519MLKEM768, tls.CurveP256},
		ServerName:       "localhost",
	}
	prefs := slices.Clone(base.CurvePreferences)
	c, err := pqTLSConfig(base)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(c.CurvePreferences, []tls.CurveID{tls.X25519MLKEM768}) || c.MinVersion != tls.VersionTLS13 || c.ServerName != "localhost" {
		t.Fatalf("pqTLSConfig = curves %v, MinVersion %x, ServerName %q", c.CurvePreferences, c.MinVersion, c.ServerName)
	}
	c.CurvePreferences[0] = tls.X25519
	if base.MinVersion != tls.VersionTLS12 || !slices.Equal(base.CurvePreferences, prefs) {
		t.Fatal("pqTLSConfig modified its input")
	}

	c, err = pqTLSConfig(&tls.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(c.CurvePreferences, defaultPQCurves) {
		t.Fatalf("default curves = %v, want %v", c.CurvePreferences, defaultPQCurves)
	}
	c.CurvePreferences[0] = tls.X25519
	if defaultPQCurves[0] != tls.X25519MLKEM768 {
		t.Fatal("pqTLSConfig aliased defaultPQCurves")
	}
}

func TestCheckPQTLSState(t *testing.T) {
	for _, id := range []tls.CurveID{tls.X25519MLKEM768, curveSecP256r1MLKEM768, curveSecP384r1MLKEM1024} {
		if err := checkPQTLSState(tls.ConnectionState{CurveID: id}); err != nil {
			t.Errorf("%v: %v", id, err)
		}
	}
	for _, id := range []tls.CurveID{0, tls.X25519, tls.CurveP256, tls.CurveP384} {
		err := checkPQTLSState(tls.ConnectionState{CurveID: id})
		if !errors.Is(err, ErrNoPQTLS) {
			t.Errorf("%v: error = %v, want %v", id, err, ErrNoPQTLS)
		}
	}
}

// pqTestServer plays a MySQL server that supports TLS on conn, using
// serverTLS for the handshake, and returns the negotiated TLS state.
func pqTestServer(ctx context.Context, conn net.Conn, plugin string, serverTLS *tls.Config) (tls.ConnectionState, error) {
	defer conn.Close()
	caps := clientMySQL | clientProtocol41 | clientSecureConn | clientPluginAuth | clientPluginAuthLenEncClientData | clientSSL
	if _, err := conn.Write(authTestHandshake(plugin, caps)); err != nil {
		return tls.ConnectionState{}, err
	}
	if _, err := readAuthTestPacket(conn, 1); err != nil { // SSLRequest
		return tls.ConnectionState{}, err
	}
	tlsConn := tls.Server(conn, serverTLS)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return tls.ConnectionState{}, err
	}
	state := tlsConn.ConnectionState()
	if _, err := readAuthTestPacket(tlsConn, 2); err != nil { // HandshakeResponse
		return state, err
	}
	if _, err := tlsConn.Write(makePacket(3, []byte{0, 0, 0, 2, 0, 0, 0})); err != nil { // OK
		return state, err
	}
	_, err := readAuthTestPacket(tlsConn, 0) // COM_QUIT
	return state, err
}

func TestConnectRequirePQTLS(t *testing.T) {
	certificate := authTestCertificate(t)
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)

	const pluginName = "test_pq_tls"
	registerTestAuthPlugin(t, pluginName, func() AuthPlugin {
		return &authTestPlugin{
			init: func(context.Context, []byte, *AuthContext) ([]byte, error) { return []byte{1}, nil },
			next: func(context.Context, []byte, []byte, *AuthContext) ([]byte, error) {
				return nil, errors.New("unexpected continuation")
			},
		}
	})

	for _, tc := range []struct {
		name         string
		serverCurves []tls.CurveID // nil: crypto/tls default, which includes X25519MLKEM768
		requirePQ    bool
		wantCurve    tls.CurveID // 0: the connection must be refused
	}{
		{name: "PQ server, required", requirePQ: true, wantCurve: tls.X25519MLKEM768},
		{name: "classical server, required", serverCurves: []tls.CurveID{tls.X25519, tls.CurveP256}, requirePQ: true},
		{name: "classical server, not required", serverCurves: []tls.CurveID{tls.X25519, tls.CurveP256}, wantCurve: tls.X25519},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()

			serverTLS := &tls.Config{Certificates: []tls.Certificate{certificate}, CurvePreferences: tc.serverCurves}
			clientTLS := &tls.Config{ServerName: "localhost", RootCAs: roots, ClientSessionCache: tls.NewLRUClientSessionCache(1)}
			cfg := NewConfig()
			cfg.User, cfg.Passwd = "user", "password"
			cfg.TLS = clientTLS
			cfg.RequirePQTLS = tc.requirePQ

			type result struct {
				state tls.ConnectionState
				err   error
			}
			servers := make(chan result, 1)
			// Loopback TCP rather than net.Pipe: both ends of a TLS 1.3
			// handshake write at once (the client's compatibility
			// ChangeCipherSpec crosses the server's flight), which deadlocks on
			// an unbuffered pipe.
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			cfg.DialFunc = func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				client, err := d.DialContext(ctx, "tcp", ln.Addr().String())
				if err != nil {
					return nil, err
				}
				server, err := ln.Accept()
				if err != nil {
					client.Close()
					return nil, err
				}
				if err := server.SetDeadline(deadline); err != nil {
					client.Close()
					server.Close()
					return nil, err
				}
				go func() {
					state, err := pqTestServer(ctx, server, pluginName, serverTLS)
					servers <- result{state, err}
				}()
				return client, nil
			}
			c, err := NewConnector(cfg)
			if err != nil {
				t.Fatal(err)
			}

			// Twice: the second connection resumes the first one's TLS session,
			// and resumption must still pass the post-quantum check.
			for i := range 2 {
				conn, err := c.Connect(ctx)
				if tc.wantCurve == 0 {
					if !errors.Is(err, ErrNoPQTLS) {
						t.Fatalf("Connect error = %v, want %v", err, ErrNoPQTLS)
					}
					if srv := <-servers; srv.err == nil {
						t.Fatal("server completed a handshake the client should have refused")
					}
					break
				}
				if err != nil {
					t.Fatalf("connection %d: %v", i, err)
				}
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
				srv := <-servers
				if srv.err != nil {
					t.Fatalf("connection %d: server: %v", i, srv.err)
				}
				if srv.state.CurveID != tc.wantCurve {
					t.Fatalf("connection %d: negotiated %v, want %v", i, srv.state.CurveID, tc.wantCurve)
				}
				if srv.state.DidResume != (i == 1) {
					t.Fatalf("connection %d: DidResume = %v", i, srv.state.DidResume)
				}
			}

			// The connector's TLS config is shared by its connections and must
			// come through unmodified.
			got := c.(*connector).cfg.TLS
			if got.CurvePreferences != nil || got.MinVersion != 0 {
				t.Fatalf("Connect modified the connector's TLS config: curves %v, MinVersion %x", got.CurvePreferences, got.MinVersion)
			}
		})
	}
}
