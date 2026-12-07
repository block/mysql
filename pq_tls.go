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
	"errors"
	"fmt"
	"net"
)

// defaultRequirePQTLS is the value NewConfig gives [Config.RequirePQTLS], and
// the value FormatDSN leaves out of the DSN. Turning the requirement on by
// default is a change to this constant alone: FormatDSN then writes
// requirePQTLS=false for a config that opts out, so the opt-out survives a
// round trip.
//
// A Config built as a struct literal rather than with NewConfig or ParseDSN
// starts from the zero value, false, whatever this constant says.
const defaultRequirePQTLS = false

// Hybrid post-quantum key exchanges, by IANA TLS NamedGroup codepoint.
//
// Only X25519MLKEM768 is offered by default: it is the hybrid Go has supported
// since 1.24, and the one most widely deployed in TLS servers. The two
// NIST-curve hybrids are named by number because their crypto/tls constants
// (SecP256r1MLKEM768, SecP384r1MLKEM1024) need Go 1.26 and go.mod says 1.25;
// they count as post-quantum when a caller lists them in CurvePreferences.
const (
	curveSecP256r1MLKEM768  tls.CurveID = 4587
	curveSecP384r1MLKEM1024 tls.CurveID = 4589
)

var defaultPQCurves = []tls.CurveID{tls.X25519MLKEM768}

func isPQCurve(id tls.CurveID) bool {
	switch id {
	case tls.X25519MLKEM768, curveSecP256r1MLKEM768, curveSecP384r1MLKEM1024:
		return true
	}
	return false
}

var (
	errPQTLSNoTLS      = errors.New("requirePQTLS needs TLS: set tls=true or the name of a registered TLS config")
	errPQTLSFallback   = errors.New("requirePQTLS cannot be combined with tls=preferred or allowFallbackToPlaintext, which permit a plaintext connection")
	errPQTLSSkipVerify = errors.New("requirePQTLS cannot be combined with a TLS config that does not verify the server (tls=skip-verify, or InsecureSkipVerify without VerifyPeerCertificate or VerifyConnection)")
	errPQTLSVersion    = errors.New("requirePQTLS needs TLS 1.3, but the TLS config's MaxVersion is lower")
	errPQTLSCurves     = errors.New("requirePQTLS: the TLS config's CurvePreferences lists no post-quantum key exchange (such as X25519MLKEM768)")
)

// checkPQTLS rejects a config that asks for post-quantum TLS but could connect
// without it. It runs after normalize has resolved TLSConfig into TLS, and
// again in Connect after beforeConnect, which may have changed either.
func (cfg *Config) checkPQTLS() error {
	if !cfg.RequirePQTLS {
		return nil
	}
	if cfg.TLS == nil {
		return errPQTLSNoTLS
	}
	if cfg.AllowFallbackToPlaintext {
		return errPQTLSFallback
	}
	// An unauthenticated channel would let an active attacker terminate TLS
	// with a post-quantum handshake of its own, so the requirement would
	// promise more than it delivers. A config that skips the built-in checks
	// but supplies its own (certificate pinning, say) still verifies.
	if cfg.TLS.InsecureSkipVerify && cfg.TLS.VerifyPeerCertificate == nil && cfg.TLS.VerifyConnection == nil {
		return errPQTLSSkipVerify
	}
	if cfg.TLS.MaxVersion != 0 && cfg.TLS.MaxVersion < tls.VersionTLS13 {
		return errPQTLSVersion
	}
	if _, err := pqCurvePreferences(cfg.TLS.CurvePreferences); err != nil {
		return err
	}
	return nil
}

// pqCurvePreferences returns the post-quantum subset of prefs, in order, or
// the default post-quantum groups when prefs is empty (crypto/tls's own
// default, which also includes classical groups). It never returns prefs
// itself, so the result can be stored without aliasing the caller's slice.
func pqCurvePreferences(prefs []tls.CurveID) ([]tls.CurveID, error) {
	if len(prefs) == 0 {
		return append([]tls.CurveID(nil), defaultPQCurves...), nil
	}
	var pq []tls.CurveID
	for _, id := range prefs {
		if isPQCurve(id) {
			pq = append(pq, id)
		}
	}
	if len(pq) == 0 {
		return nil, errPQTLSCurves
	}
	return pq, nil
}

// pqTLSConfig returns a copy of base that offers only post-quantum key
// exchanges, and therefore only TLS 1.3. base is not modified: it may be a
// registered config, or the user's own, shared by every connection.
func pqTLSConfig(base *tls.Config) (*tls.Config, error) {
	curves, err := pqCurvePreferences(base.CurvePreferences)
	if err != nil {
		return nil, err
	}
	c := base.Clone()
	c.CurvePreferences = curves
	if c.MinVersion < tls.VersionTLS13 {
		c.MinVersion = tls.VersionTLS13
	}
	return c, nil
}

// pqHandshake runs the client handshake on conn, whose config pqTLSConfig
// produced and which offers the groups in offered, and confirms that a
// post-quantum key exchange was negotiated. It returns an error wrapping
// ErrNoPQTLS when either fails for a reason a post-quantum requirement
// explains; conn is left for the caller to close.
func pqHandshake(ctx context.Context, conn *tls.Conn, offered []tls.CurveID) error {
	if err := conn.HandshakeContext(ctx); err != nil {
		return pqHandshakeError(err, offered)
	}
	return checkPQTLSState(conn.ConnectionState())
}

// errTLSNoCurves is the text of the error crypto/tls returns, before sending
// anything, when none of the configured groups is enabled in this process.
// crypto/tls creates it with errors.New, so its text is the only handle on it.
const errTLSNoCurves = "tls: no supported elliptic curves for ECDHE"

// checkPQTLSState confirms that a completed handshake negotiated a
// post-quantum key exchange. The client offers nothing else, and crypto/tls
// honours CurvePreferences (where GODEBUG=tlsmlkem=0 removes a listed group,
// as on Go 1.25 and 1.26, it refuses to start the handshake at all), so this
// is not expected to fire. It is here so the
// requirement does not rest on that: it holds whatever groups the handshake
// ended up offering.
func checkPQTLSState(state tls.ConnectionState) error {
	if isPQCurve(state.CurveID) {
		return nil
	}
	return fmt.Errorf("%w (negotiated %v)", ErrNoPQTLS, state.CurveID)
}

// pqHandshakeError explains a handshake that failed while the client offered
// only post-quantum key exchanges.
//
// crypto/tls may have none of them enabled: on Go 1.25 and 1.26
// GODEBUG=tlsmlkem=0 removes X25519MLKEM768 even when listed, and the
// NIST-curve hybrids need Go 1.26. It then fails
// locally, before sending a ClientHello.
//
// Otherwise the server refused. A server without them answers with
// a handshake_failure alert (no group in common) or protocol_version (no TLS
// 1.3), which on their own name neither cause. The same alerts have other
// causes too, such as no signature algorithm in common with the server's
// certificate, so the message says what was offered and what is likely, not
// what is certain. Other failures, such as a certificate the client rejects,
// are returned unchanged.
func pqHandshakeError(err error, offered []tls.CurveID) error {
	if err.Error() == errTLSNoCurves {
		return fmt.Errorf("%w (crypto/tls in this process has none of %v enabled; check GODEBUG=tlsmlkem and the Go version): %w", ErrNoPQTLS, offered, err)
	}
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "remote error" || opErr.Err == nil {
		return err
	}
	// crypto/tls reports a received alert with an unexported type whose text
	// comes from the same table as the exported AlertError's.
	switch opErr.Err.Error() {
	case tls.AlertError(40).Error(), // handshake_failure
		tls.AlertError(70).Error(), // protocol_version
		tls.AlertError(71).Error(): // insufficient_security
		return fmt.Errorf("%w (server refused a TLS 1.3 handshake offering only %v; it may not support post-quantum key exchange): %w", ErrNoPQTLS, offered, err)
	}
	return err
}
