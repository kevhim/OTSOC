package forwarder

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"redcyberfox/agent/internal/interfaces"
)

// TLSConfig configures TLS 1.3 and optional mTLS client credentials for Forwarder.
type TLSConfig struct {
	CertFile string
	KeyFile  string
	CAFile   string
}

// NewForwarderWithTLS creates a Forwarder configured with TLS 1.3, trusted server CA,
// client mTLS credentials, and cross-origin redirect protection.
func NewForwarderWithTLS(apiURL, tenantID string, storage interfaces.Storage, cfg TLSConfig) (*Forwarder, error) {
	if (cfg.CertFile != "") != (cfg.KeyFile != "") {
		return nil, fmt.Errorf("both CertFile and KeyFile must be provided together")
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}

	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parse CA file: invalid PEM certificates")
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	f := NewForwarder(apiURL, tenantID, storage)
	f.httpClient = &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: tlsCfg,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 && req.URL.Host != via[0].URL.Host {
				return fmt.Errorf("refusing cross-origin redirect from %q to %q", via[0].URL.Host, req.URL.Host)
			}
			return http.ErrUseLastResponse
		},
	}
	_ = strings.TrimSpace(apiURL)
	return f, nil
}
