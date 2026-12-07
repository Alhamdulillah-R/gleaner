package certs

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"time"
)

// GatewayName 写进 gateway 证书的 SAN, 客户端按 IP 连时用它校验主机名
const GatewayName = "gleaner-gateway"

/**
 * Generate 生成一张自签证书, hosts 里的 IP 和域名都写进 SAN, 返回证书指纹。
 */
func Generate(hosts []string, certPath, keyPath string) (string, error) {
	if len(hosts) == 0 {
		return "", errors.New("certs: at least one host is required")
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", fmt.Errorf("certs: generate key: %w", err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return "", fmt.Errorf("certs: serial: %w", err)
	}

	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: hosts[0]},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.AddDate(10, 0, 0),
		// 自签证书要当信任根用, grpc 的 Python 客户端只认 CA 证书
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	for _, h := range hosts {
		ip := net.ParseIP(h)
		if ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return "", fmt.Errorf("certs: create certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return "", fmt.Errorf("certs: encode key: %w", err)
	}

	err = writePEM(certPath, "CERTIFICATE", der, 0o644)
	if err != nil {
		return "", err
	}
	err = writePEM(keyPath, "PRIVATE KEY", keyDER, 0o600)
	if err != nil {
		return "", err
	}
	return Fingerprint(der), nil
}

func writePEM(path, blockType string, der []byte, perm os.FileMode) error {
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	err := os.WriteFile(path, data, perm)
	if err != nil {
		return fmt.Errorf("certs: write %s: %w", path, err)
	}
	return nil
}

/**
 * Fingerprint 是证书 DER 的 SHA-256, 小写十六进制。
 */
func Fingerprint(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

/**
 * FileFingerprint 读 PEM 证书文件, 返回第一张证书的指纹。
 */
func FileFingerprint(certPath string) (string, error) {
	data, err := os.ReadFile(certPath)
	if err != nil {
		return "", fmt.Errorf("certs: read %s: %w", certPath, err)
	}

	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return "", fmt.Errorf("certs: %s has no PEM certificate", certPath)
	}
	return Fingerprint(block.Bytes), nil
}

/**
 * PinnedClient 只信任指纹匹配的服务端证书, 用于连自签证书的 brain。
 */
func PinnedClient(fingerprint string, timeout time.Duration) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		// 证书链不校验, 由 VerifyPeerCertificate 按指纹校验
		InsecureSkipVerify: true,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("certs: server sent no certificate")
			}
			got := Fingerprint(rawCerts[0])
			if got != fingerprint {
				return fmt.Errorf("certs: server certificate %s does not match the pinned %s", got, fingerprint)
			}
			return nil
		},
	}
	return &http.Client{Transport: transport, Timeout: timeout}
}
