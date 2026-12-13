package egressproxy

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// CA is the deployment's interception CA: it signs the short-lived leaf
// certificates the proxy presents for destinations it injects credentials
// into. Agent pods trust it through the CA ConfigMap (ca.crt, and bundle.crt
// with the system roots).
type CA struct {
	cert    *x509.Certificate
	certPEM []byte
	key     *ecdsa.PrivateKey
	// leafKey is shared by every leaf: generating a key per host costs more
	// than it buys, since the CA key is what matters.
	leafKey *ecdsa.PrivateKey
	now     func() time.Time

	mu     sync.Mutex
	leaves map[string]*tls.Certificate
}

const (
	caValidity   = 10 * 365 * 24 * time.Hour
	leafValidity = 24 * time.Hour
	maxLeaves    = 2048
)

// NewCA generates a CA keypair, returned as PEM.
func NewCA(now time.Time) (certPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "aktis egress proxy CA", Organization: []string{"aktis"}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(caValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), nil
}

// LoadCA parses a PEM CA keypair.
func LoadCA(certPEM, keyPEM []byte) (*CA, error) {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("egress CA: %w", err)
	}
	cert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("egress CA: %w", err)
	}
	key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("egress CA: key is not ECDSA")
	}
	if !cert.IsCA {
		return nil, errors.New("egress CA: certificate is not a CA")
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	return &CA{cert: cert, certPEM: certPEM, key: key, leafKey: leafKey, now: time.Now, leaves: map[string]*tls.Certificate{}}, nil
}

// CertPEM is the CA certificate.
func (c *CA) CertPEM() []byte { return c.certPEM }

// leaf returns a certificate for host, cached until an hour before expiry.
func (c *CA) leaf(host string) (*tls.Certificate, error) {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	now := c.now()
	c.mu.Lock()
	if l, ok := c.leaves[host]; ok && now.Before(l.Leaf.NotAfter.Add(-time.Hour)) {
		c.mu.Unlock()
		return l, nil
	}
	c.mu.Unlock()

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(leafValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.cert, &c.leafKey.PublicKey, c.key)
	if err != nil {
		return nil, err
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	l := &tls.Certificate{Certificate: [][]byte{der, c.cert.Raw}, PrivateKey: c.leafKey, Leaf: parsed}
	c.mu.Lock()
	if len(c.leaves) >= maxLeaves {
		c.leaves = map[string]*tls.Certificate{}
	}
	c.leaves[host] = l
	c.mu.Unlock()
	return l, nil
}

// EnsureCA loads the CA from its Secret, generating it on first start, and
// publishes the CA ConfigMap. Safe with several replicas starting at once:
// creating the Secret is the race, and a replica that loses it reads the
// winner's.
func EnsureCA(ctx context.Context, core kubernetes.Interface, namespace, secretName, configMapName string, systemRoots []byte) (*CA, error) {
	secrets := core.CoreV1().Secrets(namespace)
	sec, err := secrets.Get(ctx, secretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		certPEM, keyPEM, genErr := NewCA(time.Now())
		if genErr != nil {
			return nil, genErr
		}
		sec, err = secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: namespace, Labels: map[string]string{"app.kubernetes.io/component": "egress-proxy-ca"}},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{corev1.TLSCertKey: certPEM, corev1.TLSPrivateKeyKey: keyPEM},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			sec, err = secrets.Get(ctx, secretName, metav1.GetOptions{})
		}
	}
	if err != nil {
		return nil, fmt.Errorf("egress CA Secret %s/%s: %w", namespace, secretName, err)
	}
	ca, err := LoadCA(sec.Data[corev1.TLSCertKey], sec.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, err
	}

	bundle := bytes.TrimSpace(systemRoots)
	data := map[string]string{
		"ca.crt":     string(ca.certPEM),
		"bundle.crt": string(bundle) + "\n" + string(ca.certPEM),
	}
	cms := core.CoreV1().ConfigMaps(namespace)
	cm, err := cms.Get(ctx, configMapName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		_, err = cms.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: configMapName, Namespace: namespace, Labels: map[string]string{"app.kubernetes.io/component": "egress-ca"}},
			Data:       data,
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			err = nil
		}
	case err == nil && (cm.Data["ca.crt"] != data["ca.crt"] || cm.Data["bundle.crt"] != data["bundle.crt"]):
		cm.Data = data
		_, err = cms.Update(ctx, cm, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) {
			err = nil // the other replica wrote the same content
		}
	}
	if err != nil {
		return nil, fmt.Errorf("egress CA ConfigMap %s/%s: %w", namespace, configMapName, err)
	}
	return ca, nil
}

// keyBytes is the length of a generated HMAC key: 64 random bytes,
// base64url-encoded so the Secret stays printable.
const keyBytes = 64

// EnsureKey loads the HMAC key run credentials are derived from, generating
// its Secret on first start. Like EnsureCA it is safe with several replicas:
// creating the Secret is the race, and a replica that loses it reads the
// winner's. The proxy owns the key so a GitOps render (where Helm `lookup` is
// empty) never rotates it; operators who manage the Secret themselves create
// it first, and it is only read.
func EnsureKey(ctx context.Context, core kubernetes.Interface, namespace, secretName, dataKey string) ([]byte, error) {
	secrets := core.CoreV1().Secrets(namespace)
	sec, err := secrets.Get(ctx, secretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		raw := make([]byte, keyBytes)
		if _, genErr := rand.Read(raw); genErr != nil {
			return nil, genErr
		}
		sec, err = secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: namespace, Labels: map[string]string{"app.kubernetes.io/component": "egress-proxy-key"}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{dataKey: []byte(base64.RawURLEncoding.EncodeToString(raw))},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			sec, err = secrets.Get(ctx, secretName, metav1.GetOptions{})
		}
	}
	if err != nil {
		return nil, fmt.Errorf("egress key Secret %s/%s: %w", namespace, secretName, err)
	}
	key := sec.Data[dataKey]
	if len(key) < 32 {
		return nil, fmt.Errorf("egress key Secret %s/%s: key %q is missing or shorter than 32 bytes", namespace, secretName, dataKey)
	}
	return key, nil
}
