package egressproxy

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ SecretWriter = (*K8sStore)(nil)

// SecretObject reads a Secret uncached, with its resourceVersion (a
// claudeOAuth login's refresh lease).
func (s *K8sStore) SecretObject(ctx context.Context, namespace, name string) (*corev1.Secret, error) {
	if namespace != s.namespace {
		return nil, fmt.Errorf("Secret %s/%s is outside the watched namespace", namespace, name)
	}
	return s.core.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
}

// UpdateSecret writes a Secret back, conditional on its resourceVersion, and
// drops it from the read cache.
func (s *K8sStore) UpdateSecret(ctx context.Context, sec *corev1.Secret) (*corev1.Secret, error) {
	if sec.Namespace != s.namespace {
		return nil, fmt.Errorf("Secret %s/%s is outside the watched namespace", sec.Namespace, sec.Name)
	}
	out, err := s.core.CoreV1().Secrets(sec.Namespace).Update(ctx, sec, metav1.UpdateOptions{})
	s.secrets.mu.Lock()
	delete(s.secrets.entries, sec.Namespace+"/"+sec.Name)
	s.secrets.mu.Unlock()
	return out, err
}
