package godatabend

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writePEM(t *testing.T, blocks ...*pem.Block) string {
	t.Helper()
	var data []byte
	for _, block := range blocks {
		data = append(data, pem.EncodeToMemory(block)...)
	}
	path := filepath.Join(t.TempDir(), "key.pem")
	require.NoError(t, os.WriteFile(path, data, 0600))
	return path
}

func pkcs8Block(t *testing.T, key crypto.PrivateKey) *pem.Block {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return &pem.Block{Type: "PRIVATE KEY", Bytes: der}
}

// verifyJWT checks the signature with the public key and returns the header and claims.
func verifyJWT(t *testing.T, token string, public crypto.PublicKey) (map[string]string, map[string]any) {
	t.Helper()
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	enc := base64.RawURLEncoding
	headerJSON, err := enc.DecodeString(parts[0])
	require.NoError(t, err)
	claimsJSON, err := enc.DecodeString(parts[1])
	require.NoError(t, err)
	sig, err := enc.DecodeString(parts[2])
	require.NoError(t, err)

	var header map[string]string
	require.NoError(t, json.Unmarshal(headerJSON, &header))
	var claims map[string]any
	require.NoError(t, json.Unmarshal(claimsJSON, &claims))

	input := []byte(parts[0] + "." + parts[1])
	switch k := public.(type) {
	case *rsa.PublicKey:
		digest := sha256.Sum256(input)
		require.NoError(t, rsa.VerifyPKCS1v15(k, crypto.SHA256, digest[:], sig))
	case *ecdsa.PublicKey:
		size := len(sig) / 2
		r, s := new(big.Int).SetBytes(sig[:size]), new(big.Int).SetBytes(sig[size:])
		var digest []byte
		if k.Curve == elliptic.P384() {
			sum := sha512.Sum384(input)
			digest = sum[:]
		} else {
			sum := sha256.Sum256(input)
			digest = sum[:]
		}
		require.True(t, ecdsa.Verify(k, digest, r, s), "ECDSA signature")
	case ed25519.PublicKey:
		require.True(t, ed25519.Verify(k, input, sig), "Ed25519 signature")
	default:
		t.Fatalf("unexpected public key type %T", public)
	}
	return header, claims
}

func TestKeyPairTokenAlgorithms(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p256, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	edPublic, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	p256DER, err := x509.MarshalECPrivateKey(p256)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		block  *pem.Block
		public crypto.PublicKey
		alg    string
	}{
		{"RSA PKCS#8", pkcs8Block(t, rsaKey), &rsaKey.PublicKey, "RS256"},
		{"RSA PKCS#1", &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)}, &rsaKey.PublicKey, "RS256"},
		{"ECDSA P-256 PKCS#8", pkcs8Block(t, p256), &p256.PublicKey, "ES256"},
		{"ECDSA P-256 SEC 1", &pem.Block{Type: "EC PRIVATE KEY", Bytes: p256DER}, &p256.PublicKey, "ES256"},
		{"ECDSA P-384", pkcs8Block(t, p384), &p384.PublicKey, "ES384"},
		{"Ed25519", pkcs8Block(t, edKey), edPublic, "EdDSA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1765700000, 0)
			token, err := newKeyPairAuth("svc_etl", writePEM(t, tc.block)).token(now)
			require.NoError(t, err)
			header, claims := verifyJWT(t, token, tc.public)
			assert.Equal(t, map[string]string{"alg": tc.alg, "typ": "JWT"}, header)
			assert.Equal(t, map[string]any{"sub": "svc_etl", "iat": float64(now.Unix()), "exp": float64(now.Add(time.Minute).Unix())}, claims)
		})
	}
}

func TestKeyPairPrivateKeyFromBundle(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	publicDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	require.NoError(t, err)
	path := writePEM(t, &pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}, pkcs8Block(t, key))

	token, err := newKeyPairAuth("svc_etl", path).token(time.Now())
	require.NoError(t, err)
	verifyJWT(t, token, &key.PublicKey)
}

func TestKeyPairRejectsInvalidKeys(t *testing.T) {
	smallRSA, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)
	p521, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	require.NoError(t, err)
	valid, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	for _, tc := range []struct {
		name, user, path, want string
	}{
		{"RSA below 2048 bits", "svc", writePEM(t, pkcs8Block(t, smallRSA)), "at least 2048 bits"},
		{"unsupported curve", "svc", writePEM(t, pkcs8Block(t, p521)), "unsupported ECDSA curve"},
		{"encrypted key", "svc", writePEM(t, &pem.Block{Type: "ENCRYPTED PRIVATE KEY", Bytes: []byte{0}}), "encrypted private keys are not supported"},
		{"no private key", "svc", writePEM(t, &pem.Block{Type: "PUBLIC KEY", Bytes: []byte{0}}), "no PEM-encoded private key"},
		{"missing file", "svc", filepath.Join(t.TempDir(), "missing.pem"), "failed to read private key file"},
		{"missing user", "", writePEM(t, pkcs8Block(t, valid)), "user is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newKeyPairAuth(tc.user, tc.path).token(time.Now())
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestMakeHeadersKeyPair(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	path := writePEM(t, pkcs8Block(t, key))
	dsn := "databend://svc_etl:ignored@tn3ftqihs--wh.gw.example.com:443/default?private_key_file=" + url.QueryEscape(path)
	cfg, err := ParseDSN(dsn)
	require.NoError(t, err)
	assert.Equal(t, path, cfg.PrivateKeyFile)

	// The private key takes precedence over the password in the DSN.
	c := NewAPIClientFromConfig(cfg)
	require.Equal(t, AuthMethodKeyPair, c.authMethod())
	headers, err := c.makeHeaders(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "keypair", headers.Get(DatabendAuthMethodHeader))
	auth := headers.Get(Authorization)
	require.True(t, strings.HasPrefix(auth, "Bearer "), auth)
	_, claims := verifyJWT(t, strings.TrimPrefix(auth, "Bearer "), &key.PublicKey)
	assert.Equal(t, "svc_etl", claims["sub"])

	parsed, err := ParseDSN(cfg.FormatDSN())
	require.NoError(t, err)
	assert.Equal(t, path, parsed.PrivateKeyFile)
}
