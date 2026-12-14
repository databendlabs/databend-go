package godatabend

import (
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
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/pkg/errors"
)

const (
	// DatabendAuthMethodHeader tells Databend how to verify the Bearer token.
	DatabendAuthMethodHeader = "X-DATABEND-AUTH-METHOD"
	authMethodKeyPairValue   = "keypair"

	keyPairTokenTTL   = 60 * time.Second
	keyPairMinRSABits = 2048
)

// keyPairAuth signs a short-lived JWT with the user's private key for every request.
// The key file is read and parsed once, on first use.
type keyPairAuth struct {
	user    string
	keyFile string

	once   sync.Once
	signer *keyPairSigner
	err    error
}

type keyPairSigner struct {
	alg  string
	sign func(signingInput []byte) ([]byte, error)
}

func newKeyPairAuth(user, keyFile string) *keyPairAuth {
	return &keyPairAuth{user: user, keyFile: keyFile}
}

func (a *keyPairAuth) token(now time.Time) (string, error) {
	if a.user == "" {
		return "", errors.New("user is required for key-pair authentication")
	}
	a.once.Do(func() {
		a.signer, a.err = loadKeyPairSigner(a.keyFile)
	})
	if a.err != nil {
		return "", a.err
	}
	return a.signer.signJWT(a.user, now)
}

func loadKeyPairSigner(keyFile string) (*keyPairSigner, error) {
	data, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, errors.Wrap(err, "failed to read private key file")
	}
	key, err := parsePrivateKeyPEM(data)
	if err != nil {
		return nil, errors.Wrapf(err, "invalid private key file %s", keyFile)
	}
	return newKeyPairSigner(key)
}

// parsePrivateKeyPEM returns the first private key in a PEM bundle, so a file
// that also contains a public key or certificate is accepted.
func parsePrivateKeyPEM(data []byte) (crypto.PrivateKey, error) {
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			return nil, errors.New("no PEM-encoded private key found")
		}
		switch block.Type {
		case "PRIVATE KEY":
			return x509.ParsePKCS8PrivateKey(block.Bytes)
		case "RSA PRIVATE KEY":
			return x509.ParsePKCS1PrivateKey(block.Bytes)
		case "EC PRIVATE KEY":
			return x509.ParseECPrivateKey(block.Bytes)
		case "ENCRYPTED PRIVATE KEY":
			return nil, errors.New("encrypted private keys are not supported; decrypt it to PKCS#8 first")
		}
	}
}

func newKeyPairSigner(key crypto.PrivateKey) (*keyPairSigner, error) {
	switch k := key.(type) {
	case *rsa.PrivateKey:
		if bits := k.N.BitLen(); bits < keyPairMinRSABits {
			return nil, errors.Errorf("RSA key must be at least %d bits, got %d", keyPairMinRSABits, bits)
		}
		return &keyPairSigner{alg: "RS256", sign: func(in []byte) ([]byte, error) {
			digest := sha256.Sum256(in)
			return rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, digest[:])
		}}, nil
	case *ecdsa.PrivateKey:
		switch k.Curve {
		case elliptic.P256():
			return &keyPairSigner{alg: "ES256", sign: func(in []byte) ([]byte, error) {
				digest := sha256.Sum256(in)
				return signECDSA(k, digest[:], 32)
			}}, nil
		case elliptic.P384():
			return &keyPairSigner{alg: "ES384", sign: func(in []byte) ([]byte, error) {
				digest := sha512.Sum384(in)
				return signECDSA(k, digest[:], 48)
			}}, nil
		default:
			return nil, errors.Errorf("unsupported ECDSA curve %s, use P-256 or P-384", k.Curve.Params().Name)
		}
	case ed25519.PrivateKey:
		return &keyPairSigner{alg: "EdDSA", sign: func(in []byte) ([]byte, error) {
			return ed25519.Sign(k, in), nil
		}}, nil
	default:
		return nil, errors.Errorf("unsupported private key type %T, use RSA, ECDSA (P-256/P-384) or Ed25519", key)
	}
}

// signECDSA returns the JWS signature: r and s as fixed-size big-endian integers.
func signECDSA(key *ecdsa.PrivateKey, digest []byte, size int) ([]byte, error) {
	r, s, err := ecdsa.Sign(rand.Reader, key, digest)
	if err != nil {
		return nil, err
	}
	sig := make([]byte, 2*size)
	r.FillBytes(sig[:size])
	s.FillBytes(sig[size:])
	return sig, nil
}

func (s *keyPairSigner) signJWT(user string, now time.Time) (string, error) {
	header, err := json.Marshal(map[string]string{"alg": s.alg, "typ": "JWT"})
	if err != nil {
		return "", err
	}
	claims, err := json.Marshal(struct {
		Sub string `json:"sub"`
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
	}{user, now.Unix(), now.Add(keyPairTokenTTL).Unix()})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(header) + "." + enc.EncodeToString(claims)
	sig, err := s.sign([]byte(signingInput))
	if err != nil {
		return "", fmt.Errorf("failed to sign key-pair token: %w", err)
	}
	return signingInput + "." + enc.EncodeToString(sig), nil
}
