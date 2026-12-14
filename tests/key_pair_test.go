package tests

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/mod/semver"
)

func (s *DatabendTestSuite) TestKeyPairAuth() {
	if semver.Compare(serverVersion, "v1.2.907") < 0 {
		s.T().Skip("key-pair authentication requires databend-query v1.2.907 or later")
	}

	newKey := func(key any, public any) (string, string) {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		s.r.NoError(err)
		path := filepath.Join(s.T().TempDir(), "key.p8")
		s.r.NoError(os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600))
		publicDER, err := x509.MarshalPKIXPublicKey(public)
		s.r.NoError(err)
		return path, base64.StdEncoding.EncodeToString(publicDER)
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	s.r.NoError(err)
	rsaPath, rsaPublic := newKey(rsaKey, &rsaKey.PublicKey)
	edPublicKey, edKey, err := ed25519.GenerateKey(rand.Reader)
	s.r.NoError(err)
	edPath, edPublic := newKey(edKey, edPublicKey)

	user := fmt.Sprintf("kp_user_%d", time.Now().UnixNano())
	admin := sql.OpenDB(s.cfg)
	defer admin.Close()
	_, err = admin.Exec(fmt.Sprintf("CREATE USER '%s' IDENTIFIED WITH key_pair BY '%s'", user, rsaPublic))
	s.r.NoError(err)
	defer func() {
		_, _ = admin.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'", user))
	}()

	connect := func(keyFile string) *sql.DB {
		cfg := *s.cfg
		cfg.User, cfg.Password = user, ""
		cfg.AccessToken, cfg.AccessTokenFile, cfg.AccessTokenLoader = "", "", nil
		cfg.PrivateKeyFile = keyFile
		return sql.OpenDB(&cfg)
	}
	currentUser := func(db *sql.DB) (string, error) {
		var name string
		err := db.QueryRow("SELECT current_user()").Scan(&name)
		return name, err
	}

	rsaDB := connect(rsaPath)
	defer rsaDB.Close()
	name, err := currentUser(rsaDB)
	s.r.NoError(err)
	s.r.Equal(fmt.Sprintf("'%s'@'%%'", user), name)

	// Poll pages with a fresh token per request.
	var count int64
	s.r.NoError(rsaDB.QueryRow("SELECT count(*) FROM (SELECT number FROM numbers(200000))").Scan(&count))
	s.r.Equal(int64(200000), count)

	// A key that is not registered for the user is rejected.
	edDB := connect(edPath)
	defer edDB.Close()
	_, err = currentUser(edDB)
	s.r.Error(err)

	// Rotation: add the Ed25519 key, then remove the RSA key by fingerprint.
	_, err = admin.Exec(fmt.Sprintf("ALTER USER '%s' WITH ADD PUBLIC_KEY = '%s' LABEL = 'next'", user, edPublic))
	s.r.NoError(err)
	_, err = currentUser(edDB)
	s.r.NoError(err)
	rsaDER, err := base64.StdEncoding.DecodeString(rsaPublic)
	s.r.NoError(err)
	digest := sha256.Sum256(rsaDER)
	fingerprint := "SHA256:" + base64.RawStdEncoding.EncodeToString(digest[:])
	_, err = admin.Exec(fmt.Sprintf("ALTER USER '%s' WITH REMOVE PUBLIC_KEY FINGERPRINT = '%s'", user, fingerprint))
	s.r.NoError(err)

	freshRSA := connect(rsaPath)
	defer freshRSA.Close()
	_, err = currentUser(freshRSA)
	s.r.Error(err, "removed key must be rejected")
	_, err = currentUser(edDB)
	s.r.NoError(err)
}
