# Golang Driver

Databend Golang driver access databend distributions or databend cloud through [REST API]
{https://databend.rs/doc/integrations/api/rest}.

## Connecting

The following DSN formats are supported
```text
databend://root:root@databend:8000/default?sslmode=disable&debug=1
databend://root:root@databend:8000/default?presigned_url_disabled=true&wait_time_secs=30
```

## Parameter References

| Parameter              | Description                                                                                                                | Default | example                                                                |
|------------------------|----------------------------------------------------------------------------------------------------------------------------|---------|------------------------------------------------------------------------|
| user                   | Databend user name                                                                                                         | none    | databend://{user}:root@databend:8000/                                  |
| password               | Databend user password                                                                                                     | none    | databend://root:{password}@databend:8000/                              |
| sslmode                | Enable SSL                                                                                                                 | disable | databend://root:root@databend:8000/default?sslmode=enable              |
| presigned_url_disabled | whether use presigned url to upload data, generally if you use local disk as your storage layer, it should be set as true  | false   | databend://root:root@databend:8000/default?presigned_url_disabled=true |
| wait_time_secs         | Restful query api blocking time, if the query is not finished, the api will block for wait_time_secs seconds               | 10      | databend://root:root@databend:8000/hello_databend?wait_time_secs=10    |
| max_rows_in_buffer     | the maximum rows in server session buffer                                                                                  | 5000000 | databend://root:root@databend:8000/default?max_rows_in_buffer=50000    |
| max_rows_per_page      | the maximum rows per page in response data body                                                                            | 100000  | databend://root:root@databend:8000/default?max_rows_per_page=100000    |
| private_key_file       | path to a PEM private key for key-pair authentication; takes precedence over the password, the path must be URL-encoded    | none    | databend://svc@databend:8000/default?private_key_file=%2Fsecrets%2Fsvc.p8 |

## Key-pair authentication

Databend users can authenticate with a key pair instead of a password (requires databend-query v1.2.907 or later, HTTP only).
The driver signs a short-lived JWT with the private key for every request and sends it with `X-DATABEND-AUTH-METHOD: keypair`.

Register the public key for the user:

```sql
CREATE USER 'svc' IDENTIFIED WITH key_pair BY '<base64-encoded-public-key>';
```

Generate a key pair with OpenSSL. RSA (at least 2048 bits), ECDSA P-256/P-384 and Ed25519 keys are supported, in PKCS#8,
PKCS#1 or SEC 1 PEM format. Encrypted private keys are not supported yet.

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out svc.p8
openssl pkey -in svc.p8 -pubout -outform DER | base64 | tr -d '\n'
```

Connect with the DSN parameter or the `Config` field:

```go
db, err := sql.Open("databend", "databend://svc@host:443/default?sslmode=enable&private_key_file="+url.QueryEscape("/secrets/svc.p8"))

cfg := godatabend.NewConfig()
cfg.Host = "host:443"
cfg.User = "svc"
cfg.PrivateKeyFile = "/secrets/svc.p8"
db = sql.OpenDB(cfg)
```

