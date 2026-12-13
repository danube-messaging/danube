Test-only certificates for the MQTT TLS tests (`tls_test.rs`, `session_test.rs`).
Generated with openssl (EC P-256, valid 100 years). Never use them outside tests.

- `ca.pem`: test CA (its key was deleted after signing).
- `server.pem` / `server-key.pem`: MQTT listener, SAN `localhost`, `127.0.0.1`.
- `device-cn.pem`: CN `press-3`, DNS SAN `press-3.plant-7.example`.
- `device-san.pem`: no CN, DNS SANs `sensor-9`, `other`.
- `device-anon.pem`: neither CN nor SAN.
- `intruder.pem`: CN `press-3`, signed by another CA (`other-ca.pem`).
