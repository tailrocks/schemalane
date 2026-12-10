These DER files form an isolated TLS fixture for the ClickHouse transport tests.
The test CA signs the leaf certificate for the `localhost` DNS name. The leaf
private key is public test data. The CA signing key is discarded after generation.

Tests add the CA only to an individual platform verifier. They use a fixed
validation time within the leaf's validity window. No operating-system trust
settings or production credentials are involved.
