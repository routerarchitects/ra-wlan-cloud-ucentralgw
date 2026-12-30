# Generate test key pairs

Generate temporary RSA key pairs when a test needs them. From the repository root:

```bash
key_dir=$(mktemp -d)
./test_scripts/key_generation/generate_key.sh "$key_dir/test1"
./test_scripts/key_generation/generate_key.sh "$key_dir/test2"
```

Use the generated files in the test and remove the temporary directory when testing is complete.
Do not commit generated private keys. These keys are for tests only and must never be used as deployment credentials.
