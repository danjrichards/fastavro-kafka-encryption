# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a demonstration project showing two approaches to publishing and consuming Avro-encoded messages to/from Confluent Cloud:

1. **kafka-python + fastavro**: Basic producer and consumer using the kafka-python library with fastavro for Avro serialization/deserialization
2. **confluent-kafka-python with encryption**: Advanced producer and consumer using Confluent's official client with Schema Registry and field-level encryption/decryption using Azure Key Vault

## Running the Applications

### Simple Producer (kafka-python)

```bash
# Setup configuration (one time)
cp config.ini.example config.ini
# Edit config.ini with Confluent Cloud credentials

# Run producer
python kafka_python_producer.py --config config.ini --schema user.avsc --topic user-topic
```

### Simple Consumer (kafka-python)

```bash
# Run consumer (uses same config.ini as producer)
python kafka_python_consumer.py --config config.ini --schema user.avsc --topic user-topic --group my-consumer-group
```

### Encrypted Producer (confluent-kafka-python)

```bash
# Setup configuration (one time)
cp confluent_config.ini.example confluent_config.ini
# Edit confluent_config.ini with Confluent Cloud and Azure Key Vault credentials

# Set Azure credentials (if not in config file)
export AZURE_CLIENT_ID=your-client-id
export AZURE_CLIENT_SECRET=your-client-secret
export AZURE_TENANT_ID=your-tenant-id

# Run producer
python confluent_kafka_encrypted_producer.py \
  --config confluent_config.ini \
  --schema user_encrypted.avsc \
  --topic user-encrypted-topic
```

### Encrypted Consumer (confluent-kafka-python)

```bash
# Set Azure credentials (if not in config file)
export AZURE_CLIENT_ID=your-client-id
export AZURE_CLIENT_SECRET=your-client-secret
export AZURE_TENANT_ID=your-tenant-id

# Run consumer (uses same confluent_config.ini as producer)
python confluent_kafka_encrypted_consumer.py \
  --config confluent_config.ini \
  --schema user_encrypted.avsc \
  --topic user-encrypted-topic \
  --group my-encrypted-consumer-group
```

## Key Architecture Differences

### kafka-python Producer/Consumer
- Uses `kafka-python` library (community-maintained)
- Avro serialization via `fastavro.schemaless_writer`
- Avro deserialization via `fastavro.schemaless_reader`
- No Schema Registry integration
- SASL_SSL for Confluent Cloud authentication
- Simpler setup, fewer dependencies
- Consumer uses consumer groups for scalability

### confluent-kafka-python Producer/Consumer
- Uses official Confluent client (`confluent-kafka`)
- Integrates with Schema Registry for schema management
- Supports field-level encryption/decryption via Schema Registry rules
- Uses Azure Key Vault for key management
- Fields tagged as PII in schema are automatically encrypted on write, decrypted on read
- Production-ready with encryption
- Consumer transparently decrypts encrypted fields

## Schema Files

- `user.avsc`: Basic Avro schema with no encryption
- `user_encrypted.avsc`: Schema with `"confluent:tags": ["PII"]` on the `address` field to enable encryption

## Encryption/Decryption Implementation

### Producer (Encryption)
The encrypted producer follows this pattern:

1. Register Azure KMS driver
2. Register FieldEncryptionExecutor
3. Define encryption rule targeting fields tagged as "PII"
4. Register schema with rules in Schema Registry
5. Create AvroSerializer with schema and rule configuration
6. Fields tagged as PII are transparently encrypted during serialization using Azure Key Vault

### Consumer (Decryption)
The encrypted consumer follows this pattern:

1. Register Azure KMS driver
2. Register FieldEncryptionExecutor
3. Load schema from Schema Registry (with encryption rules)
4. Create AvroDeserializer with schema and Azure Key Vault configuration
5. Fields tagged as PII are transparently decrypted during deserialization using Azure Key Vault

## Configuration Management

- Never commit `config.ini` or `confluent_config.ini` (they contain secrets)
- Both are in `.gitignore`
- Use `.example` files as templates
- Azure credentials can be in config file or environment variables (prefer environment variables)

## Dependencies

All dependencies are in `requirements.txt`:
- `kafka-python`: Kafka client for simple producer
- `fastavro`: Fast Avro implementation
- `confluent-kafka[avro,schema-registry]`: Confluent's client with Schema Registry support
- Azure KMS driver is bundled with `confluent-kafka[schema-registry]`

## Common Tasks

### Install dependencies
```bash
pip install -r requirements.txt
```

### Test simple producer
```bash
python kafka_python_producer.py --config config.ini --topic test-topic
```

### Test simple consumer
```bash
python kafka_python_consumer.py --config config.ini --topic test-topic --group test-group
```

### Test encrypted producer
```bash
python confluent_kafka_encrypted_producer.py --config confluent_config.ini --topic test-encrypted
```

### Test encrypted consumer
```bash
python confluent_kafka_encrypted_consumer.py --config confluent_config.ini --topic test-encrypted --group test-group
```

### Update Avro schema
Edit `user.avsc` or `user_encrypted.avsc`. For encryption, add `"confluent:tags": ["PII"]` to fields requiring encryption.

## Encryption Rule Configuration

The encryption rule in `confluent_kafka_encrypted_producer.py` is defined as:

```python
Rule(
    "encrypt-pii",              # Rule name
    "",                         # Doc
    RuleKind.TRANSFORM,         # Rule kind
    RuleMode.WRITEREAD,         # Encrypt on write, decrypt on read
    "ENCRYPT",                  # Encryption type
    ["PII"],                    # Tags to encrypt
    RuleParams({
        "encrypt.kek.name": kek_name,
        "encrypt.kms.type": kms_type,
        "encrypt.kms.key.id": kms_key_id
    }),
    None,
    None,
    "ERROR,NONE",
    False,
)
```

Fields in the schema tagged with `"confluent:tags": ["PII"]` will be encrypted using the specified KMS.
