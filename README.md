# Fastavro Kafka Producer and Consumer Examples

This repository contains two examples of Kafka producers and consumers for Confluent Cloud:

1. **kafka-python with fastavro** - Simple producer and consumer using kafka-python and fastavro
2. **confluent-kafka-python with encryption** - Advanced producer and consumer with field-level encryption/decryption using Schema Registry and Azure Key Vault

## Prerequisites

- Python 3.7-3.12 (kafka-python doesn't support Python 3.13+)
- Confluent Cloud account with a Kafka cluster
- Schema Registry (for the encryption example)
- Azure Key Vault for encryption

## Installation

1. Install dependencies:

```bash
# kafka_python doesn't support later than 3.12
python3.12 -m venv ./venv
source ./venv/bin/activate
pip install -r requirements.txt
```

## Example 1: kafka-python with fastavro

A simple producer that publishes Avro-serialized messages to Confluent Cloud.

### Setup

1. Copy the configuration template:

```bash
cp config.ini.example config.ini
```

2. Edit `config.ini` with your Confluent Cloud credentials:
   - Bootstrap servers
   - SASL username (API Key)
   - SASL password (API Secret)

### Usage

#### Producer

```bash
python kafka_python_producer.py \
  --config config.ini \
  --schema user.avsc \
  --topic user-topic
```

**Interactive prompts:**
- Enter name
- Enter address
- Enter favorite number
- Enter favorite color

The producer will serialize the data using Avro and publish to the specified topic.

#### Consumer

```bash
python kafka_python_consumer.py \
  --config config.ini \
  --schema user.avsc \
  --topic user-topic \
  --group my-consumer-group
```

The consumer will:
- Connect to the topic and start consuming from the earliest offset
- Deserialize Avro messages using fastavro
- Print each received record to the console
- Use consumer groups for scalability

### Architecture

- **kafka-python**: Kafka client library
- **fastavro**: Avro serialization (schemaless writer)
- **SASL_SSL**: Security protocol for Confluent Cloud
- **Schema**: `user.avsc` defines the record structure

## Example 2: confluent-kafka-python with Encryption

An advanced producer that demonstrates field-level encryption using Schema Registry rules.

### Setup

1. Copy the configuration template:

```bash
cp confluent_config.ini.example confluent_config.ini
```

2. Edit `confluent_config.ini` with:
   - Kafka bootstrap servers and credentials
   - Schema Registry URL and credentials
   - Azure Key Vault configuration (KEK name, key ID)
   - Optional: Azure credentials (or use environment variables)

### Azure Key Vault Configuration

Set environment variables (recommended):
```bash
export AZURE_CLIENT_ID=your_client_id
export AZURE_CLIENT_SECRET=your_client_secret
export AZURE_TENANT_ID=your_tenant_id
```

Or add to `[kms.credentials]` section in config file (less secure):
```ini
[kms.credentials]
azure.client.id = your_client_id
azure.client.secret = your_client_secret
azure.tenant.id = your_tenant_id
```

### Usage

#### Producer

```bash
python confluent_kafka_encrypted_producer.py \
  --config confluent_config.ini \
  --schema user_encrypted.avsc \
  --topic user-encrypted-topic
```

**Interactive prompts:**
- Enter name (not encrypted)
- Enter address (encrypted - tagged as PII)
- Enter favorite number (not encrypted)
- Enter favorite color (not encrypted)

#### Consumer

```bash
python confluent_kafka_encrypted_consumer.py \
  --config confluent_config.ini \
  --schema user_encrypted.avsc \
  --topic user-encrypted-topic \
  --group my-encrypted-consumer-group
```

The consumer will:
- Connect to the topic and start consuming from the earliest offset
- Retrieve the schema (with encryption rules) from Schema Registry
- Automatically decrypt fields tagged as PII using Azure Key Vault
- Print each received record with decrypted values to the console

### How Encryption Works

1. **Schema Tags**: The `address` field in `user_encrypted.avsc` is tagged with `"confluent:tags": ["PII"]`
2. **Encryption Rule**: A rule is registered in Schema Registry that encrypts all fields tagged as "PII"
3. **Azure Key Vault Integration**: The encryption uses Azure Key Vault to manage encryption keys
4. **Transparent Encryption**: Fields are encrypted during serialization and decrypted during deserialization

### Architecture

- **confluent-kafka-python**: Official Confluent Kafka client
- **Schema Registry**: Stores schemas and encryption rules
- **Azure Key Vault**: Key management service for encryption/decryption
- **Field Encryption Executor**: Handles encryption/decryption based on schema tags
- **Rule Engine**: WRITEREAD mode encrypts on write, decrypts on read

## Project Structure

```
.
├── kafka_python_producer.py                    # Simple producer (kafka-python + fastavro)
├── kafka_python_consumer.py                    # Simple consumer (kafka-python + fastavro)
├── confluent_kafka_encrypted_producer.py       # Encrypted producer (confluent-kafka)
├── confluent_kafka_encrypted_consumer.py       # Encrypted consumer (confluent-kafka)
├── user.avsc                                   # Avro schema (simple)
├── user_encrypted.avsc                         # Avro schema with PII tags
├── config.ini.example                          # Configuration template (kafka-python)
├── confluent_config.ini.example                # Configuration template (confluent-kafka)
├── requirements.txt                            # Python dependencies
└── README.md                                   # This file
```

## Security Notes

- Never commit `config.ini` or `confluent_config.ini` to version control
- Use environment variables for Azure credentials in production
- Rotate API keys and secrets regularly
- Use Managed Identities when running on Azure instead of static credentials
- The encryption example uses field-level encryption - only tagged fields are encrypted

## Troubleshooting

### Connection Issues

- Verify bootstrap server URL and port (9092 for Confluent Cloud)
- Check that API keys are correct and have proper ACLs
- Ensure network connectivity to Confluent Cloud

### Schema Registry Issues

- Verify Schema Registry URL and credentials
- Check that the schema is compatible with existing versions
- Ensure the subject naming strategy matches your configuration

### Encryption Issues

- Verify Azure Key Vault credentials and permissions
- Check that the Key ID is correct and accessible
- Ensure the KEK name matches your Azure Key Vault key
- Verify the service principal has appropriate RBAC roles (Key Vault Crypto Officer, Key Vault Crypto User)
- Review Azure KMS driver logs for detailed error messages

## References

- [kafka-python documentation](https://kafka-python.readthedocs.io/)
- [fastavro documentation](https://fastavro.readthedocs.io/)
- [confluent-kafka-python documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Schema Registry encryption](https://docs.confluent.io/platform/current/schema-registry/fundamentals/data-contracts.html#field-level-encryption)
- [Confluent encryption example](https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/avro_producer_encryption.py)
