# Quick Start Guide - AIX Hybrid CSFLE

## 🎯 What is This?

A solution for using **Client-Side Field-Level Encryption (CSFLE)** with Kafka on IBM AIX, where the standard Confluent client doesn't work.

**Architecture:**
- **Encryption/Decryption:** Confluent Schema Registry components (Python-only)
- **Kafka Transport:** kafka-python (AIX-compatible)
- **Key Management:** Azure Key Vault

---

## ✅ Pre-Flight Checklist

Before starting, verify you have:

- [ ] **Python 3.8+** on AIX
- [ ] **Confluent Cloud** credentials (Kafka + Schema Registry)
- [ ] **Azure Key Vault** credentials (Client ID, Secret, Tenant ID)
- [ ] **Network access** to Confluent Cloud and Azure
- [ ] **Linux system** for package extraction (if direct install fails)

---

## 🚀 5-Minute Test

### Step 1: Test Critical Packages

```bash
# CRITICAL TEST #1: tink (C++ bindings for CSFLE encryption)
pip install tink
python3 -c "from tink.cc.pybind import tink_bindings; print('tink: OK')"

# CRITICAL TEST #2: cryptography (C bindings for Azure auth/TLS)
pip install cryptography
python3 -c "import cryptography; print('cryptography: OK')"
```

**Result:**
- ✅ **Both work:** You can proceed with direct installation
- ⚠️ **One or both fail:** You need manual package extraction (see full guide)
- ❌ **Manual extraction also fails:** Hybrid approach NOT viable on this AIX system

### Step 2: Install Base Packages

```bash
# Create virtual environment
python3 -m venv /tmp/kafka-test
source /tmp/kafka-test/bin/activate

# Install packages
pip install kafka-python fastavro

# Try confluent-kafka (may fail on AIX - that's OK)
pip install confluent-kafka[schema-registry,rules] || echo "Expected - see manual extraction"
```

### Step 3: Test Connection

```bash
# Test kafka-python works
python3 << 'EOF'
from kafka import KafkaProducer
print("kafka-python: OK")
EOF
```

---

## 📦 Two Installation Paths

### Path A: Direct Install (If cryptography works)

```bash
cd /opt/kafka-csfle
python3 -m venv venv
source venv/bin/activate
pip install kafka-python fastavro confluent-kafka[schema-registry,rules]
```

**When to use:** Cryptography package installs successfully on AIX

### Path B: Manual Extraction (If direct install fails)

**On Linux system:**
```bash
pip install --target ./packages confluent-kafka[schema-registry,rules]
tar -czf confluent-python.tar.gz -C packages \
    --exclude="*.so" --exclude="*librdkafka*" \
    confluent_kafka/schema_registry confluent_kafka/serialization
scp confluent-python.tar.gz aix-host:/tmp/
```

**On AIX system:**
```bash
cd /opt/kafka-csfle
source venv/bin/activate
pip install kafka-python fastavro
tar -xzf /tmp/confluent-python.tar.gz -C venv/lib/python*/site-packages/
```

**When to use:** Direct installation of confluent-kafka fails

---

## 🔧 Configuration (2 Minutes)

### Create Config File

```bash
mkdir -p /opt/kafka-csfle/config
cat > /opt/kafka-csfle/config/confluent_config.ini << 'EOF'
[kafka]
bootstrap.servers=YOUR-CLUSTER.region.provider.confluent.cloud:9092
sasl.username=YOUR_KAFKA_API_KEY
sasl.password=YOUR_KAFKA_API_SECRET

[schema_registry]
url=https://YOUR-SR.region.provider.confluent.cloud
basic.auth.user.info=YOUR_SR_KEY:YOUR_SR_SECRET

[encryption]
kek.name=your-kek-name
kms.type=azure-kms
kms.key.id=https://your-vault.vault.azure.net/keys/key-name/version

[kms.credentials]
azure.client.id=YOUR_CLIENT_ID
azure.client.secret=YOUR_CLIENT_SECRET
azure.tenant.id=YOUR_TENANT_ID
EOF

# Secure it
chmod 600 /opt/kafka-csfle/config/confluent_config.ini
```

### Create Schema

```bash
cat > /opt/kafka-csfle/schemas/user_encrypted.avsc << 'EOF'
{
  "type": "record",
  "name": "User",
  "namespace": "com.example",
  "fields": [
    {"name": "name", "type": "string"},
    {"name": "favorite_number", "type": "int"},
    {"name": "favorite_color", "type": "string"},
    {"name": "address", "type": "string", "confluent:tags": ["PII"]}
  ]
}
EOF
```

**Note:** Fields tagged with `"confluent:tags": ["PII"]` are automatically encrypted

---

## 🧪 Quick Test

### Run Test Producer

```bash
cd /opt/kafka-csfle
source venv/bin/activate

python3 test_hybrid_producer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-topic
```

**Expected output:**
```
✓ SUCCESS! Message produced to:
  Topic: test-topic
  The "address" field was encrypted before sending!
```

### Run Test Consumer

```bash
python3 test_hybrid_consumer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-topic \
    --group test-group
```

**Expected output:**
```
MESSAGE #1 RECEIVED
├─ Name: Alice Test
├─ Favorite Number: 42
├─ Favorite Color: blue
└─ Address (DECRYPTED): 123 Secret Street, Encrypted City, EC 12345
✓ The encrypted address field was successfully decrypted!
```

---

## 💡 Key Concepts

### How It Works

```
┌─────────────────────────────────────────────┐
│ PRODUCER                                    │
├─────────────────────────────────────────────┤
│ 1. Create Python object                     │
│ 2. AvroSerializer (Confluent)               │
│    - Identifies PII fields from schema      │
│    - Encrypts using Azure Key Vault         │
│    - Serializes to Avro bytes               │
│ 3. KafkaProducer (kafka-python)             │
│    - Sends encrypted bytes to Kafka         │
└─────────────────────────────────────────────┘
                     │
                     ▼
              Confluent Cloud
                     │
                     ▼
┌─────────────────────────────────────────────┐
│ CONSUMER                                    │
├─────────────────────────────────────────────┤
│ 1. KafkaConsumer (kafka-python)             │
│    - Receives encrypted bytes from Kafka    │
│ 2. AvroDeserializer (Confluent)             │
│    - Fetches schema from Schema Registry    │
│    - Identifies encrypted PII fields        │
│    - Decrypts using Azure Key Vault         │
│    - Returns decrypted Python object        │
└─────────────────────────────────────────────┘
```

### What Gets Encrypted

Only fields tagged in the schema:
```json
{
  "name": "address",
  "type": "string",
  "confluent:tags": ["PII"]  ← This marks it for encryption
}
```

### Dependencies

| Package | Purpose | AIX Compatible? |
|---------|---------|----------------|
| `kafka-python` | Kafka transport | ✅ Yes (pure Python) |
| `fastavro` | Avro serialization | ✅ Yes (pure Python) |
| `confluent-kafka` Schema Registry | Encryption/decryption | ⚠️ Needs manual extraction |
| `tink` | CSFLE crypto operations | ❌ **C++ bindings - MUST compile** |
| `cryptography` | Azure auth/TLS | ❌ **C bindings - MUST compile** |
| `protobuf` | For tink | ✅ Yes (pure Python) |
| `azure-identity` | Azure authentication | ✅ Yes (pure Python) |

---

## 🐛 Common Issues

### Issue: "No module named 'confluent_kafka'"

**Fix:**
```bash
# Use manual extraction (Path B above)
# Copy packages from Linux to AIX
```

### Issue: "KafkaTimeoutError"

**Fix:**
```bash
# Check network connectivity
telnet your-cluster.confluent.cloud 9092

# Verify credentials in config file
```

### Issue: "HTTP Error 401" (Schema Registry)

**Fix:**
```bash
# Verify Schema Registry credentials
# Format: basic.auth.user.info=KEY:SECRET
```

### Issue: Address field still encrypted (Base64 string)

**Fix:**
```python
# Consumer must fetch schema from Schema Registry
avro_deserializer = AvroDeserializer(
    schema_registry_client,
    None,  # ← IMPORTANT: None = fetch from Schema Registry
    dict_to_user,
    rule_conf=rule_conf
)
```

---

## 🔒 Security Best Practices

1. **Never commit credentials:**
   ```bash
   # Add to .gitignore
   echo "config/confluent_config.ini" >> .gitignore
   echo "config/env.sh" >> .gitignore
   ```

2. **Use environment variables:**
   ```bash
   export AZURE_CLIENT_ID="..."
   export AZURE_CLIENT_SECRET="..."
   export AZURE_TENANT_ID="..."
   ```

3. **Secure config files:**
   ```bash
   chmod 600 config/*.ini
   chmod 600 config/*.sh
   ```

4. **Rotate keys regularly:**
   - Azure Key Vault keys
   - Kafka API keys
   - Schema Registry keys

---

## 📚 Next Steps

- [ ] Read full deployment guide: `AIX_DEPLOYMENT_GUIDE.md`
- [ ] Review architecture options: `AIX_CSFLE_OPTIONS.md`
- [ ] Test on non-production AIX system
- [ ] Plan production deployment
- [ ] Set up monitoring and alerting
- [ ] Document runbooks for operations team

---

## 📞 Support

### Documentation
- Full Deployment Guide: `AIX_DEPLOYMENT_GUIDE.md`
- Architecture Options: `AIX_CSFLE_OPTIONS.md`
- Application Code: `hybrid_encrypted_producer.py`, `hybrid_encrypted_consumer.py`

### External Resources
- Confluent Docs: https://docs.confluent.io
- Azure Key Vault: https://docs.microsoft.com/azure/key-vault
- kafka-python: https://kafka-python.readthedocs.io

---

## ⚡ Cheat Sheet

```bash
# Activate environment
source /opt/kafka-csfle/venv/bin/activate

# Run producer
python3 hybrid_encrypted_producer.py \
  --config config/confluent_config.ini \
  --schema schemas/user_encrypted.avsc \
  --topic my-topic

# Run consumer
python3 hybrid_encrypted_consumer.py \
  --config config/confluent_config.ini \
  --schema schemas/user_encrypted.avsc \
  --topic my-topic \
  --group my-group

# Check logs
tail -f logs/consumer.log

# Test packages
python3 -c "from confluent_kafka.schema_registry import SchemaRegistryClient; print('OK')"
```

---

**Version:** 1.0
**Last Updated:** 2026-03-06
**Tested On:** macOS, Linux (AIX validation required)
