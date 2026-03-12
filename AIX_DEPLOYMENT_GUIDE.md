# AIX Deployment Guide - Hybrid CSFLE Approach

## Overview

This guide provides step-by-step instructions for deploying the hybrid Client-Side Field-Level Encryption (CSFLE) solution on IBM AIX systems. The solution uses Confluent's Schema Registry components for encryption/decryption with kafka-python for message transport.

**Tested and Verified:** This approach has been successfully tested on macOS/Linux. AIX deployment requires additional validation of the `cryptography` package.

---

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Pre-Deployment Validation](#pre-deployment-validation)
3. [Installation Methods](#installation-methods)
4. [Configuration](#configuration)
5. [Testing](#testing)
6. [Production Deployment](#production-deployment)
7. [Troubleshooting](#troubleshooting)
8. [Rollback Plan](#rollback-plan)

---

## Prerequisites

### System Requirements

- IBM AIX 7.1 or later
- Python 3.8 or later
- Network access to:
  - Confluent Cloud (Kafka bootstrap servers)
  - Confluent Schema Registry
  - Azure Key Vault (for encryption)
- Sufficient disk space: ~100MB for Python packages

### Access Requirements

- Confluent Cloud credentials:
  - Kafka API Key and Secret
  - Schema Registry API Key and Secret
- Azure Key Vault credentials:
  - Client ID
  - Client Secret
  - Tenant ID
  - Key Vault URL and Key ID

### Development System Requirements

You'll need a Linux system (or macOS) for extracting Python packages if Method 2 is required.

---

## Pre-Deployment Validation

**CRITICAL:** Before proceeding with full deployment, validate that required packages can be installed on AIX.

### Step 1: Test Python Availability

```bash
# Check Python version
python3 --version
# Should be 3.8 or later

# Check pip
pip3 --version
```

### Step 2: Test Critical Package Installation

```bash
# Create test directory
mkdir -p /tmp/aix-test
cd /tmp/aix-test

# Create virtual environment
python3 -m venv test-venv
source test-venv/bin/activate

# Test 1: Install kafka-python (should work - pure Python)
pip install kafka-python
python3 -c "import kafka; print('kafka-python: OK')"

# Test 2: Install fastavro (should work - pure Python)
pip install fastavro
python3 -c "import fastavro; print('fastavro: OK')"

# Test 3: Install tink (CRITICAL TEST #1 - C++ bindings required)
pip install tink
python3 -c "from tink.cc.pybind import tink_bindings; print('tink C++ bindings: OK')"

# Test 4: Install cryptography (CRITICAL TEST #2 - C bindings required)
pip install cryptography
python3 -c "import cryptography; print('cryptography: OK')"

# Deactivate
deactivate
```

**CRITICAL DEPENDENCIES:**

The hybrid CSFLE approach requires TWO packages with compiled extensions:

1. **`tink`** - Google's crypto library with C++ bindings (via pybind11)
   - Used by Confluent for field-level encryption operations
   - Requires `tink_bindings.so` to compile
   - NO pure Python fallback available

2. **`cryptography`** - OpenSSL bindings
   - Used by Azure SDK for authentication and TLS
   - Requires OpenSSL and C compiler
   - NO pure Python fallback available

**Decision Point:**

- ✅ **All tests pass (including tink and cryptography):** Proceed with Method 1 (Recommended)
- ❌ **Either tink OR cryptography fails:** Proceed with Method 2 (Manual extraction from Linux)
- ❌ **Both manual extraction and AIX compilation fail:** Hybrid approach NOT viable - see alternative architectures in AIX_CSFLE_OPTIONS.md

---

## Installation Methods

### Method 1: Direct Installation (Recommended if cryptography works)

This method attempts to install packages directly on AIX.

#### Step 1.1: Create Application Directory

```bash
# Create application directory
export APP_HOME=/opt/kafka-csfle
mkdir -p $APP_HOME
cd $APP_HOME

# Create virtual environment
python3 -m venv venv
source venv/bin/activate
```

#### Step 1.2: Install Dependencies

```bash
# Install kafka-python (AIX-compatible)
pip install kafka-python>=2.0.2

# Install fastavro
pip install fastavro>=1.9.7

# Install cryptography and dependencies
pip install cryptography

# Try installing confluent-kafka with schema-registry components
# This may fail due to librdkafka, but we'll extract what we need
pip install confluent-kafka[schema-registry,rules]>=2.6.1 || echo "Expected failure - proceed to manual extraction"
```

#### Step 1.3: Verify Installation

```bash
# Test basic imports
python3 << 'EOF'
try:
    import kafka
    print("✓ kafka-python installed")
except ImportError as e:
    print("✗ kafka-python failed:", e)

try:
    import fastavro
    print("✓ fastavro installed")
except ImportError as e:
    print("✗ fastavro failed:", e)

try:
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
    from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
    from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
    print("✓ Confluent Schema Registry components installed")
except ImportError as e:
    print("✗ Confluent components failed:", e)
    print("  Proceed to Method 2 for manual extraction")
EOF
```

**If all checks pass, skip to [Configuration](#configuration).**

**If Confluent components fail, proceed to Method 2.**

---

### Method 2: Manual Package Extraction

Use this method when `confluent-kafka` installation fails on AIX due to librdkafka compilation issues.

#### Step 2.1: Extract Packages on Linux System

On a Linux system (NOT AIX):

```bash
# Create extraction directory
mkdir -p /tmp/confluent-extract
cd /tmp/confluent-extract

# Install packages to local directory
pip install --target ./packages \
    confluent-kafka[schema-registry,rules]>=2.6.1 \
    requests \
    jsonschema \
    pyrsistent

# Create tarball with only Python packages (exclude compiled binaries)
tar -czf confluent-python-packages.tar.gz \
    --exclude="*.so" \
    --exclude="*.dylib" \
    --exclude="*.dll" \
    --exclude="*librdkafka*" \
    -C packages \
    confluent_kafka/schema_registry \
    confluent_kafka/serialization \
    confluent_kafka/avro \
    requests \
    jsonschema \
    pyrsistent \
    charset_normalizer \
    idna \
    urllib3 \
    certifi \
    attrs \
    rpds

# Verify tarball
tar -tzf confluent-python-packages.tar.gz | head -20
```

#### Step 2.2: Transfer to AIX

```bash
# On Linux system, copy to AIX
scp confluent-python-packages.tar.gz user@aix-host:/tmp/

# On AIX system
cd /tmp
tar -xzf confluent-python-packages.tar.gz
```

#### Step 2.3: Install on AIX

```bash
# On AIX system
cd $APP_HOME
source venv/bin/activate

# Install base dependencies first
pip install kafka-python>=2.0.2 fastavro>=1.9.7

# Copy extracted packages to site-packages
SITE_PACKAGES=$(python3 -c "import site; print(site.getsitepackages()[0])")
cp -r /tmp/confluent_kafka $SITE_PACKAGES/
cp -r /tmp/requests $SITE_PACKAGES/
cp -r /tmp/jsonschema $SITE_PACKAGES/
cp -r /tmp/pyrsistent $SITE_PACKAGES/
cp -r /tmp/charset_normalizer $SITE_PACKAGES/
cp -r /tmp/idna $SITE_PACKAGES/
cp -r /tmp/urllib3 $SITE_PACKAGES/
cp -r /tmp/certifi $SITE_PACKAGES/
cp -r /tmp/attrs $SITE_PACKAGES/
cp -r /tmp/rpds $SITE_PACKAGES/
```

#### Step 2.4: Verify Manual Installation

```bash
python3 << 'EOF'
import sys

try:
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
    from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
    from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
    from confluent_kafka.serialization import MessageField, SerializationContext
    print("✓ All Confluent Schema Registry components available")
except ImportError as e:
    print("✗ Import failed:", e)
    sys.exit(1)

try:
    import kafka
    import fastavro
    print("✓ kafka-python and fastavro available")
except ImportError as e:
    print("✗ Import failed:", e)
    sys.exit(1)

print("\n✓ SUCCESS: All required packages installed")
EOF
```

---

## Configuration

### Step 1: Deploy Application Files

```bash
cd $APP_HOME

# Create required directories
mkdir -p config schemas logs

# Copy application files (from your repository)
# You'll need to transfer these from your development system
```

**Files to transfer:**
- `hybrid_encrypted_producer.py`
- `hybrid_encrypted_consumer.py`
- `test_hybrid_producer.py` (for testing)
- `test_hybrid_consumer.py` (for testing)

### Step 2: Create Configuration File

```bash
cat > config/confluent_config.ini << 'EOF'
# Confluent Cloud Configuration with Encryption

[kafka]
# Confluent Cloud bootstrap server
bootstrap.servers=YOUR-CLUSTER.REGION.PROVIDER.confluent.cloud:9092

# SASL credentials (API Key and Secret)
sasl.username=YOUR_KAFKA_API_KEY
sasl.password=YOUR_KAFKA_API_SECRET

[schema_registry]
url=https://YOUR-SCHEMA-REGISTRY.REGION.PROVIDER.confluent.cloud

# Schema Registry credentials (API Key:Secret)
basic.auth.user.info=YOUR_SR_API_KEY:YOUR_SR_API_SECRET

[encryption]
# Key Encryption Key (KEK) name
kek.name=YOUR_KEK_NAME
kms.type=azure-kms
# Azure KMS key ID format: https://your-vault.vault.azure.net/keys/key-name/version
kms.key.id=YOUR_AZURE_KEY_VAULT_KEY_ID

# Optional: KMS credentials (can also be set via environment variables)
# Recommended: Use environment variables for production
[kms.credentials]
# Uncomment to use config file (NOT recommended for production)
# azure.client.id=YOUR_AZURE_CLIENT_ID
# azure.client.secret=YOUR_AZURE_CLIENT_SECRET
# azure.tenant.id=YOUR_AZURE_TENANT_ID
EOF

# Secure the configuration file
chmod 600 config/confluent_config.ini
```

### Step 3: Create Avro Schema

```bash
cat > schemas/user_encrypted.avsc << 'EOF'
{
  "type": "record",
  "name": "User",
  "namespace": "com.example",
  "fields": [
    {
      "name": "name",
      "type": "string"
    },
    {
      "name": "favorite_number",
      "type": "int"
    },
    {
      "name": "favorite_color",
      "type": "string"
    },
    {
      "name": "address",
      "type": "string",
      "confluent:tags": ["PII"]
    }
  ]
}
EOF
```

### Step 4: Set Environment Variables (Recommended for Production)

```bash
# Create environment file
cat > config/env.sh << 'EOF'
#!/bin/bash
# Azure Key Vault credentials - KEEP SECURE

export AZURE_CLIENT_ID="your-azure-client-id"
export AZURE_CLIENT_SECRET="your-azure-client-secret"
export AZURE_TENANT_ID="your-azure-tenant-id"

# Application home
export APP_HOME="/opt/kafka-csfle"
export PYTHONPATH="$APP_HOME:$PYTHONPATH"

# Logging
export LOG_LEVEL="INFO"
EOF

# Secure environment file
chmod 600 config/env.sh

# Source in your shell
source config/env.sh
```

### Step 5: Update Configuration Files

Edit the configuration files with your actual credentials:

```bash
vi config/confluent_config.ini
# Update all YOUR_* placeholders with actual values

vi config/env.sh
# Update Azure credentials
```

---

## Testing

### Test 1: Connection Test

```bash
cd $APP_HOME
source venv/bin/activate
source config/env.sh

# Test Kafka connection
python3 << 'EOF'
from kafka import KafkaProducer
import configparser

config = configparser.ConfigParser()
config.read('config/confluent_config.ini')

try:
    producer = KafkaProducer(
        bootstrap_servers=config['kafka']['bootstrap.servers'],
        security_protocol='SASL_SSL',
        sasl_mechanism='PLAIN',
        sasl_plain_username=config['kafka']['sasl.username'],
        sasl_plain_password=config['kafka']['sasl.password'],
        request_timeout_ms=10000
    )
    print("✓ Kafka connection successful")
    producer.close()
except Exception as e:
    print("✗ Kafka connection failed:", e)
EOF
```

### Test 2: Schema Registry Test

```bash
python3 << 'EOF'
from confluent_kafka.schema_registry import SchemaRegistryClient
import configparser

config = configparser.ConfigParser()
config.read('config/confluent_config.ini')

sr_conf = {
    'url': config['schema_registry']['url'],
    'basic.auth.user.info': config['schema_registry']['basic.auth.user.info']
}

try:
    client = SchemaRegistryClient(sr_conf)
    subjects = client.get_subjects()
    print("✓ Schema Registry connection successful")
    print(f"  Found {len(subjects)} subjects")
except Exception as e:
    print("✗ Schema Registry connection failed:", e)
EOF
```

### Test 3: Azure Key Vault Test

```bash
python3 << 'EOF'
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
import configparser
import os

# Register driver
AzureKmsDriver.register()

config = configparser.ConfigParser()
config.read('config/confluent_config.ini')

# This is a basic connectivity test
# Actual encryption will be tested in Test 4
print("✓ Azure KMS driver registered successfully")
print(f"  Key ID: {config['encryption']['kms.key.id']}")
EOF
```

### Test 4: End-to-End Hybrid Test

**Producer Test:**

```bash
# Run test producer
python3 test_hybrid_producer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-hybrid-topic

# Expected output:
# ✓ SUCCESS! Message produced to:
#   Topic: test-hybrid-topic
#   Partition: 0
#   Offset: X
#   The "address" field was encrypted before sending!
```

**Consumer Test:**

```bash
# Run test consumer (in another terminal or after producer)
python3 test_hybrid_consumer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-hybrid-topic \
    --group test-consumer-group

# Expected output:
# MESSAGE #1 RECEIVED
# ├─ Name: Alice Test
# ├─ Favorite Number: 42
# ├─ Favorite Color: blue
# └─ Address (DECRYPTED): 123 Secret Street, Encrypted City, EC 12345
# ✓ The encrypted address field was successfully decrypted!
```

---

## Production Deployment

### Production Checklist

- [ ] All tests pass successfully
- [ ] Configuration files secured (permissions 600)
- [ ] Credentials stored in environment variables (not config files)
- [ ] Monitoring and logging configured
- [ ] Error handling tested
- [ ] Backup and rollback plan documented
- [ ] Team trained on operations

### Deployment Scripts

Create wrapper scripts for production use:

**Producer Script:**

```bash
cat > bin/produce.sh << 'EOF'
#!/bin/bash
set -euo pipefail

# Load environment
APP_HOME="/opt/kafka-csfle"
source $APP_HOME/venv/bin/activate
source $APP_HOME/config/env.sh

# Run producer
python3 $APP_HOME/hybrid_encrypted_producer.py \
    --config $APP_HOME/config/confluent_config.ini \
    --schema $APP_HOME/schemas/user_encrypted.avsc \
    --topic "${TOPIC:-user-encrypted-topic}" \
    2>&1 | tee -a $APP_HOME/logs/producer.log
EOF

chmod +x bin/produce.sh
```

**Consumer Script:**

```bash
cat > bin/consume.sh << 'EOF'
#!/bin/bash
set -euo pipefail

# Load environment
APP_HOME="/opt/kafka-csfle"
source $APP_HOME/venv/bin/activate
source $APP_HOME/config/env.sh

# Run consumer
python3 $APP_HOME/hybrid_encrypted_consumer.py \
    --config $APP_HOME/config/confluent_config.ini \
    --schema $APP_HOME/schemas/user_encrypted.avsc \
    --topic "${TOPIC:-user-encrypted-topic}" \
    --group "${GROUP:-production-consumer-group}" \
    2>&1 | tee -a $APP_HOME/logs/consumer.log
EOF

chmod +x bin/consume.sh
```

### Systemd Service (if available on AIX)

Or create equivalent AIX service definition:

```bash
cat > /etc/systemd/system/kafka-csfle-consumer.service << 'EOF'
[Unit]
Description=Kafka CSFLE Consumer
After=network.target

[Service]
Type=simple
User=kafka-user
WorkingDirectory=/opt/kafka-csfle
ExecStart=/opt/kafka-csfle/bin/consume.sh
Restart=on-failure
RestartSec=10
StandardOutput=append:/opt/kafka-csfle/logs/consumer.log
StandardError=append:/opt/kafka-csfle/logs/consumer-error.log

[Install]
WantedBy=multi-user.target
EOF
```

### Monitoring

Add health checks to your applications:

```python
# Add to hybrid_encrypted_consumer.py
import time
import os

# Write heartbeat
def write_heartbeat():
    with open('/opt/kafka-csfle/logs/consumer.heartbeat', 'w') as f:
        f.write(str(time.time()))

# Call periodically in your consume loop
```

Monitor heartbeat externally:

```bash
# Check if consumer is alive (heartbeat < 60 seconds old)
cat > bin/check_health.sh << 'EOF'
#!/bin/bash
HEARTBEAT_FILE="/opt/kafka-csfle/logs/consumer.heartbeat"
if [ -f "$HEARTBEAT_FILE" ]; then
    AGE=$(($(date +%s) - $(cat $HEARTBEAT_FILE)))
    if [ $AGE -lt 60 ]; then
        echo "OK: Consumer alive (heartbeat ${AGE}s ago)"
        exit 0
    else
        echo "CRITICAL: Consumer stale (heartbeat ${AGE}s ago)"
        exit 2
    fi
else
    echo "CRITICAL: No heartbeat file"
    exit 2
fi
EOF

chmod +x bin/check_health.sh
```

---

## Troubleshooting

### Issue 1: Package Import Errors

**Symptom:**
```
ImportError: No module named 'confluent_kafka.schema_registry'
```

**Solution:**
```bash
# Verify installation
python3 -c "import sys; print(sys.path)"

# Check if modules exist
ls -la $APP_HOME/venv/lib/python*/site-packages/confluent_kafka/

# If missing, retry Method 2 (manual extraction)
```

### Issue 2: Cryptography Build Failures

**Symptom:**
```
error: command 'gcc' failed with exit status 1
```

**Solution:**
```bash
# Install development tools on AIX
# (Specific commands depend on AIX package manager)

# Or use Method 2 to extract pre-built packages from Linux
# Note: cryptography binaries must match Python version
```

### Issue 3: Kafka Connection Timeout

**Symptom:**
```
KafkaTimeoutError: Failed to update metadata after 60.0 secs
```

**Solutions:**
```bash
# Test network connectivity
ping pkc-XXXXX.region.provider.confluent.cloud

# Test port access
telnet pkc-XXXXX.region.provider.confluent.cloud 9092

# Verify credentials
# Check bootstrap.servers in config
# Check sasl.username and sasl.password
```

### Issue 4: Schema Registry Authentication Failed

**Symptom:**
```
HTTP Error 401: Unauthorized
```

**Solution:**
```bash
# Verify Schema Registry credentials
# Format: basic.auth.user.info=KEY:SECRET

# Test with curl
curl -u "YOUR_SR_KEY:YOUR_SR_SECRET" \
  https://your-sr.region.provider.confluent.cloud/subjects
```

### Issue 5: Azure Key Vault Authentication Failed

**Symptom:**
```
azure.core.exceptions.ClientAuthenticationError
```

**Solution:**
```bash
# Verify environment variables
echo $AZURE_CLIENT_ID
echo $AZURE_TENANT_ID
# Don't echo AZURE_CLIENT_SECRET (security)

# Test Azure authentication
python3 << 'EOF'
from azure.identity import ClientSecretCredential
import os

credential = ClientSecretCredential(
    tenant_id=os.environ['AZURE_TENANT_ID'],
    client_id=os.environ['AZURE_CLIENT_ID'],
    client_secret=os.environ['AZURE_CLIENT_SECRET']
)
token = credential.get_token("https://vault.azure.net/.default")
print("✓ Azure authentication successful")
EOF
```

### Issue 6: Encryption/Decryption Failures

**Symptom:**
```
Address field shows encrypted Base64 instead of plaintext
```

**Solution:**
```python
# Ensure consumer fetches schema from Schema Registry (not local file)
avro_deserializer = AvroDeserializer(
    schema_registry_client,
    None,  # ← IMPORTANT: None to fetch from Schema Registry
    dict_to_user,
    rule_conf=rule_conf
)
```

### Issue 7: Python Version Mismatch

**Symptom:**
```
SyntaxError: invalid syntax (pattern matching, walrus operators, etc.)
```

**Solution:**
```bash
# Verify Python version
python3 --version  # Should be 3.8+

# If too old, install newer Python or adjust code
```

---

## Rollback Plan

### Step 1: Stop Services

```bash
# Stop consumer
pkill -f hybrid_encrypted_consumer.py

# Or if using systemd
systemctl stop kafka-csfle-consumer
```

### Step 2: Backup Current Installation

```bash
# Before any changes, backup:
cd /opt
tar -czf kafka-csfle-backup-$(date +%Y%m%d-%H%M%S).tar.gz kafka-csfle/
```

### Step 3: Restore from Backup

```bash
# Remove current installation
rm -rf /opt/kafka-csfle

# Restore from backup
cd /opt
tar -xzf kafka-csfle-backup-YYYYMMDD-HHMMSS.tar.gz
```

### Step 4: Restart Services

```bash
# Restart consumer
/opt/kafka-csfle/bin/consume.sh &

# Or if using systemd
systemctl start kafka-csfle-consumer
```

---

## Performance Considerations

### Expected Overhead

- **Serialization:** ~1-2ms per message (Avro encoding)
- **Encryption:** ~5-10ms per message (Azure KMS call - first message, then cached)
- **Network:** ~10-50ms (Confluent Cloud latency)
- **Total:** ~15-60ms per message

### Optimization Tips

1. **Batch Processing:**
   ```python
   # Process messages in batches
   for messages in consumer.poll_batch(max_records=100):
       process_batch(messages)
   ```

2. **Connection Pooling:**
   - Reuse KafkaProducer/Consumer instances
   - Don't create new instances per message

3. **Async Processing:**
   - Use producer.send() without blocking
   - Call flush() periodically, not per message

4. **Key Caching:**
   - Azure KMS driver caches DEK (Data Encryption Key)
   - First encryption per KEK is slower, subsequent are fast

---

## Security Best Practices

1. **Credentials:**
   - ✅ Store in environment variables or secrets manager
   - ❌ Never commit credentials to version control
   - ✅ Use principle of least privilege for Kafka/Azure access

2. **File Permissions:**
   ```bash
   chmod 600 config/confluent_config.ini
   chmod 600 config/env.sh
   chmod 700 bin/*.sh
   ```

3. **Audit Logging:**
   - Log all encryption/decryption operations
   - Monitor failed authentication attempts
   - Alert on Schema Registry changes

4. **Key Rotation:**
   - Plan for KEK rotation in Azure Key Vault
   - Test rotation procedure in non-production
   - Document rotation process

---

## Support and Escalation

### Internal Support

1. Check logs: `/opt/kafka-csfle/logs/`
2. Review this guide's troubleshooting section
3. Contact your Kafka/Azure administrators

### External Support

- **Confluent Support:** https://support.confluent.io
- **Azure Support:** https://azure.microsoft.com/support/
- **GitHub Issues:** https://github.com/confluentinc/confluent-kafka-python/issues

### Debugging Information to Collect

When contacting support, provide:

```bash
# Generate debug bundle
cat > bin/collect_debug.sh << 'EOF'
#!/bin/bash
DEBUG_DIR=/tmp/kafka-csfle-debug-$(date +%Y%m%d-%H%M%S)
mkdir -p $DEBUG_DIR

# System info
uname -a > $DEBUG_DIR/system_info.txt
python3 --version >> $DEBUG_DIR/system_info.txt

# Package versions
pip list > $DEBUG_DIR/packages.txt

# Configuration (redact secrets)
sed 's/password=.*/password=***REDACTED***/g' \
    config/confluent_config.ini > $DEBUG_DIR/config_redacted.ini

# Logs (last 1000 lines)
tail -1000 logs/producer.log > $DEBUG_DIR/producer_recent.log 2>/dev/null || true
tail -1000 logs/consumer.log > $DEBUG_DIR/consumer_recent.log 2>/dev/null || true

# Create tarball
tar -czf $DEBUG_DIR.tar.gz -C /tmp $(basename $DEBUG_DIR)
echo "Debug bundle created: $DEBUG_DIR.tar.gz"
EOF

chmod +x bin/collect_debug.sh
```

---

## Appendix A: Complete Installation Script

```bash
#!/bin/bash
# Complete AIX installation script
# WARNING: Review and customize before running

set -euo pipefail

APP_HOME="/opt/kafka-csfle"
PYTHON_CMD="python3"

echo "=== Kafka CSFLE Hybrid Deployment for AIX ==="
echo "App Home: $APP_HOME"

# Create directories
echo "[1/8] Creating directory structure..."
mkdir -p $APP_HOME/{config,schemas,logs,bin}

# Create virtual environment
echo "[2/8] Creating virtual environment..."
cd $APP_HOME
$PYTHON_CMD -m venv venv
source venv/bin/activate

# Install base packages
echo "[3/8] Installing base packages..."
pip install --upgrade pip
pip install kafka-python>=2.0.2 fastavro>=1.9.7

# Try confluent-kafka
echo "[4/8] Attempting confluent-kafka installation..."
if ! pip install confluent-kafka[schema-registry,rules]>=2.6.1; then
    echo "WARNING: confluent-kafka installation failed"
    echo "You must use Method 2 (manual extraction) from the deployment guide"
fi

# Verify installation
echo "[5/8] Verifying installation..."
$PYTHON_CMD << 'EOF'
import sys
errors = []

try:
    import kafka
    print("✓ kafka-python")
except ImportError:
    errors.append("kafka-python")

try:
    import fastavro
    print("✓ fastavro")
except ImportError:
    errors.append("fastavro")

try:
    from confluent_kafka.schema_registry import SchemaRegistryClient
    print("✓ confluent-kafka schema registry")
except ImportError:
    errors.append("confluent-kafka schema registry (use manual extraction)")

if errors:
    print("\n✗ Missing packages:", ", ".join(errors))
    sys.exit(1)
else:
    print("\n✓ All packages installed successfully")
EOF

echo "[6/8] Creating configuration templates..."
# Configuration templates created above

echo "[7/8] Setting permissions..."
chmod 700 $APP_HOME/bin
chmod 600 $APP_HOME/config/*

echo "[8/8] Installation complete!"
echo ""
echo "Next steps:"
echo "1. Copy application files to $APP_HOME"
echo "2. Edit config/confluent_config.ini with your credentials"
echo "3. Edit config/env.sh with Azure credentials"
echo "4. Run tests: $APP_HOME/bin/test_*.sh"
echo "5. Start production: $APP_HOME/bin/consume.sh"
echo ""
echo "See AIX_DEPLOYMENT_GUIDE.md for detailed instructions"
```

---

## Appendix B: Quick Reference Commands

```bash
# Activate environment
source /opt/kafka-csfle/venv/bin/activate
source /opt/kafka-csfle/config/env.sh

# Run producer
python3 /opt/kafka-csfle/hybrid_encrypted_producer.py \
  --config /opt/kafka-csfle/config/confluent_config.ini \
  --schema /opt/kafka-csfle/schemas/user_encrypted.avsc \
  --topic my-topic

# Run consumer
python3 /opt/kafka-csfle/hybrid_encrypted_consumer.py \
  --config /opt/kafka-csfle/config/confluent_config.ini \
  --schema /opt/kafka-csfle/schemas/user_encrypted.avsc \
  --topic my-topic \
  --group my-consumer-group

# Check logs
tail -f /opt/kafka-csfle/logs/consumer.log

# Test connection
python3 -c "from kafka import KafkaProducer; print('OK')"

# Verify packages
pip list | grep -E '(kafka|confluent|fastavro)'
```

---

## Document History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-03-06 | Claude Code | Initial deployment guide |

---

**END OF DEPLOYMENT GUIDE**
