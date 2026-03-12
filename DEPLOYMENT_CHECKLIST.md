# AIX CSFLE Deployment Checklist

**Project:** Hybrid CSFLE for IBM AIX
**Date:** _______________
**Deployed By:** _______________
**System:** _______________

---

## Pre-Deployment Validation

### System Requirements
- [ ] AIX 7.1 or later verified
- [ ] Python 3.8+ installed and accessible
- [ ] pip3 installed and working
- [ ] ~100MB disk space available at /opt
- [ ] Required network ports open (9092, 443)

### Connectivity Tests
- [ ] Can ping Confluent Cloud bootstrap server
- [ ] Can ping Schema Registry URL
- [ ] Can ping Azure Key Vault (vault.azure.net)
- [ ] Port 9092 accessible (Kafka)
- [ ] Port 443 accessible (Schema Registry, Azure)

### Credentials Available
- [ ] Confluent Cloud Kafka API Key
- [ ] Confluent Cloud Kafka API Secret
- [ ] Schema Registry API Key
- [ ] Schema Registry API Secret
- [ ] Azure Client ID
- [ ] Azure Client Secret
- [ ] Azure Tenant ID
- [ ] Azure Key Vault URL
- [ ] Azure Key Vault Key ID

### Critical Package Test
```bash
# Run these FIRST - determines which installation method to use
# BOTH are required for CSFLE to work

# Test 1: tink (C++ bindings for encryption)
pip install tink
python3 -c "from tink.cc.pybind import tink_bindings; print('tink: OK')"

# Test 2: cryptography (C bindings for Azure/TLS)
pip install cryptography
python3 -c "import cryptography; print('cryptography: OK')"
```

- [ ] ✅ BOTH tink and cryptography installed successfully → Use Method 1 (Direct Install)
- [ ] ❌ One or both failed → Use Method 2 (Manual Extraction)
- [ ] ❌ Manual extraction also fails → Hybrid approach NOT viable on this AIX system

---

## Method 1: Direct Installation

**Use if cryptography package installed successfully**

### Step 1: Create Application Directory
```bash
export APP_HOME=/opt/kafka-csfle
mkdir -p $APP_HOME
cd $APP_HOME
```
- [ ] Directory created
- [ ] Permissions correct (owner can write)

### Step 2: Create Virtual Environment
```bash
python3 -m venv venv
source venv/bin/activate
```
- [ ] Virtual environment created
- [ ] Activation successful (prompt changed)

### Step 3: Install Packages
```bash
pip install --upgrade pip
pip install kafka-python>=2.0.2
pip install fastavro>=1.9.7
pip install confluent-kafka[schema-registry,rules]>=2.6.1 || echo "See Method 2"
```
- [ ] pip upgraded
- [ ] kafka-python installed
- [ ] fastavro installed
- [ ] confluent-kafka installed (or noted for Method 2)

### Step 4: Verify Installation
```bash
python3 << 'EOF'
import kafka
import fastavro
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
print("All packages OK")
EOF
```
- [ ] All imports successful
- [ ] No errors displayed

**If verification fails, proceed to Method 2**

---

## Method 2: Manual Package Extraction

**Use if confluent-kafka installation failed**

### On Linux System (NOT AIX)

#### Step 1: Extract Packages
```bash
mkdir -p /tmp/confluent-extract
cd /tmp/confluent-extract
pip install --target ./packages confluent-kafka[schema-registry,rules]>=2.6.1
```
- [ ] Extraction directory created
- [ ] Packages downloaded successfully

#### Step 2: Create Tarball
```bash
tar -czf confluent-python-packages.tar.gz \
    --exclude="*.so" \
    --exclude="*.dylib" \
    --exclude="*librdkafka*" \
    -C packages \
    confluent_kafka/schema_registry \
    confluent_kafka/serialization \
    confluent_kafka/avro \
    requests jsonschema pyrsistent charset_normalizer \
    idna urllib3 certifi attrs rpds
```
- [ ] Tarball created
- [ ] Size reasonable (~10-20MB)

#### Step 3: Transfer to AIX
```bash
scp confluent-python-packages.tar.gz user@aix-host:/tmp/
```
- [ ] File transferred successfully
- [ ] File exists on AIX at /tmp/

### On AIX System

#### Step 4: Install Base Packages
```bash
cd $APP_HOME
source venv/bin/activate
pip install kafka-python>=2.0.2 fastavro>=1.9.7
```
- [ ] Virtual environment activated
- [ ] Base packages installed

#### Step 5: Extract Confluent Packages
```bash
SITE_PACKAGES=$(python3 -c "import site; print(site.getsitepackages()[0])")
cd /tmp
tar -xzf confluent-python-packages.tar.gz
cp -r confluent_kafka $SITE_PACKAGES/
cp -r requests $SITE_PACKAGES/
cp -r jsonschema $SITE_PACKAGES/
cp -r pyrsistent $SITE_PACKAGES/
cp -r charset_normalizer $SITE_PACKAGES/
cp -r idna $SITE_PACKAGES/
cp -r urllib3 $SITE_PACKAGES/
cp -r certifi $SITE_PACKAGES/
cp -r attrs $SITE_PACKAGES/
cp -r rpds $SITE_PACKAGES/ || echo "Optional"
```
- [ ] Site-packages location identified
- [ ] Packages extracted
- [ ] Packages copied successfully

#### Step 6: Verify Manual Installation
```bash
python3 << 'EOF'
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
print("Confluent packages OK")
EOF
```
- [ ] Import successful
- [ ] No errors

---

## Configuration (Both Methods)

### Step 1: Deploy Application Files
```bash
cd $APP_HOME
# Transfer these files to $APP_HOME
```
- [ ] `hybrid_encrypted_producer.py` copied
- [ ] `hybrid_encrypted_consumer.py` copied
- [ ] `test_hybrid_producer.py` copied
- [ ] `test_hybrid_consumer.py` copied

### Step 2: Create Directory Structure
```bash
mkdir -p $APP_HOME/{config,schemas,logs,bin}
```
- [ ] Directories created

### Step 3: Create Configuration File
```bash
cat > config/confluent_config.ini << 'EOF'
[kafka]
bootstrap.servers=YOUR-CLUSTER.REGION.PROVIDER.confluent.cloud:9092
sasl.username=YOUR_KAFKA_API_KEY
sasl.password=YOUR_KAFKA_API_SECRET

[schema_registry]
url=https://YOUR-SR.REGION.PROVIDER.confluent.cloud
basic.auth.user.info=YOUR_SR_KEY:YOUR_SR_SECRET

[encryption]
kek.name=YOUR_KEK_NAME
kms.type=azure-kms
kms.key.id=YOUR_AZURE_KEY_VAULT_KEY_ID

[kms.credentials]
azure.client.id=YOUR_AZURE_CLIENT_ID
azure.client.secret=YOUR_AZURE_CLIENT_SECRET
azure.tenant.id=YOUR_AZURE_TENANT_ID
EOF
```
- [ ] File created
- [ ] All placeholders replaced with actual values
- [ ] No placeholder text (YOUR_*) remaining

### Step 4: Secure Configuration
```bash
chmod 600 config/confluent_config.ini
```
- [ ] Permissions set to 600

### Step 5: Create Schema File
```bash
cat > schemas/user_encrypted.avsc << 'EOF'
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
- [ ] Schema file created
- [ ] PII tag present on sensitive field

---

## Testing

### Test 1: Kafka Connection
```bash
cd $APP_HOME
source venv/bin/activate
python3 << 'EOF'
from kafka import KafkaProducer
import configparser
config = configparser.ConfigParser()
config.read('config/confluent_config.ini')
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
EOF
```
- [ ] Connection successful
- [ ] No timeout errors

### Test 2: Schema Registry Connection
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
client = SchemaRegistryClient(sr_conf)
print(f"✓ Schema Registry connection successful")
EOF
```
- [ ] Connection successful
- [ ] No authentication errors

### Test 3: Producer Test
```bash
python3 test_hybrid_producer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-hybrid-deployment
```
- [ ] All 7 steps completed successfully
- [ ] Message produced successfully
- [ ] "address field was encrypted" message shown
- [ ] No errors in output

### Test 4: Consumer Test
```bash
python3 test_hybrid_consumer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-hybrid-deployment \
    --group test-deployment-group
```
- [ ] All 6 steps completed successfully
- [ ] Message received
- [ ] Address field decrypted (shows plaintext, not Base64)
- [ ] No errors in output

### Test 5: Interoperability Test (Optional)
```bash
# On a system with standard confluent-kafka-python
python3 confluent_kafka_encrypted_consumer.py \
    --config config/confluent_config.ini \
    --schema schemas/user_encrypted.avsc \
    --topic test-hybrid-deployment \
    --group standard-consumer-group
```
- [ ] Standard consumer can read hybrid producer messages
- [ ] Decryption works correctly

---

## Production Deployment

### Step 1: Create Wrapper Scripts
```bash
cat > bin/produce.sh << 'EOF'
#!/bin/bash
set -euo pipefail
APP_HOME="/opt/kafka-csfle"
source $APP_HOME/venv/bin/activate
python3 $APP_HOME/hybrid_encrypted_producer.py \
    --config $APP_HOME/config/confluent_config.ini \
    --schema $APP_HOME/schemas/user_encrypted.avsc \
    --topic "${TOPIC:-user-encrypted-topic}" \
    2>&1 | tee -a $APP_HOME/logs/producer.log
EOF

chmod +x bin/produce.sh
```
- [ ] Producer script created
- [ ] Execute permission set

```bash
cat > bin/consume.sh << 'EOF'
#!/bin/bash
set -euo pipefail
APP_HOME="/opt/kafka-csfle"
source $APP_HOME/venv/bin/activate
python3 $APP_HOME/hybrid_encrypted_consumer.py \
    --config $APP_HOME/config/confluent_config.ini \
    --schema $APP_HOME/schemas/user_encrypted.avsc \
    --topic "${TOPIC:-user-encrypted-topic}" \
    --group "${GROUP:-production-consumer-group}" \
    2>&1 | tee -a $APP_HOME/logs/consumer.log
EOF

chmod +x bin/consume.sh
```
- [ ] Consumer script created
- [ ] Execute permission set

### Step 2: Test Production Scripts
```bash
# Test producer wrapper
TOPIC=test-wrapper ./bin/produce.sh
```
- [ ] Producer script executes
- [ ] Logs written to logs/producer.log

```bash
# Test consumer wrapper (in another terminal)
TOPIC=test-wrapper GROUP=test-wrapper-group ./bin/consume.sh
```
- [ ] Consumer script executes
- [ ] Logs written to logs/consumer.log
- [ ] Messages received and decrypted

### Step 3: Set Up Monitoring (Optional)
```bash
# Create health check script
cat > bin/check_health.sh << 'EOF'
#!/bin/bash
HEARTBEAT_FILE="/opt/kafka-csfle/logs/consumer.heartbeat"
if [ -f "$HEARTBEAT_FILE" ]; then
    AGE=$(($(date +%s) - $(cat $HEARTBEAT_FILE)))
    if [ $AGE -lt 60 ]; then
        echo "OK: Consumer alive"
        exit 0
    fi
fi
echo "CRITICAL: Consumer not responding"
exit 2
EOF

chmod +x bin/check_health.sh
```
- [ ] Health check script created
- [ ] Tested and working

---

## Post-Deployment

### Verification
- [ ] Producer running in production
- [ ] Consumer running in production
- [ ] Messages flowing correctly
- [ ] Logs being written
- [ ] No errors in logs
- [ ] Performance acceptable (<100ms p99)

### Documentation
- [ ] Deployment notes documented
- [ ] Configuration backed up
- [ ] Credentials stored securely
- [ ] Team trained on operations
- [ ] Runbooks created

### Monitoring
- [ ] Log rotation configured
- [ ] Alerting set up
- [ ] Health checks scheduled
- [ ] Performance baseline established

---

## Rollback Plan

### Before Changes
- [ ] Backup created: `tar -czf /opt/kafka-csfle-backup-$(date +%Y%m%d).tar.gz /opt/kafka-csfle`
- [ ] Backup location: _______________

### If Rollback Needed
```bash
# Stop services
pkill -f hybrid_encrypted

# Remove current installation
rm -rf /opt/kafka-csfle

# Restore from backup
cd /opt
tar -xzf kafka-csfle-backup-YYYYMMDD.tar.gz

# Restart services
/opt/kafka-csfle/bin/consume.sh &
```
- [ ] Rollback procedure tested
- [ ] Team knows rollback process

---

## Sign-Off

### Deployment Team

**Deployed By:** _______________
**Date:** _______________
**Signature:** _______________

### Verification

**Verified By:** _______________
**Date:** _______________
**Signature:** _______________

### Notes

________________________________________________________________

________________________________________________________________

________________________________________________________________

________________________________________________________________

---

## Quick Reference

### Start Consumer
```bash
cd /opt/kafka-csfle
source venv/bin/activate
./bin/consume.sh
```

### Check Logs
```bash
tail -f /opt/kafka-csfle/logs/consumer.log
```

### Test Connection
```bash
cd /opt/kafka-csfle
source venv/bin/activate
python3 -c "from kafka import KafkaProducer; print('OK')"
```

### Emergency Stop
```bash
pkill -f hybrid_encrypted_consumer
```

---

**Checklist Version:** 1.0
**Last Updated:** 2026-03-06
**For Questions:** See AIX_DEPLOYMENT_GUIDE.md
