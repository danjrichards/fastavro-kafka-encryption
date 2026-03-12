# CSFLE on IBM AIX - Options and Challenges

## The Problem

Your customer needs Client-Side Field-Level Encryption (CSFLE) but runs on IBM AIX where `confluent-kafka-python` cannot be installed due to librdkafka (C library) compatibility issues.

## Option 1: Hybrid Approach ⭐ (Recommended to Try First)

Use Confluent's Schema Registry components for encryption/decryption with kafka-python for transport.

### Architecture

```
┌─────────────────────────────────────────┐
│  Application (AIX)                      │
├─────────────────────────────────────────┤
│  1. Create User object                  │
│  2. AvroSerializer (Confluent)          │
│     - Encrypts PII fields via Azure KV  │
│     - Returns encrypted Avro bytes      │
│  3. KafkaProducer (kafka-python)        │
│     - Sends bytes to Confluent Cloud    │
└─────────────────────────────────────────┘
```

### Implementation

See the example files created:
- `hybrid_encrypted_producer.py` - Confluent serialization + kafka-python transport
- `hybrid_encrypted_consumer.py` - kafka-python transport + Confluent deserialization

### Key Dependencies

The hybrid approach separates:

**Needed (Python-only):**
- `confluent_kafka.schema_registry` - Schema Registry client
- `confluent_kafka.schema_registry.avro` - AvroSerializer/Deserializer
- `confluent_kafka.schema_registry.rules.encryption` - Encryption executors
- `confluent_kafka.serialization` - SerializationContext helpers

**Not Needed:**
- `confluent_kafka.Producer` ❌ (requires librdkafka)
- `confluent_kafka.Consumer` ❌ (requires librdkafka)

### The AIX Installation Challenge

Even though you only need the Schema Registry components, installing `confluent-kafka` on AIX will likely fail because:

1. The package's `setup.py` attempts to build librdkafka (C library)
2. librdkafka doesn't support AIX
3. The build fails before the Python modules are installed

### Potential Workarounds

#### A. Manual Installation of Python Modules

Install `confluent-kafka` on a Linux system, then manually copy the Schema Registry Python modules to AIX:

```bash
# On Linux system
pip install confluent-kafka[schema-registry,rules] --target ./extracted

# Copy these directories to AIX Python site-packages:
extracted/confluent_kafka/schema_registry/
extracted/confluent_kafka/serialization/
```

**Dependencies to also copy:**
- `requests` (for HTTP to Schema Registry - pure Python)
- `jsonschema` (for schema validation - pure Python)
- `fastavro` (for Avro serialization - pure Python)
- `tink` (for CSFLE encryption - **HAS C++ BINDINGS - CRITICAL!**)
- `cryptography` (for Azure auth/TLS - **HAS C BINDINGS - CRITICAL!**)
- `protobuf` (for tink - pure Python)
- `azure-identity` (for Azure authentication - pure Python but depends on cryptography)

#### B. Pip Install with --no-binary

Try forcing a source install and skip the C extension:

```bash
pip install --no-binary confluent-kafka confluent-kafka[schema-registry,rules]
```

This might fail, but worth trying.

#### C. Fork and Modify

Create a fork of `confluent-kafka-python` that:
- Removes librdkafka dependencies from `setup.py`
- Creates a package with only Schema Registry components
- Name it something like `confluent-schema-registry-only`

## Option 2: Pure Python Implementation

Implement field-level encryption yourself without Confluent components.

### Architecture

```python
# Producer
1. Load schema, identify PII fields (tagged with "confluent:tags": ["PII"])
2. Manually encrypt PII fields using azure-identity + azure-keyvault
3. Serialize with fastavro
4. Send with kafka-python

# Consumer
1. Receive with kafka-python
2. Deserialize with fastavro
3. Manually decrypt PII fields using Azure Key Vault
4. Return decrypted object
```

### Pros
- Full control over dependencies
- No librdkafka needed
- Works on any platform that supports Python

### Cons
- Must implement encryption protocol yourself
- Need to handle schema evolution
- Must stay compatible with Confluent's encryption format if consumers use Confluent clients
- More code to maintain

### Dependencies (all Python, AIX-compatible)
- `kafka-python`
- `fastavro`
- `azure-identity` (might have issues on AIX)
- `azure-keyvault-keys`
- `cryptography` (might have issues on AIX)

## Option 3: Sidecar Service

Run encryption as a separate service on Linux/container.

### Architecture

```
┌─────────────────┐         ┌──────────────────┐
│  AIX App        │  HTTP   │  Linux Service   │
│  kafka-python   │◄───────►│  confluent-kafka │
│                 │         │  (encryption)    │
└─────────────────┘         └──────────────────┘
                                      │
                                      ▼
                              Confluent Cloud
```

### Implementation

1. Create REST/gRPC service that exposes:
   - `POST /encrypt` - Takes JSON, returns encrypted Avro bytes
   - `POST /decrypt` - Takes Avro bytes, returns decrypted JSON

2. AIX application:
   - Calls sidecar to encrypt
   - Sends encrypted bytes via kafka-python
   - Receives bytes via kafka-python
   - Calls sidecar to decrypt

### Pros
- Clean separation of concerns
- Can run encryption service anywhere (container, VM)
- No AIX compatibility issues

### Cons
- Additional network hop (latency)
- More infrastructure to manage
- Single point of failure (mitigate with multiple sidecars)

## Option 4: Alternative Platforms

### IBM z/OS
Confluent provides support for z/OS. If the customer has z/OS available, they could:
- Run encryption-enabled apps on z/OS
- Migrate from AIX to z/OS

### Containerization
If the AIX application can be containerized:
- Run in Linux containers
- Use `confluent-kafka-python` natively

## Recommended Approach

**Phase 1: Test Hybrid Approach (1-2 days)**
1. Try manual installation of Schema Registry modules on AIX
2. Test with the hybrid producer/consumer examples
3. Verify encryption/decryption works

**Phase 2: If Hybrid Fails (3-5 days)**
1. Implement pure Python encryption
2. Ensure compatibility with Confluent's encryption format
3. Test interoperability with Confluent consumers

**Phase 3: Production Considerations**
1. If hybrid works: Document installation process, create deployment scripts
2. If pure Python: Create reusable library, comprehensive tests
3. If neither works: Consider sidecar or platform migration

## Critical Dependencies on AIX

**IMPORTANT:** The hybrid approach requires TWO packages with compiled extensions that MUST work on AIX:

### 1. Tink (Google's Crypto Library)

**Required for:** Field-level encryption operations (core CSFLE functionality)

**Compilation requirements:**
- C++ compiler (g++ or xlC on AIX)
- pybind11 support
- Builds `tink_bindings.so` C++ extension

**AIX compatibility:**
- `tink` has C++ bindings via pybind11
- NO pure Python fallback available
- Must compile `tink.cc.pybind.tink_bindings` module
- If tink doesn't compile, CSFLE will NOT work

**Test on AIX:**
```bash
pip install tink
python3 -c "from tink.cc.pybind import tink_bindings; print('OK')"
```

### 2. Cryptography (OpenSSL Bindings)

**Required for:** Azure authentication and TLS connections

**Compilation requirements:**
- C compiler (gcc or xlc on AIX)
- OpenSSL development libraries
- Builds C extension with OpenSSL bindings

**AIX compatibility:**
- `cryptography` package requires OpenSSL
- Some versions have prebuilt wheels for Linux/macOS/Windows only
- May need to compile from source on AIX

**Test on AIX:**
```bash
pip install cryptography
python3 -c "import cryptography; print('OK')"
```

### If Either Package Fails

If `tink` OR `cryptography` cannot compile/install on AIX:
1. Try manual extraction from Linux (Method 2) - binaries must match Python version and architecture
2. If manual extraction fails: Hybrid approach is NOT viable
3. Consider alternative architectures (sidecar, pure Python implementation, platform migration)

## Testing the Hybrid Approach

On a Linux/macOS system (to verify the approach works):

```bash
# Install dependencies
pip install kafka-python confluent-kafka[schema-registry,rules]

# Configure
cp confluent_config.ini.example confluent_config.ini
# Edit with your credentials

# Test producer
python hybrid_encrypted_producer.py --config confluent_config.ini

# Test consumer (in another terminal)
python hybrid_encrypted_consumer.py --config confluent_config.ini
```

Then attempt the same on AIX with manual module installation.

## Questions to Ask Your Customer

1. **Can they containerize?** Would eliminate AIX issues entirely
2. **Do they have z/OS?** Officially supported by Confluent
3. **Latency tolerance?** If acceptable, sidecar is cleanest
4. **Development capacity?** Pure Python needs more engineering
5. **Critical packages?** Can both `tink` AND `cryptography` install on their AIX?
   - Both have compiled extensions
   - Both are required for CSFLE
   - If either fails, hybrid approach won't work

## Next Steps

1. **CRITICAL:** Test if BOTH required packages work on AIX:
   ```bash
   pip install tink
   python3 -c "from tink.cc.pybind import tink_bindings; print('tink: OK')"

   pip install cryptography
   python3 -c "import cryptography; print('cryptography: OK')"
   ```
2. If both work: Try manual installation of Schema Registry modules
3. Run hybrid examples to verify encryption/decryption
4. If successful, create deployment documentation
5. If not, evaluate Option 2 (Pure Python) or Option 3 (Sidecar)
