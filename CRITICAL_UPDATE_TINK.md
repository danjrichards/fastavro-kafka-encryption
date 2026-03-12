# Critical Update: Tink Dependency Discovery

**Date:** 2026-03-06
**Status:** 🚨 CRITICAL - Updated Deployment Requirements

---

## Summary

Initial deployment documentation incorrectly identified only `cryptography` as a critical C-extension dependency. Further investigation revealed that **`tink` (Google's cryptographic library) also requires C++ bindings** and is a hard dependency for CSFLE functionality.

---

## What Changed

### Original Assessment (INCORRECT)
- ❌ Only `cryptography` package has compiled extensions
- ❌ Test only cryptography to validate AIX compatibility
- ❌ If cryptography works, hybrid approach is viable

### Corrected Assessment (CORRECT)
- ✅ **TWO** packages have compiled extensions: `tink` AND `cryptography`
- ✅ Both must be tested on AIX for validation
- ✅ If EITHER fails, hybrid approach may not work

---

## Technical Details

### Tink Dependency Chain

```
Confluent CSFLE
  └─→ confluent_kafka.schema_registry.rules.encryption.encrypt_executor
      └─→ tink.aead (AEAD encryption primitives)
          └─→ tink.aead._aead_key_manager
              └─→ tink.cc.pybind.tink_bindings  ← C++ EXTENSION (REQUIRED)
```

**Evidence:**
```python
# From tink/aead/_aead_key_manager.py
from tink.cc.pybind import tink_bindings  # Hard dependency
```

**File on disk:**
```
tink/cc/pybind/tink_bindings.cpython-312-darwin.so
```

This is a **compiled C++ shared library** built with pybind11. It is NOT optional.

### Why This Matters for AIX

1. **tink requires:**
   - C++ compiler (g++ or xlC on AIX)
   - pybind11 support
   - Successful compilation of C++ crypto library

2. **cryptography requires:**
   - C compiler (gcc or xlc on AIX)
   - OpenSSL development libraries
   - Successful compilation of OpenSSL bindings

3. **Both are mandatory** - CSFLE will not work if either is missing

---

## Updated Pre-Deployment Test

### OLD (Incomplete):
```bash
pip install cryptography
python3 -c "import cryptography; print('OK')"
```

### NEW (Correct):
```bash
# Test 1: tink (C++ bindings for CSFLE)
pip install tink
python3 -c "from tink.cc.pybind import tink_bindings; print('tink: OK')"

# Test 2: cryptography (C bindings for Azure/TLS)
pip install cryptography
python3 -c "import cryptography; print('cryptography: OK')"
```

**Both tests must pass for hybrid approach to work.**

---

## Impact on Deployment

### Decision Tree Update

**BEFORE:**
```
cryptography works?
├─ YES → Hybrid approach viable
└─ NO → Try manual extraction
```

**AFTER:**
```
tink AND cryptography both work?
├─ YES → Hybrid approach viable
├─ ONE fails → Try manual extraction (binaries must match)
└─ BOTH fail → Hybrid approach NOT viable
    → Use alternative architecture
```

### Installation Methods

#### Method 1: Direct Install
- **Requirement:** Both tink AND cryptography compile successfully on AIX
- **Risk:** Higher - depends on AIX having C++ compiler and OpenSSL

#### Method 2: Manual Extraction
- **Requirement:** Extract pre-built binaries from Linux
- **Critical:** Python version AND architecture must match exactly
  - Example: Python 3.12 on AIX (powerpc) needs Python 3.12 powerpc binaries
  - x86_64 Linux binaries will NOT work on AIX
- **Risk:** High - binary compatibility across platforms is rare

---

## Alternatives if Tink/Cryptography Fail

If either package cannot be installed on AIX (directly or via extraction):

### Option 1: Pure Python CSFLE Implementation
- Implement encryption manually without tink
- Use pure Python crypto libraries (if available)
- More engineering effort
- Must maintain compatibility with Confluent's encryption format

### Option 2: Sidecar Service
- Run encryption service on Linux container/VM
- AIX application calls sidecar via HTTP/gRPC
- Adds latency but clean separation

### Option 3: Platform Migration
- Move to z/OS (officially supported by Confluent)
- Containerize application
- Migrate to Linux

See `AIX_CSFLE_OPTIONS.md` for detailed analysis.

---

## Files Updated

All documentation files have been updated to reflect the tink dependency:

- ✅ `AIX_DEPLOYMENT_GUIDE.md` - Updated critical package test section
- ✅ `AIX_CSFLE_OPTIONS.md` - Added tink dependency details
- ✅ `QUICK_START_AIX.md` - Updated 5-minute test
- ✅ `DEPLOYMENT_SUMMARY.md` - Updated critical validation
- ✅ `DEPLOYMENT_CHECKLIST.md` - Updated checklist
- ✅ `README_AIX.md` - Updated quick start path

---

## Recommendation

**Before proceeding with ANY deployment:**

1. **Test both packages on actual AIX system:**
   ```bash
   pip install tink cryptography
   python3 -c "from tink.cc.pybind import tink_bindings; import cryptography; print('PASS')"
   ```

2. **If test fails:** Do NOT proceed with hybrid approach
   - Document which package failed
   - Check compiler availability on AIX
   - Consider alternative architectures immediately

3. **If test passes:** Proceed with confidence
   - Hybrid approach is viable
   - Follow deployment guide as written

---

## Key Takeaway

The hybrid CSFLE approach has **TWO** critical dependencies with compiled extensions:

1. **`tink`** - C++ bindings (pybind11)
2. **`cryptography`** - C bindings (OpenSSL)

**Both must work on AIX for the solution to be viable.**

This is not optional. There are no pure Python fallbacks for these packages in the CSFLE implementation.

---

**Document Version:** 1.0
**Last Updated:** 2026-03-06
**Severity:** Critical - Changes deployment prerequisites
