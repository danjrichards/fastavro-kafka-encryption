#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Test script for hybrid consumer - reads and decrypts messages.
"""

import argparse
import configparser

# Confluent components for deserialization and decryption
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
from confluent_kafka.serialization import MessageField, SerializationContext

# kafka-python for transport (AIX-compatible)
from kafka import KafkaConsumer


def dict_to_user(obj, ctx):
    """Convert dict to User object after deserialization."""
    if obj is None:
        return None
    return {
        'name': obj.get('name'),
        'favorite_number': obj.get('favorite_number'),
        'favorite_color': obj.get('favorite_color'),
        'address': obj.get('address')  # Will be decrypted automatically
    }


def load_config(config_file):
    """Load configuration from INI file."""
    config = configparser.ConfigParser()
    config.read(config_file)
    return config


def main(args):
    print("=" * 70)
    print("HYBRID APPROACH TEST - CONSUMER")
    print("=" * 70)

    # Register encryption components
    print("\n[1/6] Registering Azure KMS driver and field encryption executor...")
    AzureKmsDriver.register()
    FieldEncryptionExecutor.register()
    print("✓ Registered")

    # Load configuration
    print("\n[2/6] Loading configuration...")
    config = load_config(args.config)
    topic = args.topic
    group_id = args.group
    print(f"✓ Config loaded - Consumer Group: {group_id}")

    # Configure Schema Registry client
    print("\n[3/6] Configuring Schema Registry client...")
    schema_registry_conf = {
        'url': config['schema_registry']['url']
    }
    if 'basic.auth.user.info' in config['schema_registry']:
        schema_registry_conf['basic.auth.user.info'] = config['schema_registry']['basic.auth.user.info']

    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    print(f"✓ Schema Registry client configured - URL: {config['schema_registry']['url']}")

    # Azure KMS credentials
    print("\n[4/6] Configuring Azure KMS credentials...")
    rule_conf = {}
    if 'kms.credentials' in config:
        if 'azure.client.id' in config['kms.credentials']:
            rule_conf['client.id'] = config['kms.credentials']['azure.client.id']
        if 'azure.client.secret' in config['kms.credentials']:
            rule_conf['client.secret'] = config['kms.credentials']['azure.client.secret']
        if 'azure.tenant.id' in config['kms.credentials']:
            rule_conf['tenant.id'] = config['kms.credentials']['azure.tenant.id']
    print("✓ Azure KMS credentials configured")

    # Create Confluent AvroDeserializer (handles decryption)
    # IMPORTANT: Pass None for schema_str to fetch schema (with encryption rules) from Schema Registry
    print("\n[5/6] Creating Confluent AvroDeserializer with decryption...")
    print("  (Schema will be fetched from Schema Registry with encryption rules)")
    avro_deserializer = AvroDeserializer(
        schema_registry_client,
        None,  # Let it fetch schema from Schema Registry with encryption rules
        dict_to_user,
        rule_conf=rule_conf if rule_conf else None
    )
    print("✓ AvroDeserializer created")

    # Configure kafka-python consumer for Confluent Cloud
    print("\n[6/6] Creating kafka-python consumer...")
    kafka_consumer = KafkaConsumer(
        topic,
        bootstrap_servers=config['kafka']['bootstrap.servers'],
        security_protocol='SASL_SSL',
        sasl_mechanism='PLAIN',
        sasl_plain_username=config['kafka']['sasl.username'],
        sasl_plain_password=config['kafka']['sasl.password'],
        group_id=group_id,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        # No deserializer here - we'll deserialize manually with Confluent components
        value_deserializer=None,
        key_deserializer=None,
        consumer_timeout_ms=10000  # Timeout after 10 seconds of no messages
    )
    print("✓ kafka-python consumer created")

    print("\n" + "=" * 70)
    print(f"CONSUMING FROM TOPIC: {topic}")
    print("=" * 70)
    print("\nWaiting for messages (10 second timeout)...\n")

    message_count = 0
    try:
        for message in kafka_consumer:
            message_count += 1

            # Deserialize (with decryption) using Confluent deserializer
            try:
                user = avro_deserializer(
                    message.value,
                    SerializationContext(topic, MessageField.VALUE)
                )

                if user is not None:
                    print(f"\n{'=' * 70}")
                    print(f"MESSAGE #{message_count} RECEIVED")
                    print(f"{'=' * 70}")
                    print(f"  Topic: {message.topic}")
                    print(f"  Partition: {message.partition}")
                    print(f"  Offset: {message.offset}")
                    print(f"  Key: {message.key.decode('utf-8') if message.key else None}")
                    print(f"\n  Decrypted Data:")
                    print(f"  ├─ Name: {user['name']}")
                    print(f"  ├─ Favorite Number: {user['favorite_number']}")
                    print(f"  ├─ Favorite Color: {user['favorite_color']}")
                    print(f"  └─ Address (DECRYPTED): {user['address']}")
                    print(f"\n  ✓ The encrypted address field was successfully decrypted!")
                else:
                    print(f"\nReceived null value at offset {message.offset}")

            except Exception as e:
                print(f"\n✗ Error deserializing message at offset {message.offset}: {e}")

    except Exception as e:
        if "ConsumerTimeout" in str(type(e).__name__):
            if message_count == 0:
                print("\n⚠ No messages received (timeout)")
                print("  Make sure the producer has sent messages to this topic first.")
            else:
                print(f"\n✓ Finished consuming {message_count} message(s)")
        else:
            print(f"\n✗ Error: {e}")
    finally:
        kafka_consumer.close()
        print("\n" + "=" * 70)
        print("TEST COMPLETE")
        print("=" * 70)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Test hybrid consumer: Confluent decryption + kafka-python transport"
    )
    parser.add_argument(
        '-c', '--config',
        default='confluent_config.ini',
        help='Configuration file (default: confluent_config.ini)'
    )
    parser.add_argument(
        '-s', '--schema',
        default='user_encrypted.avsc',
        help='Avro schema file (default: user_encrypted.avsc)'
    )
    parser.add_argument(
        '-t', '--topic',
        default='hybrid-test-topic',
        help='Topic name (default: hybrid-test-topic)'
    )
    parser.add_argument(
        '-g', '--group',
        default='hybrid-test-consumer-group',
        help='Consumer group ID (default: hybrid-test-consumer-group)'
    )

    main(parser.parse_args())
