#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Test script for hybrid producer - sends a single test message.
"""

import argparse
import configparser
from uuid import uuid4

# Confluent components for serialization and encryption
from confluent_kafka.schema_registry import (
    Rule, RuleKind, RuleMode, RuleParams, RuleSet, Schema, SchemaRegistryClient
)
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
from confluent_kafka.serialization import MessageField, SerializationContext

# kafka-python for transport (AIX-compatible)
from kafka import KafkaProducer
from kafka.errors import KafkaError


class User:
    """User record with PII field."""
    def __init__(self, name, address, favorite_number, favorite_color):
        self.name = name
        self.favorite_number = favorite_number
        self.favorite_color = favorite_color
        self.address = address


def user_to_dict(user, ctx):
    """Convert User to dict for serialization."""
    return {
        'name': user.name,
        'favorite_number': user.favorite_number,
        'favorite_color': user.favorite_color,
        'address': user.address
    }


def load_config(config_file):
    """Load configuration from INI file."""
    config = configparser.ConfigParser()
    config.read(config_file)
    return config


def main(args):
    print("=" * 70)
    print("HYBRID APPROACH TEST - PRODUCER")
    print("=" * 70)

    # Register encryption components
    print("\n[1/7] Registering Azure KMS driver and field encryption executor...")
    AzureKmsDriver.register()
    FieldEncryptionExecutor.register()
    print("✓ Registered")

    # Load configuration
    print("\n[2/7] Loading configuration...")
    config = load_config(args.config)
    topic = args.topic
    kek_name = config['encryption']['kek.name']
    kms_type = config['encryption']['kms.type']
    kms_key_id = config['encryption']['kms.key.id']
    print(f"✓ Config loaded - KMS: {kms_type}, KEK: {kek_name}")

    # Load Avro schema
    print("\n[3/7] Loading Avro schema...")
    with open(args.schema) as f:
        schema_str = f.read()
    print(f"✓ Schema loaded from {args.schema}")

    # Configure Schema Registry client
    print("\n[4/7] Configuring Schema Registry client...")
    schema_registry_conf = {
        'url': config['schema_registry']['url']
    }
    if 'basic.auth.user.info' in config['schema_registry']:
        schema_registry_conf['basic.auth.user.info'] = config['schema_registry']['basic.auth.user.info']

    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    print(f"✓ Schema Registry client configured - URL: {config['schema_registry']['url']}")

    # Define encryption rule
    print("\n[5/7] Defining and registering encryption rule...")
    rule = Rule(
        "encrypt-pii",
        "",
        RuleKind.TRANSFORM,
        RuleMode.WRITEREAD,
        "ENCRYPT",
        ["PII"],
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

    # Register schema with encryption rules
    subject = f"{topic}-value"
    schema_registry_client.register_schema(
        subject,
        Schema(schema_str, "AVRO", [], None, RuleSet(None, [rule]))
    )
    print(f"✓ Schema registered with encryption rule for subject: {subject}")

    # Configure Avro serializer with encryption
    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': True
    }

    # Azure KMS credentials
    rule_conf = {}
    if 'kms.credentials' in config:
        if 'azure.client.id' in config['kms.credentials']:
            rule_conf['client.id'] = config['kms.credentials']['azure.client.id']
        if 'azure.client.secret' in config['kms.credentials']:
            rule_conf['client.secret'] = config['kms.credentials']['azure.client.secret']
        if 'azure.tenant.id' in config['kms.credentials']:
            rule_conf['tenant.id'] = config['kms.credentials']['azure.tenant.id']

    # Create Confluent AvroSerializer (handles encryption)
    print("\n[6/7] Creating Confluent AvroSerializer with encryption...")
    avro_serializer = AvroSerializer(
        schema_registry_client,
        schema_str,
        user_to_dict,
        conf=ser_conf,
        rule_conf=rule_conf if rule_conf else None
    )
    print("✓ AvroSerializer created")

    # Configure kafka-python producer for Confluent Cloud
    print("\n[7/7] Creating kafka-python producer...")
    kafka_producer = KafkaProducer(
        bootstrap_servers=config['kafka']['bootstrap.servers'],
        security_protocol='SASL_SSL',
        sasl_mechanism='PLAIN',
        sasl_plain_username=config['kafka']['sasl.username'],
        sasl_plain_password=config['kafka']['sasl.password'],
        # Key serializer: convert string to bytes
        key_serializer=lambda k: k.encode('utf-8'),
        # Value serializer: use Confluent's AvroSerializer (with encryption)
        value_serializer=lambda v: avro_serializer(
            v,
            SerializationContext(topic, MessageField.VALUE)
        )
    )
    print("✓ kafka-python producer created")

    print("\n" + "=" * 70)
    print("SENDING TEST MESSAGE")
    print("=" * 70)

    # Create test user
    user = User(
        name="Alice Test",
        address="123 Secret Street, Encrypted City, EC 12345",  # This will be encrypted!
        favorite_color="blue",
        favorite_number=42,
    )

    print(f"\nTest data:")
    print(f"  Name: {user.name}")
    print(f"  Favorite Number: {user.favorite_number}")
    print(f"  Favorite Color: {user.favorite_color}")
    print(f"  Address (PII - will be encrypted): {user.address}")

    # Send using kafka-python
    # Serialization (with encryption) happens in value_serializer
    print(f"\nProducing to topic: {topic}")
    future = kafka_producer.send(
        topic,
        key=str(uuid4()),
        value=user
    )

    # Block for success/failure
    try:
        record_metadata = future.get(timeout=10)
        print(f'\n✓ SUCCESS! Message produced to:')
        print(f'  Topic: {record_metadata.topic}')
        print(f'  Partition: {record_metadata.partition}')
        print(f'  Offset: {record_metadata.offset}')
        print(f'\n  The "address" field was encrypted before sending!')
    except KafkaError as e:
        print(f"\n✗ FAILED: {e}")

    kafka_producer.flush()
    kafka_producer.close()

    print("\n" + "=" * 70)
    print("TEST COMPLETE")
    print("=" * 70)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Test hybrid producer: Confluent encryption + kafka-python transport"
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

    main(parser.parse_args())
