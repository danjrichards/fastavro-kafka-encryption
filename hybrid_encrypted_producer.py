#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Hybrid producer: Confluent serialization (with encryption) + kafka-python transport.

This demonstrates separating encryption/serialization from the Kafka client,
allowing use of Confluent's CSFLE with kafka-python on platforms where
confluent-kafka's librdkafka doesn't compile (like AIX).

Requirements:
- Schema Registry components from confluent-kafka (Python-only)
- kafka-python for message transport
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
    # Register encryption components
    AzureKmsDriver.register()
    FieldEncryptionExecutor.register()

    # Load configuration
    config = load_config(args.config)
    topic = args.topic
    kek_name = config['encryption']['kek.name']
    kms_type = config['encryption']['kms.type']
    kms_key_id = config['encryption']['kms.key.id']

    # Load Avro schema
    with open(args.schema) as f:
        schema_str = f.read()

    # Configure Schema Registry client
    schema_registry_conf = {
        'url': config['schema_registry']['url']
    }
    if 'basic.auth.user.info' in config['schema_registry']:
        schema_registry_conf['basic.auth.user.info'] = config['schema_registry']['basic.auth.user.info']

    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    # Define encryption rule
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
    avro_serializer = AvroSerializer(
        schema_registry_client,
        schema_str,
        user_to_dict,
        conf=ser_conf,
        rule_conf=rule_conf if rule_conf else None
    )

    # Configure kafka-python producer for Confluent Cloud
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

    print(f"Producing user records to topic {topic} with encryption. ^C to exit.")
    print(f"Using KMS: {kms_type}")
    print(f"KEK Name: {kek_name}")
    print(f"\nHybrid mode: Confluent serialization + kafka-python transport")

    try:
        while True:
            user_name = input("Enter name: ")
            user_address = input("Enter address (will be encrypted): ")
            user_favorite_number = int(input("Enter favorite number: "))
            user_favorite_color = input("Enter favorite color: ")

            user = User(
                name=user_name,
                address=user_address,
                favorite_color=user_favorite_color,
                favorite_number=user_favorite_number,
            )

            # Send using kafka-python
            # Serialization (with encryption) happens in value_serializer
            future = kafka_producer.send(
                topic,
                key=str(uuid4()),
                value=user
            )

            # Block for success/failure
            try:
                record_metadata = future.get(timeout=10)
                print(f'User record successfully produced to {record_metadata.topic} '
                      f'[{record_metadata.partition}] at offset {record_metadata.offset}')
            except KafkaError as e:
                print(f"Delivery failed: {e}")

    except KeyboardInterrupt:
        print("\nShutting down...")
    except ValueError:
        print("Invalid input, discarding record...")
    finally:
        print("\nFlushing records...")
        kafka_producer.flush()
        kafka_producer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Hybrid producer: Confluent encryption + kafka-python transport"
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
        default='user-encrypted-topic',
        help='Topic name (default: user-encrypted-topic)'
    )

    main(parser.parse_args())
