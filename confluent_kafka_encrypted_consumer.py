#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Confluent Kafka consumer with field-level decryption using Schema Registry.

This example demonstrates:
- Connecting to Confluent Cloud with SASL/SSL
- Using Schema Registry with encryption rules
- Field-level decryption with Azure Key Vault
- Avro deserialization with encrypted fields

Based on: https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/avro_consumer_encryption.py
"""

import argparse
import configparser

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
from confluent_kafka.serialization import MessageField, SerializationContext


class User:
    """
    User record

    Args:
        name (str): User's name
        favorite_number (int): User's favorite number
        favorite_color (str): User's favorite color
        address (str): User's address (marked as PII, will be decrypted)
    """

    def __init__(self, name, address, favorite_number, favorite_color):
        self.name = name
        self.favorite_number = favorite_number
        self.favorite_color = favorite_color
        self.address = address

    def __str__(self):
        return (f"User(name={self.name}, address={self.address}, "
                f"favorite_number={self.favorite_number}, "
                f"favorite_color={self.favorite_color})")


def dict_to_user(obj, ctx):
    """
    Converts object literal (dict) to a User instance.

    Args:
        obj (dict): Object literal representing a user
        ctx (SerializationContext): Metadata pertaining to the serialization operation

    Returns:
        User: User instance
    """
    if obj is None:
        return None

    return User(
        name=obj['name'],
        address=obj['address'],
        favorite_number=obj['favorite_number'],
        favorite_color=obj['favorite_color']
    )


def load_config(config_file):
    """Load configuration from INI file."""
    config = configparser.ConfigParser()
    config.read(config_file)
    return config


def main(args):
    # Register the Azure KMS driver and the field-level encryption executor
    AzureKmsDriver.register()
    FieldEncryptionExecutor.register()

    # Load configuration
    config = load_config(args.config)

    topic = args.topic
    kms_type = config['encryption']['kms.type']

    # Load Avro schema
    with open(args.schema) as f:
        schema_str = f.read()

    # Configure Schema Registry client
    schema_registry_conf = {
        'url': config['schema_registry']['url']
    }

    # Add basic auth if provided
    if 'basic.auth.user.info' in config['schema_registry']:
        schema_registry_conf['basic.auth.user.info'] = config['schema_registry']['basic.auth.user.info']

    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    # Configure Avro deserializer
    # Azure KMS credentials can be passed here or via environment variables
    rule_conf = {}
    if 'kms.credentials' in config:
        if 'azure.client.id' in config['kms.credentials']:
            rule_conf['client.id'] = config['kms.credentials']['azure.client.id']
        if 'azure.client.secret' in config['kms.credentials']:
            rule_conf['client.secret'] = config['kms.credentials']['azure.client.secret']
        if 'azure.tenant.id' in config['kms.credentials']:
            rule_conf['tenant.id'] = config['kms.credentials']['azure.tenant.id']

    avro_deserializer = AvroDeserializer(
        schema_registry_client,
        schema_str,
        dict_to_user,
        rule_conf=rule_conf if rule_conf else None
    )

    # Configure Kafka consumer for Confluent Cloud
    consumer_conf = {
        'bootstrap.servers': config['kafka']['bootstrap.servers'],
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': config['kafka']['sasl.username'],
        'sasl.password': config['kafka']['sasl.password'],
        'group.id': args.group,
        'auto.offset.reset': 'earliest',
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([topic])

    print(f"Consuming user records from topic {topic} with decryption. ^C to exit.")
    print(f"Using KMS: {kms_type}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            user = avro_deserializer(msg.value(), SerializationContext(topic, MessageField.VALUE))
            if user is not None:
                print(f"\nReceived record:")
                print(f"  Key: {msg.key().decode('utf-8') if msg.key() else None}")
                print(f"  Name: {user.name}")
                print(f"  Address (decrypted): {user.address}")
                print(f"  Favorite Number: {user.favorite_number}")
                print(f"  Favorite Color: {user.favorite_color}")
                print(f"  Partition: {msg.partition()}")
                print(f"  Offset: {msg.offset()}")

    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        consumer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Confluent Kafka consumer with field-level decryption"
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
    parser.add_argument(
        '-g', '--group',
        default='confluent-kafka-consumer-group',
        help='Consumer group ID (default: confluent-kafka-consumer-group)'
    )

    main(parser.parse_args())
