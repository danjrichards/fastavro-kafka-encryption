#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Hybrid consumer: Confluent deserialization (with decryption) + kafka-python transport.

This demonstrates separating decryption/deserialization from the Kafka client,
allowing use of Confluent's CSFLE with kafka-python on platforms where
confluent-kafka's librdkafka doesn't compile (like AIX).

Requirements:
- Schema Registry components from confluent-kafka (Python-only)
- kafka-python for message transport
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
    # Register encryption components
    AzureKmsDriver.register()
    FieldEncryptionExecutor.register()

    # Load configuration
    config = load_config(args.config)
    topic = args.topic
    group_id = args.group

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

    # Azure KMS credentials
    rule_conf = {}
    if 'kms.credentials' in config:
        if 'azure.client.id' in config['kms.credentials']:
            rule_conf['client.id'] = config['kms.credentials']['azure.client.id']
        if 'azure.client.secret' in config['kms.credentials']:
            rule_conf['client.secret'] = config['kms.credentials']['azure.client.secret']
        if 'azure.tenant.id' in config['kms.credentials']:
            rule_conf['tenant.id'] = config['kms.credentials']['azure.tenant.id']

    # Create Confluent AvroDeserializer (handles decryption)
    avro_deserializer = AvroDeserializer(
        schema_registry_client,
        schema_str,
        dict_to_user,
        rule_conf=rule_conf if rule_conf else None
    )

    # Configure kafka-python consumer for Confluent Cloud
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
        key_deserializer=None
    )

    print(f"Consuming from topic {topic}. ^C to exit.")
    print(f"Consumer group: {group_id}")
    print(f"\nHybrid mode: kafka-python transport + Confluent deserialization")

    try:
        for message in kafka_consumer:
            # Deserialize (with decryption) using Confluent deserializer
            try:
                user = avro_deserializer(
                    message.value,
                    SerializationContext(topic, MessageField.VALUE)
                )

                if user is not None:
                    print(f"\nReceived user record:")
                    print(f"  Topic: {message.topic}")
                    print(f"  Partition: {message.partition}")
                    print(f"  Offset: {message.offset}")
                    print(f"  Key: {message.key.decode('utf-8') if message.key else None}")
                    print(f"  Name: {user['name']}")
                    print(f"  Favorite Number: {user['favorite_number']}")
                    print(f"  Favorite Color: {user['favorite_color']}")
                    print(f"  Address (decrypted): {user['address']}")
                else:
                    print(f"Received null value at offset {message.offset}")

            except Exception as e:
                print(f"Error deserializing message at offset {message.offset}: {e}")

    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        kafka_consumer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Hybrid consumer: Confluent decryption + kafka-python transport"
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
        default='hybrid-consumer-group',
        help='Consumer group ID (default: hybrid-consumer-group)'
    )

    main(parser.parse_args())
