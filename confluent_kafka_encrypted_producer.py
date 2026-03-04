#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Confluent Kafka producer with field-level encryption using Schema Registry.

This example demonstrates:
- Connecting to Confluent Cloud with SASL/SSL
- Using Schema Registry with encryption rules
- Field-level encryption with Azure Key Vault
- Avro serialization with encrypted fields

Based on: https://github.com/confluentinc/confluent-kafka-python/blob/master/examples/avro_producer_encryption.py
"""

import argparse
import configparser
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.schema_registry import (
    Rule, RuleKind, RuleMode, RuleParams, RuleSet, Schema, SchemaRegistryClient
)
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.rules.encryption.azurekms.azure_driver import AzureKmsDriver
from confluent_kafka.schema_registry.rules.encryption.encrypt_executor import FieldEncryptionExecutor
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer


class User:
    """
    User record

    Args:
        name (str): User's name
        favorite_number (int): User's favorite number
        favorite_color (str): User's favorite color
        address (str): User's address (marked as PII, will be encrypted)
    """

    def __init__(self, name, address, favorite_number, favorite_color):
        self.name = name
        self.favorite_number = favorite_number
        self.favorite_color = favorite_color
        self.address = address


def user_to_dict(user, ctx):
    """
    Returns a dict representation of a User instance for serialization.

    Args:
        user (User): User instance.
        ctx (SerializationContext): Metadata pertaining to the serialization operation.

    Returns:
        dict: Dict populated with user attributes to be serialized.
    """
    return {
        'name': user.name,
        'favorite_number': user.favorite_number,
        'favorite_color': user.favorite_color,
        'address': user.address
    }


def delivery_report(err, msg):
    """
    Reports the failure or success of a message delivery.

    Args:
        err (KafkaError): The error that occurred, or None on success.
        msg (Message): The message that was produced or failed.
    """
    if err is not None:
        print(f"Delivery failed for User record {msg.key()}: {err}")
        return
    print(f'User record {msg.key()} successfully produced to {msg.topic()} '
          f'[{msg.partition()}] at offset {msg.offset()}')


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

    # Add basic auth if provided
    if 'basic.auth.user.info' in config['schema_registry']:
        schema_registry_conf['basic.auth.user.info'] = config['schema_registry']['basic.auth.user.info']

    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    # Define encryption rule
    # Fields tagged with "PII" in the schema will be encrypted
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

    # Configure Avro serializer
    ser_conf = {
        'auto.register.schemas': False,
        'use.latest.version': True
    }

    # Azure KMS credentials can be passed here or via environment variables
    rule_conf = {}
    if 'kms.credentials' in config:
        if 'azure.client.id' in config['kms.credentials']:
            rule_conf['client.id'] = config['kms.credentials']['azure.client.id']
        if 'azure.client.secret' in config['kms.credentials']:
            rule_conf['client.secret'] = config['kms.credentials']['azure.client.secret']
        if 'azure.tenant.id' in config['kms.credentials']:
            rule_conf['tenant.id'] = config['kms.credentials']['azure.tenant.id']

    avro_serializer = AvroSerializer(
        schema_registry_client,
        schema_str,
        user_to_dict,
        conf=ser_conf,
        rule_conf=rule_conf if rule_conf else None
    )

    string_serializer = StringSerializer('utf_8')

    # Configure Kafka producer for Confluent Cloud
    producer_conf = {
        'bootstrap.servers': config['kafka']['bootstrap.servers'],
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': config['kafka']['sasl.username'],
        'sasl.password': config['kafka']['sasl.password'],
    }

    producer = Producer(producer_conf)

    print(f"Producing user records to topic {topic} with encryption. ^C to exit.")
    print(f"Using KMS: {kms_type}")
    print(f"KEK Name: {kek_name}")

    try:
        while True:
            # Serve on_delivery callbacks from previous calls to produce()
            producer.poll(0.0)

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

            producer.produce(
                topic=topic,
                key=string_serializer(str(uuid4())),
                value=avro_serializer(user, SerializationContext(topic, MessageField.VALUE)),
                on_delivery=delivery_report,
            )
            producer.flush()
            
    except KeyboardInterrupt:
        print("\nShutting down...")
    except ValueError:
        print("Invalid input, discarding record...")
    finally:
        print("\nFlushing records...")
        producer.flush()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Confluent Kafka producer with field-level encryption"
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
