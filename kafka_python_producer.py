#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Simple Kafka producer using kafka-python and fastavro for Confluent Cloud.

This example demonstrates:
- Connecting to Confluent Cloud with SASL/SSL
- Serializing messages with Avro using fastavro
- Publishing messages to a Kafka topic
"""

import argparse
import configparser
import io
from uuid import uuid4

from kafka import KafkaProducer
from kafka.errors import KafkaError
import fastavro


class User:
    """
    User record

    Args:
        name (str): User's name
        favorite_number (int): User's favorite number
        favorite_color (str): User's favorite color
        address (str): User's address
    """

    def __init__(self, name, address, favorite_number, favorite_color):
        self.name = name
        self.favorite_number = favorite_number
        self.favorite_color = favorite_color
        self.address = address

    def to_dict(self):
        """Convert User instance to dict for serialization."""
        return {
            'name': self.name,
            'favorite_number': self.favorite_number,
            'favorite_color': self.favorite_color,
            'address': self.address
        }


def load_avro_schema(schema_file):
    """Load Avro schema from file."""
    with open(schema_file, 'r') as f:
        return fastavro.schema.load_schema(schema_file)


def avro_serializer(schema):
    """
    Create an Avro serializer function.

    Args:
        schema: Parsed Avro schema

    Returns:
        Serializer function that converts User objects to Avro bytes
    """
    def serialize(user):
        if user is None:
            return None

        bytes_writer = io.BytesIO()
        fastavro.schemaless_writer(bytes_writer, schema, user.to_dict())
        return bytes_writer.getvalue()

    return serialize


def load_config(config_file):
    """Load configuration from INI file."""
    config = configparser.ConfigParser()
    config.read(config_file)
    return config


def delivery_callback(record_metadata, exception):
    """
    Callback for message delivery reports.

    Args:
        record_metadata: Metadata about the delivered message
        exception: Exception if delivery failed, None on success
    """
    if exception:
        print(f'Delivery failed: {exception}')
    else:
        print(f'Message delivered to {record_metadata.topic} '
              f'[{record_metadata.partition}] at offset {record_metadata.offset}')


def main(args):
    # Load configuration
    config = load_config(args.config)

    # Load Avro schema
    schema = load_avro_schema(args.schema)

    # Create Avro serializer
    serializer = avro_serializer(schema)

    # Configure Kafka producer for Confluent Cloud
    producer_config = {
        'bootstrap_servers': config['kafka']['bootstrap.servers'],
        'security_protocol': 'SASL_SSL',
        'sasl_mechanism': 'PLAIN',
        'sasl_plain_username': config['kafka']['sasl.username'],
        'sasl_plain_password': config['kafka']['sasl.password'],
        'value_serializer': serializer,
        'key_serializer': lambda v: v.encode('utf-8') if v else None,
    }

    # Create producer
    producer = KafkaProducer(**producer_config)

    topic = args.topic

    print(f"Producing user records to topic {topic}. ^C to exit.")

    try:
        while True:
            user_name = input("Enter name: ")
            user_address = input("Enter address: ")
            user_favorite_number = int(input("Enter favorite number: "))
            user_favorite_color = input("Enter favorite color: ")

            user = User(
                name=user_name,
                address=user_address,
                favorite_color=user_favorite_color,
                favorite_number=user_favorite_number
            )

            # Produce message
            key = str(uuid4())
            future = producer.send(topic, key=key, value=user)

            # Add callback for delivery confirmation
            future.add_callback(
                lambda metadata: delivery_callback(metadata, None)
            ).add_errback(
                lambda exc: delivery_callback(None, exc)
            )

    except KeyboardInterrupt:
        print("\nShutting down...")
    except ValueError:
        print("Invalid input, discarding record...")
    finally:
        print("\nFlushing records...")
        producer.flush()
        producer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Kafka producer using kafka-python and fastavro"
    )
    parser.add_argument(
        '-c', '--config',
        default='config.ini',
        help='Configuration file (default: config.ini)'
    )
    parser.add_argument(
        '-s', '--schema',
        default='user.avsc',
        help='Avro schema file (default: user.avsc)'
    )
    parser.add_argument(
        '-t', '--topic',
        default='user-topic',
        help='Topic name (default: user-topic)'
    )

    main(parser.parse_args())
