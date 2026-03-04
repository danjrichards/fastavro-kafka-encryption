#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Simple Kafka consumer using kafka-python and fastavro for Confluent Cloud.

This example demonstrates:
- Connecting to Confluent Cloud with SASL/SSL
- Deserializing Avro messages using fastavro
- Consuming messages from a Kafka topic
"""

import argparse
import configparser
import io

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import fastavro


def load_avro_schema(schema_file):
    """Load Avro schema from file."""
    with open(schema_file, 'r') as f:
        return fastavro.schema.load_schema(schema_file)


def avro_deserializer(schema):
    """
    Create an Avro deserializer function.

    Args:
        schema: Parsed Avro schema

    Returns:
        Deserializer function that converts Avro bytes to dict
    """
    def deserialize(bytes_data):
        if bytes_data is None:
            return None

        bytes_reader = io.BytesIO(bytes_data)
        return fastavro.schemaless_reader(bytes_reader, schema)

    return deserialize


def load_config(config_file):
    """Load configuration from INI file."""
    config = configparser.ConfigParser()
    config.read(config_file)
    return config


def main(args):
    # Load configuration
    config = load_config(args.config)

    # Load Avro schema
    schema = load_avro_schema(args.schema)

    # Create Avro deserializer
    deserializer = avro_deserializer(schema)

    # Configure Kafka consumer for Confluent Cloud
    consumer_config = {
        'bootstrap_servers': config['kafka']['bootstrap.servers'],
        'security_protocol': 'SASL_SSL',
        'sasl_mechanism': 'PLAIN',
        'sasl_plain_username': config['kafka']['sasl.username'],
        'sasl_plain_password': config['kafka']['sasl.password'],
        'value_deserializer': deserializer,
        'key_deserializer': lambda v: v.decode('utf-8') if v else None,
        'group_id': args.group,
        'auto_offset_reset': 'earliest',
        'enable_auto_commit': True,
    }

    # Create consumer
    consumer = KafkaConsumer(args.topic, **consumer_config)

    print(f"Consuming user records from topic {args.topic}. ^C to exit.")

    try:
        for message in consumer:
            user_record = message.value
            print(f"\nReceived record:")
            print(f"  Key: {message.key}")
            print(f"  Name: {user_record['name']}")
            print(f"  Address: {user_record['address']}")
            print(f"  Favorite Number: {user_record['favorite_number']}")
            print(f"  Favorite Color: {user_record['favorite_color']}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")

    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        consumer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description="Kafka consumer using kafka-python and fastavro"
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
    parser.add_argument(
        '-g', '--group',
        default='kafka-python-consumer-group',
        help='Consumer group ID (default: kafka-python-consumer-group)'
    )

    main(parser.parse_args())
