#!/usr/bin/env python3
"""
Real-time Message Consumer
This program listens for messages and displays them instantly
"""

from datetime import datetime
from kafka import KafkaConsumer
import simple_message_pb2  # Our generated protobuf code

def create_consumer():
    """Create Kafka consumer - this connects us to Kafka"""
    print("🚀 Creating Kafka consumer...")
    
    consumer = KafkaConsumer(
        'simple-messages',              # Topic name - like a mailbox
        bootstrap_servers='localhost:9092',  # Where to find Kafka
        group_id='simple-group',        # Consumer group (for load balancing)
        value_deserializer=lambda m: m,     # Keep messages as raw bytes
        auto_offset_reset='latest'      # Only read NEW messages
    )
    
    print("✅ Consumer connected!")
    print("👀 Watching for messages... (type in producer terminal!)\n")
    return consumer


def parse_protobuf_message(raw_bytes):
    """Parse protobuf from bytes - convert bytes back to Python object"""
    
    # Create an empty message object
    msg = simple_message_pb2.SimpleMessage()
    
    # Parse the bytes into the message object
    msg.ParseFromString(raw_bytes)
    
    return msg


def display_message(msg):
    """Display message with emoji - make it pretty for humans"""
    
    # Convert timestamp to readable time
    timestamp = datetime.fromtimestamp(msg.timestamp).strftime('%H:%M:%S')
    
    # Choose emoji based on message type
    if msg.message_type == 'chat':
        emoji = '💬'
    elif msg.message_type == 'buy':
        emoji = '💰'
    elif msg.message_type == 'click':
        emoji = '👆'
    else:
        emoji = '📝'
    
    # Print the formatted message
    print(f"{emoji} [{timestamp}] {msg.user_id}: {msg.content}")



def start_listening():
    """Main loop - this is where the real-time magic happens"""
    consumer = create_consumer()
    
    try:
        # This loop runs forever, waiting for messages
        for message in consumer:
            # Parse the raw bytes into a message object
            parsed_msg = parse_protobuf_message(message.value)
            
            # Display the message immediately
            display_message(parsed_msg)
            
    except KeyboardInterrupt:
        print("\n👋 Stopping consumer...")
    finally:
        consumer.close()

        

if __name__ == "__main__":
    print("Simple Protobuf Consumer - Real-time Message Display")
    print("=" * 50)
    start_listening()
