#!/usr/bin/env python3
"""
Real-time Message Producer
This program sends messages that appear instantly in the consumer
"""

import time
from kafka import KafkaProducer
import simple_message_pb2  # Our generated protobuf code

def create_producer():
    """Create Kafka producer - this lets us send messages"""
    print("🚀 Creating Kafka producer...")
    
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',  # Where to find Kafka
        value_serializer=lambda v: v        # Send raw bytes (we'll serialize ourselves)
    )
    
    print("✅ Producer connected!")
    return producer


def send_protobuf_message(producer, user, msg_type, content):
    """Send a protobuf message - this is where serialization happens"""
    
    # Step 1: Create protobuf message object
    msg = simple_message_pb2.SimpleMessage()
    msg.user_id = user
    msg.message_type = msg_type
    msg.content = content
    msg.timestamp = int(time.time())  # Current time as Unix timestamp
    
    # Step 2: Convert to bytes (SERIALIZATION!)
    message_bytes = msg.SerializeToString()
    
    # Step 3: Send to Kafka topic
    producer.send('simple-messages', message_bytes)
    producer.flush()  # Make sure it's sent immediately
    
    # Show what we did
    print(f"✅ Sent: {user} -> {msg_type}: {content}")
    print(f"📦 Message size: {len(message_bytes)} bytes")


def interactive_mode():
    """Interactive mode where you type messages and see them appear"""
    producer = create_producer()
    
    print("\n" + "="*50)
    print("💬 REAL-TIME PROTOBUF PRODUCER")
    print("="*50)
    print("Type: <command> <user> <message>")
    print("Commands: chat, buy, click")
    print("Examples:")
    print("  chat alice hello world")
    print("  buy bob laptop 999")
    print("  click charlie submit_button")
    print("Type 'quit' to exit")
    print("="*50)
    
    while True:
        try:
            # Get user input
            user_input = input("\n> ").strip()
            
            # Check for quit command
            if user_input.lower() == 'quit':
                break
            
            # Parse the command
            parts = user_input.split()
            if len(parts) < 3:
                print("❌ Need: <command> <user> <message>")
                print("   Try: chat alice hello")
                continue
            
            # Extract parts
            command = parts[0]      # chat, buy, click
            user = parts[1]         # alice, bob, charlie
            message = " ".join(parts[2:])  # rest is the message
            
            # Send the message
            send_protobuf_message(producer, user, command, message)
            
        except KeyboardInterrupt:
            break
    
    print("👋 Closing producer...")
    producer.close()

if __name__ == "__main__":
    interactive_mode()
