#!/usr/bin/env python3
"""
Lesson 1: Basic Stream Processing
=================================

Learn stream processing fundamentals with Flink.
Use Case: Process e-commerce orders in real-time
Key Takeaway: Flink excels at high-volume, continuous data streams
"""

import time
import random
import sys
import os
from datetime import datetime


def is_interactive():
    """Check if running in interactive mode"""
    return sys.stdin.isatty() and os.getenv('INTERACTIVE', 'true').lower() == 'true'


def wait_for_user(message="Press Enter to continue..."):
    """Wait for user to press Enter (only in interactive mode)"""
    if is_interactive():
        input(f"\n{message}")
    else:
        print(f"\n{message}")
        time.sleep(1)


def print_section(title, content=""):
    """Print a formatted section"""
    print(f"\n{'='*50}")
    print(f"📚 {title}")
    print('='*50)
    if content:
        print(content)


def print_step(step_num, title, content=""):
    """Print a formatted step"""
    print(f"\n🔹 Step {step_num}: {title}")
    print("-" * 40)
    if content:
        print(content)


class StreamProcessor:
    """Simulates Apache Flink stream processing"""
    
    def __init__(self):
        self.processed_count = 0
        self.high_value_count = 0
    
    def process_order(self, order_data):
        """Process a single order event"""
        order_id, customer_id, product_id, amount, timestamp = order_data
        
        # Calculate tax (10%)
        tax = amount * 0.1
        total = amount + tax
        
        self.processed_count += 1
        
        # Check if high-value order
        if amount >= 500:
            self.high_value_count += 1
            return {
                'type': 'HIGH_VALUE_ORDER',
                'order_id': order_id,
                'customer_id': customer_id,
                'product_id': product_id,
                'amount': amount,
                'tax': round(tax, 2),
                'total': round(total, 2),
                'timestamp': timestamp
            }
        else:
            return {
                'type': 'REGULAR_ORDER',
                'order_id': order_id,
                'customer_id': customer_id,
                'product_id': product_id,
                'amount': amount,
                'tax': round(tax, 2),
                'total': round(total, 2),
                'timestamp': timestamp
            }
    
    def get_statistics(self):
        """Get processing statistics"""
        return {
            'total_processed': self.processed_count,
            'high_value_orders': self.high_value_count,
            'high_value_percentage': (self.high_value_count / self.processed_count * 100) if self.processed_count > 0 else 0
        }


def generate_order_events(count=20):
    """Generate sample order events"""
    products = ["laptop", "phone", "tablet", "headphones", "keyboard", "mouse", "monitor", "camera"]
    orders = []
    
    for i in range(count):
        order_id = f"ORD-{i+1:06d}"
        customer_id = f"CUST-{random.randint(1000, 9999)}"
        product_id = random.choice(products)
        amount = round(random.uniform(10, 1000), 2)
        timestamp = datetime.now()
        
        orders.append((order_id, customer_id, product_id, amount, timestamp))
    
    return orders


def run_lesson1():
    """Run Lesson 1: Basic Stream Processing"""
    print_section("🚀 Lesson 1: Basic Stream Processing", 
                  "Build a real-time order processing system")
    
    wait_for_user("Ready to start? Press Enter to begin...")
    
    # Step 1: What is Stream Processing?
    print_step(1, "What is Stream Processing?")
    print("""
Stream processing handles data as it arrives, not in batches.

🔹 Batch Processing: Data → Store → Process Later → Results
🔹 Stream Processing: Data → Process Immediately → Results

Benefits:
• Real-time insights
• Low latency (milliseconds)
• Continuous processing
• Horizontal scaling
    """)
    
    wait_for_user("Press Enter to see our use case...")
    
    # Step 2: Our Use Case
    print_step(2, "E-commerce Order Processing")
    print("""
We're building a real-time order processing system:

Business Requirements:
• Process orders as they arrive (real-time)
• Identify high-value orders (≥ $500) immediately
• Calculate taxes automatically
• Provide instant feedback

Why Stream Processing?
• Orders arrive continuously
• Need immediate responses
• High volume (thousands per second)
• Real-time fraud detection
    """)
    
    wait_for_user("Press Enter to see Flink alternatives...")
    
    # Step 3: Flink vs Alternatives
    print_step(3, "Flink vs Alternatives")
    print("""
🤔 Why Flink for Stream Processing?

✅ Apache Flink:
   • True stream processing (not micro-batching)
   • Low latency (milliseconds)
   • High throughput (millions of events/second)
   • Rich windowing operations
   • Excellent state management

🔄 Apache Spark Streaming:
   • Micro-batch processing
   • Higher latency (seconds)
   • Good for existing Spark ecosystems

📨 Apache Kafka Streams:
   • Embedded in Kafka
   • Simpler setup
   • Limited to Kafka ecosystem

☁️ Cloud Services (AWS Kinesis, Google Dataflow):
   • Managed service
   • Easy setup
   • Vendor lock-in
   • Higher cost
    """)
    
    wait_for_user("Press Enter to start the live demo...")
    
    # Step 4: Live Demo
    print_section("🎬 Live Stream Processing Demo")
    print("""
We'll now simulate a real-time order processing system:

1. Generate sample order events
2. Process each order with Flink-like operations
3. Filter high-value orders
4. Show real-time statistics
5. Demonstrate the power of stream processing
    """)
    
    wait_for_user("Press Enter to generate order events...")
    
    # Generate and show raw data
    print("\n📦 Generating Sample Order Events...")
    print("-" * 40)
    orders = generate_order_events(20)
    
    print("Raw Order Data (Before Processing):")
    for i, order in enumerate(orders[:5]):  # Show first 5
        order_id, customer_id, product_id, amount, timestamp = order
        print(f"  {i+1}. {order_id}: {customer_id} bought {product_id} for ${amount}")
    
    if len(orders) > 5:
        print(f"  ... and {len(orders) - 5} more orders")
    
    wait_for_user("Press Enter to start processing orders...")
    
    # Create processor and process orders
    processor = StreamProcessor()
    
    print("\n🔄 Processing Orders with Stream Processing...")
    print("-" * 40)
    
    high_value_orders = []
    
    # Process each order
    for i, order in enumerate(orders):
        print(f"\n📊 Processing Order {i+1}/{len(orders)}...")
        
        # Show before processing
        order_id, customer_id, product_id, amount, timestamp = order
        print(f"   Input: {order_id} | Customer: {customer_id} | Product: {product_id} | Amount: ${amount}")
        
        # Process the order
        result = processor.process_order(order)
        
        # Show after processing
        if result['type'] == 'HIGH_VALUE_ORDER':
            high_value_orders.append(result)
            print(f"   🔥 HIGH-VALUE DETECTED!")
            print(f"   Output: Tax: ${result['tax']} | Total: ${result['total']}")
        else:
            print(f"   📦 Regular Order")
            print(f"   Output: Tax: ${result['tax']} | Total: ${result['total']}")
        
        # Show processing statistics
        stats = processor.get_statistics()
        print(f"   📈 Stats: {stats['total_processed']} processed, {stats['high_value_orders']} high-value ({stats['high_value_percentage']:.1f}%)")
        
        # Wait for user to continue
        if i < len(orders) - 1:  # Don't wait after last order
            wait_for_user("Press Enter to process next order...")
        else:
            wait_for_user("Press Enter to see final results...")
    
    # Final results
    print_section("📊 Final Processing Results")
    
    print("🔥 High-Value Orders Detected:")
    print("-" * 30)
    for order in high_value_orders:
        print(f"  {order['order_id']}: {order['customer_id']} | {order['product_id']} | ${order['amount']} → ${order['total']}")
    
    print(f"\n📈 Final Statistics:")
    final_stats = processor.get_statistics()
    print(f"  Total Orders Processed: {final_stats['total_processed']}")
    print(f"  High-Value Orders: {final_stats['high_value_orders']}")
    print(f"  High-Value Percentage: {final_stats['high_value_percentage']:.1f}%")
    
    wait_for_user("Press Enter to see the key takeaway...")
    
    # Key takeaway
    print_section("🎯 Key Takeaway")
    print("""
Flink excels at processing high-volume, continuous data streams because:

✅ Real-time Processing: Orders processed as they arrive
✅ High Throughput: Millions of events per second
✅ Low Latency: Sub-second processing times
✅ Scalability: Horizontal scaling across machines
✅ Fault Tolerance: Continues processing even if servers fail
✅ Rich Operations: Filtering, transformation, aggregation

Next: Run 'make lesson2' to learn about stateful processing
    """)
    
    print("\n✅ Lesson 1 Complete!")
    wait_for_user("Press Enter to exit this lesson...")


if __name__ == "__main__":
    run_lesson1()