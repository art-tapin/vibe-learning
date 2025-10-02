#!/usr/bin/env python3
"""
Flink Stream Processing Animation
================================

Simple, intuitive demonstration of how Apache Flink processes orders.
Focus on one concept at a time with clear visual flow.

Run with: python3 flink_animation.py
"""

import time
import random
import os
import sys
from datetime import datetime


def clear_screen():
    """Clear the terminal screen"""
    os.system('clear' if os.name == 'posix' else 'cls')


def wait_for_user(message="Press Enter to continue..."):
    """Wait for user to press Enter"""
    input(f"\n{message}")


def print_header():
    """Print the animation header"""
    print("=" * 60)
    print("🚀 FLINK STREAM PROCESSING")
    print("=" * 60)


def show_order(order, stage=""):
    """Show a simple order display"""
    print(f"\n📦 ORDER: {order[0]} | Customer: {order[1]} | Product: {order[2]} | Amount: ${order[3]}")
    if stage:
        print(f"📍 Stage: {stage}")


def animate_simple_flow():
    """Simple, intuitive animation"""
    
    # Generate one sample order
    products = ["laptop", "phone", "tablet", "headphones", "keyboard", "mouse", "monitor", "camera"]
    order_id = "ORD-000001"
    customer_id = f"CUST-{random.randint(1000, 9999)}"
    product_id = random.choice(products)
    amount = round(random.uniform(10, 1000), 2)
    timestamp = datetime.now()
    
    order = (order_id, customer_id, product_id, amount, timestamp)
    
    clear_screen()
    print_header()
    print("\n🎬 Let's follow one order through Flink's processing pipeline")
    print("   We'll see how the order data changes at each stage")
    
    wait_for_user("Press Enter to start...")
    
    # Stage 1: Original Order
    clear_screen()
    print_header()
    show_order(order, "ORIGINAL ORDER")
    
    print(f"\n📥 Step 1: Order arrives from website")
    print(f"   This is our raw order data")
    print(f"   No processing has happened yet")
    
    wait_for_user("Press Enter to process this order...")
    
    # Stage 2: Add Tax
    clear_screen()
    print_header()
    show_order(order, "ADDING TAX")
    
    print(f"\n⚡ Step 2: Flink calculates tax")
    tax = amount * 0.1
    print(f"   Tax = ${amount} × 10% = ${tax:.2f}")
    
    # Create order with tax
    order_with_tax = order + (round(tax, 2),)
    
    print(f"\n📦 Updated Order:")
    print(f"   Order: {order_with_tax[0]} | Amount: ${order_with_tax[3]} | Tax: ${order_with_tax[5]}")
    
    wait_for_user("Press Enter to calculate total...")
    
    # Stage 3: Calculate Total
    clear_screen()
    print_header()
    show_order(order_with_tax, "CALCULATING TOTAL")
    
    print(f"\n💰 Step 3: Flink calculates total")
    total = amount + tax
    print(f"   Total = ${amount} + ${tax:.2f} = ${total:.2f}")
    
    # Create final order
    final_order = order_with_tax + (round(total, 2),)
    
    print(f"\n📦 Final Order:")
    print(f"   Order: {final_order[0]} | Amount: ${final_order[3]} | Tax: ${final_order[5]} | Total: ${final_order[6]}")
    
    wait_for_user("Press Enter to check if it's a high-value order...")
    
    # Stage 4: Check High Value
    clear_screen()
    print_header()
    show_order(final_order, "CHECKING VALUE")
    
    print(f"\n🔍 Step 4: Flink checks if order is high-value")
    print(f"   High-value = amount ≥ $500")
    print(f"   Our order: ${amount} ≥ $500? {'YES' if amount >= 500 else 'NO'}")
    
    if amount >= 500:
        print(f"\n🔥 HIGH-VALUE ORDER!")
        print(f"   This order will get special processing")
    else:
        print(f"\n📦 Regular Order")
        print(f"   This order gets standard processing")
    
    wait_for_user("Press Enter to see the result...")
    
    # Stage 5: Final Result
    clear_screen()
    print_header()
    show_order(final_order, "PROCESSING COMPLETE")
    
    print(f"\n✅ Step 5: Order processed successfully!")
    print(f"   Processing time: {random.randint(50, 200)}ms")
    print(f"   Result sent to: {'High-value pipeline' if amount >= 500 else 'Standard pipeline'}")
    
    print(f"\n🎯 What we learned:")
    print(f"   • Flink processes data step by step")
    print(f"   • Each step transforms the data")
    print(f"   • Processing happens in real-time")
    print(f"   • Results are sent to different systems")
    
    wait_for_user("Press Enter to see the complete pipeline...")
    
    # Final Pipeline View
    clear_screen()
    print_header()
    
    print(f"\n🔄 COMPLETE FLINK PIPELINE")
    print("=" * 60)
    print(f"📥 Input:  Order arrives")
    print(f"   ↓")
    print(f"⚡ Step 1: Calculate tax")
    print(f"   ↓")
    print(f"💰 Step 2: Calculate total")
    print(f"   ↓")
    print(f"🔍 Step 3: Check if high-value")
    print(f"   ↓")
    print(f"📤 Output: Send to appropriate system")
    
    print(f"\n📊 Our Order Journey:")
    print(f"   Original: ${amount}")
    print(f"   + Tax: ${final_order[5]}")
    print(f"   = Total: ${final_order[6]}")
    print(f"   → {'High-value' if amount >= 500 else 'Standard'} processing")
    
    print(f"\n🎉 That's how Flink processes data!")
    print(f"   Fast, reliable, and real-time")
    
    wait_for_user("Press Enter to exit...")


def main():
    """Main animation function"""
    try:
        animate_simple_flow()
    except KeyboardInterrupt:
        print(f"\n\n⏹️  Animation stopped")
        print(f"Thanks for watching!")
    except Exception as e:
        print(f"\n❌ Error: {e}")
    finally:
        print(f"\n🎬 Animation complete!")
        print(f"Run 'make lesson1' to start the interactive tutorial")


if __name__ == "__main__":
    main()