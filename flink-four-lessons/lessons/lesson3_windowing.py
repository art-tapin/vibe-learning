#!/usr/bin/env python3
"""
Lesson 3: Windowing Operations
==============================

Learn how to aggregate data over time windows in Flink.
Use Case: Real-time revenue analytics and business metrics
Key Takeaway: Windowing enables real-time analytics and monitoring
"""

import time
import random
import sys
import os
from datetime import datetime, timedelta
from collections import defaultdict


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


class WindowedAnalytics:
    """Simulates Flink's windowing capabilities"""
    
    def __init__(self, window_size_seconds=30):
        self.window_size = window_size_seconds
        self.sales_data = []
        self.windows_processed = 0
        self.total_revenue = 0.0
        self.window_results = []
        self.previous_revenue = 0
    
    def add_sale(self, sale_data):
        """Add a sale to the analytics"""
        order_id, customer_id, category, amount, timestamp = sale_data
        self.sales_data.append(sale_data)
        self.total_revenue += amount
    
    def process_window(self, window_start, window_end):
        """Process a time window of sales data"""
        # Filter sales within the window
        window_sales = [
            sale for sale in self.sales_data
            if window_start <= sale[4] <= window_end  # timestamp is at index 4
        ]
        
        if not window_sales:
            return None
        
        # Calculate metrics
        total_revenue = sum(sale[3] for sale in window_sales)  # amount is at index 3
        order_count = len(window_sales)
        avg_order_value = total_revenue / order_count if order_count > 0 else 0
        
        # Category breakdown
        category_sales = defaultdict(float)
        for sale in window_sales:
            category = sale[2]  # category is at index 2
            amount = sale[3]    # amount is at index 3
            category_sales[category] += amount
        
        # Top category
        top_category = max(category_sales.items(), key=lambda x: x[1]) if category_sales else ("None", 0)
        
        # Check for revenue anomalies
        anomaly = None
        if self.previous_revenue > 0:
            change_percent = (total_revenue - self.previous_revenue) / self.previous_revenue
            if abs(change_percent) > 0.5:  # 50% change threshold
                anomaly = {
                    'type': 'REVENUE_SPIKE' if change_percent > 0 else 'REVENUE_DROP',
                    'change_percent': round(change_percent * 100, 2)
                }
        
        self.windows_processed += 1
        self.previous_revenue = total_revenue
        
        result = {
            'window_start': window_start,
            'window_end': window_end,
            'total_revenue': round(total_revenue, 2),
            'order_count': order_count,
            'avg_order_value': round(avg_order_value, 2),
            'top_category': top_category[0],
            'top_category_revenue': round(top_category[1], 2),
            'category_breakdown': dict(category_sales),
            'anomaly': anomaly
        }
        
        self.window_results.append(result)
        return result


def generate_sales_data(count=25):
    """Generate sales events"""
    categories = ["Electronics", "Clothing", "Books", "Home", "Sports", "Beauty", "Toys", "Automotive"]
    sales = []
    
    for i in range(count):
        order_id = f"SALE-{i+1:06d}"
        customer_id = f"CUST-{random.randint(1000, 9999)}"
        category = random.choice(categories)
        amount = round(random.uniform(10, 1000), 2)
        timestamp = datetime.now() + timedelta(seconds=random.randint(0, 300))
        
        sales.append((order_id, customer_id, category, amount, timestamp))
    
    return sales


def run_lesson3():
    """Run Lesson 3: Windowing Operations"""
    print_section("🚀 Lesson 3: Windowing Operations", 
                  "Build real-time revenue analytics")
    
    wait_for_user("Ready to learn about windowing? Press Enter to begin...")
    
    # Step 1: What is Windowing?
    print_step(1, "What is Windowing?")
    print("""
Windowing divides continuous data streams into finite chunks for processing.

🔹 Time Windows: Group events by time periods
🔹 Count Windows: Group events by count
🔹 Session Windows: Group events by activity gaps

Key Benefits:
• Real-time aggregations
• Time-based analytics
• Pattern detection
• Performance optimization
    """)
    
    wait_for_user("Press Enter to see windowing strategies...")
    
    # Step 2: Windowing Strategies
    print_step(2, "Windowing Strategies")
    print("""
🪟 Tumbling Windows:
   • Fixed-size, non-overlapping windows
   • Example: Every 5 minutes
   • Use case: Regular reporting intervals
   
🔄 Sliding Windows:
   • Fixed-size, overlapping windows
   • Example: 10-minute window, 5-minute slide
   • Use case: Moving averages, trend analysis
   
📊 Session Windows:
   • Variable-size based on activity
   • Example: User session until inactivity
   • Use case: User behavior analysis
    """)
    
    wait_for_user("Press Enter to learn about Flink's windowing...")
    
    # Step 3: Flink Windowing
    print_step(3, "Flink's Windowing Capabilities")
    print("""
Flink provides powerful windowing operations:

⚡ Window Assigners:
   • TumblingProcessingTimeWindows
   • SlidingProcessingTimeWindows
   • SessionWindows
   • GlobalWindows

🔧 Window Functions:
   • ReduceFunction: Incremental aggregation
   • ProcessWindowFunction: Full window access
   • AggregateFunction: Custom aggregation

⏰ Time Types:
   • Processing Time: When event is processed
   • Event Time: When event actually occurred
   • Ingestion Time: When event entered system
    """)
    
    wait_for_user("Press Enter to start the live demo...")
    
    # Step 4: Live Demo
    print_section("🎬 Live Windowing Demo")
    print("""
We'll now simulate a real-time revenue analytics system:

1. Generate sales events over time
2. Process events with different window types
3. Calculate real-time metrics
4. Detect revenue anomalies
5. Show windowing in action
    """)
    
    wait_for_user("Press Enter to generate sales events...")
    
    # Generate sales data
    print("\n💰 Generating Sales Events...")
    print("-" * 40)
    sales_data = generate_sales_data(25)
    
    print("Sample Sales Events (Before Windowing):")
    for i, sale in enumerate(sales_data[:5]):
        order_id, customer_id, category, amount, timestamp = sale
        print(f"  {i+1}. {order_id}: {category} - ${amount} at {timestamp.strftime('%H:%M:%S')}")
    
    if len(sales_data) > 5:
        print(f"  ... and {len(sales_data) - 5} more sales")
    
    wait_for_user("Press Enter to start windowing processing...")
    
    # Create analytics
    analytics = WindowedAnalytics(window_size_seconds=30)
    
    print("\n🔄 Processing Sales with Windowing...")
    print("-" * 40)
    
    # Add sales to analytics
    for i, sale in enumerate(sales_data):
        order_id, customer_id, category, amount, timestamp = sale
        print(f"\n📊 Adding Sale {i+1}/{len(sales_data)}...")
        print(f"   Sale: {order_id} | {category} | ${amount} | {timestamp.strftime('%H:%M:%S')}")
        
        analytics.add_sale(sale)
        
        # Show current total
        print(f"   Running Total: ${analytics.total_revenue:.2f} from {len(analytics.sales_data)} sales")
        
        if i < len(sales_data) - 1:
            wait_for_user("Press Enter to add next sale...")
        else:
            wait_for_user("Press Enter to process windows...")
    
    # Process windows
    print("\n🪟 Processing Time Windows...")
    print("-" * 40)
    
    # Create time windows
    base_time = datetime.now() - timedelta(seconds=300)
    window_start = base_time
    
    for i in range(6):  # Process 6 windows
        window_end = window_start + timedelta(seconds=30)
        
        print(f"\n🪟 Processing Window {i+1}...")
        print(f"   Time Range: {window_start.strftime('%H:%M:%S')} - {window_end.strftime('%H:%M:%S')}")
        
        # Process window
        window_result = analytics.process_window(window_start, window_end)
        
        if window_result:
            print(f"   📊 Window Results:")
            print(f"      Revenue: ${window_result['total_revenue']}")
            print(f"      Orders: {window_result['order_count']}")
            print(f"      Avg Order: ${window_result['avg_order_value']}")
            print(f"      Top Category: {window_result['top_category']} (${window_result['top_category_revenue']})")
            
            # Show category breakdown
            if window_result['category_breakdown']:
                print(f"      Category Breakdown:")
                for category, revenue in sorted(window_result['category_breakdown'].items(), key=lambda x: x[1], reverse=True)[:3]:
                    print(f"        {category}: ${revenue:.2f}")
            
            # Show anomaly detection
            if window_result['anomaly']:
                print(f"   🚨 ANOMALY DETECTED: {window_result['anomaly']['type']}")
                print(f"      Change: {window_result['anomaly']['change_percent']}%")
        else:
            print(f"   📊 No sales in this window")
        
        window_start = window_end
        
        if i < 5:  # Don't wait after last window
            wait_for_user("Press Enter to process next window...")
        else:
            wait_for_user("Press Enter to see final results...")
    
    # Final results
    print_section("📊 Final Windowing Results")
    
    print("🪟 Window Processing Summary:")
    print("-" * 30)
    for i, result in enumerate(analytics.window_results):
        print(f"  Window {i+1}: ${result['total_revenue']} revenue, {result['order_count']} orders")
        if result['anomaly']:
            print(f"    🚨 {result['anomaly']['type']}: {result['anomaly']['change_percent']}% change")
    
    print(f"\n📈 Overall Statistics:")
    print(f"  Total Revenue: ${analytics.total_revenue:.2f}")
    print(f"  Total Sales: {len(analytics.sales_data)}")
    print(f"  Windows Processed: {analytics.windows_processed}")
    
    # Show top categories
    category_totals = defaultdict(float)
    for sale in analytics.sales_data:
        category_totals[sale[2]] += sale[3]
    
    print(f"\n🏆 Top Categories by Revenue:")
    print("-" * 30)
    for category, revenue in sorted(category_totals.items(), key=lambda x: x[1], reverse=True)[:5]:
        print(f"  {category}: ${revenue:.2f}")
    
    wait_for_user("Press Enter to see the key takeaway...")
    
    # Key takeaway
    print_section("🎯 Key Takeaway")
    print("""
Windowing enables real-time analytics and monitoring because:

✅ Time-based Aggregations: Group events by time periods
✅ Real-time Dashboards: Live metrics and KPIs
✅ Pattern Detection: Identify trends and anomalies
✅ Performance Optimization: Process data in manageable chunks
✅ Flexible Analysis: Multiple window types for different use cases
✅ Scalable Processing: Handle high-volume data efficiently

Windowing unlocks powerful capabilities:
• Real-time business intelligence
• Live monitoring and alerting
• Trend analysis and forecasting
• Performance optimization

Next: Run 'make lesson4' to learn about stream joining
    """)
    
    print("\n✅ Lesson 3 Complete!")
    wait_for_user("Press Enter to exit this lesson...")


if __name__ == "__main__":
    run_lesson3()