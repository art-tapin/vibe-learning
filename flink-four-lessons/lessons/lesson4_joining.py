#!/usr/bin/env python3
"""
Lesson 4: Stream Joining
========================

Learn how to join multiple data streams in Flink.
Use Case: Fraud detection by correlating orders with user behavior and payment data
Key Takeaway: Stream joining enables complex event correlation and pattern detection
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


class StreamJoiner:
    """Simulates Flink's stream joining capabilities"""
    
    def __init__(self):
        self.orders = {}
        self.behavior_events = defaultdict(list)
        self.payment_events = {}
        self.customer_profiles = defaultdict(lambda: {
            'recent_orders': [],
            'common_payment_methods': set(),
            'avg_order_amount': 0,
            'total_orders': 0,
            'behavior_history': []
        })
        self.fraud_alerts = []
        self.alerts_generated = 0
        self.total_events_processed = 0
    
    def add_order(self, order_data):
        """Add an order event"""
        order_id, customer_id, amount, payment_method, timestamp = order_data
        self.orders[order_id] = order_data
        self.total_events_processed += 1
        
        # Update customer profile
        profile = self.customer_profiles[customer_id]
        profile['recent_orders'].append(order_data)
        profile['common_payment_methods'].add(payment_method)
        profile['total_orders'] += 1
        
        # Keep only recent orders (last 20)
        if len(profile['recent_orders']) > 20:
            profile['recent_orders'] = profile['recent_orders'][-20:]
        
        # Update average order amount
        total_amount = sum(order[2] for order in profile['recent_orders'])  # amount is at index 2
        profile['avg_order_amount'] = total_amount / len(profile['recent_orders'])
        
        return self._analyze_order_fraud(order_data, profile)
    
    def add_behavior(self, behavior_data):
        """Add a behavior event"""
        customer_id, event_type, timestamp = behavior_data
        self.behavior_events[customer_id].append(behavior_data)
        self.total_events_processed += 1
        
        # Update customer profile
        profile = self.customer_profiles[customer_id]
        profile['behavior_history'].append(behavior_data)
        
        # Keep only recent behavior (last 10 events)
        if len(profile['behavior_history']) > 10:
            profile['behavior_history'] = profile['behavior_history'][-10:]
        
        # Keep only recent behavior in joiner (last 10 events)
        if len(self.behavior_events[customer_id]) > 10:
            self.behavior_events[customer_id] = self.behavior_events[customer_id][-10:]
    
    def add_payment(self, payment_data):
        """Add a payment event"""
        order_id, customer_id, payment_status, risk_score, timestamp = payment_data
        self.payment_events[order_id] = payment_data
        self.total_events_processed += 1
        
        # Get the original order
        if order_id in self.orders:
            order_data = self.orders[order_id]
            return self._analyze_payment_fraud(order_data, payment_data)
        
        return []
    
    def _analyze_order_fraud(self, order_data, profile):
        """Analyze order for fraud indicators"""
        order_id, customer_id, amount, payment_method, timestamp = order_data
        indicators = []
        
        # Check for unusual spending patterns
        if profile['avg_order_amount'] > 0 and amount > profile['avg_order_amount'] * 3:
            indicators.append("Unusually high amount")
        
        # Check for rapid successive orders
        recent_orders = [o for o in profile['recent_orders'] 
                       if (timestamp - o[4]).total_seconds() < 300]  # 5 minutes
        if len(recent_orders) > 3:
            indicators.append("Rapid successive orders")
        
        # Check for unusual payment methods
        if payment_method not in profile['common_payment_methods']:
            indicators.append("Unusual payment method")
        
        # Check for behavior anomalies
        recent_behavior = profile['behavior_history']
        if len(recent_behavior) < 2 and amount > 500:  # Very few behavior events before large order
            indicators.append("Large order with minimal browsing")
        
        if indicators:
            alert = {
                'type': 'FRAUD_DETECTED',
                'order_id': order_id,
                'customer_id': customer_id,
                'amount': amount,
                'indicators': indicators,
                'timestamp': timestamp,
                'severity': self._calculate_fraud_severity(indicators)
            }
            self.fraud_alerts.append(alert)
            self.alerts_generated += 1
            return [alert]
        
        return []
    
    def _analyze_payment_fraud(self, order_data, payment_data):
        """Analyze payment for fraud"""
        order_id, customer_id, amount, payment_method, order_timestamp = order_data
        payment_order_id, payment_customer_id, payment_status, risk_score, payment_timestamp = payment_data
        
        alerts = []
        
        if payment_status == 'declined' and risk_score > 70:
            alert = {
                'type': 'HIGH_RISK_PAYMENT',
                'order_id': order_id,
                'customer_id': customer_id,
                'risk_score': risk_score,
                'payment_status': payment_status,
                'amount': amount,
                'timestamp': payment_timestamp
            }
            alerts.append(alert)
            self.fraud_alerts.append(alert)
            self.alerts_generated += 1
        
        return alerts
    
    def _calculate_fraud_severity(self, indicators):
        """Calculate fraud severity score"""
        severity_scores = {
            "Unusually high amount": 3,
            "Rapid successive orders": 2,
            "Unusual payment method": 1,
            "Large order with minimal browsing": 2
        }
        
        total_score = sum(severity_scores.get(indicator, 1) for indicator in indicators)
        
        if total_score >= 5:
            return "HIGH"
        elif total_score >= 3:
            return "MEDIUM"
        else:
            return "LOW"
    
    def get_statistics(self):
        """Get processing statistics"""
        return {
            'total_events': self.total_events_processed,
            'total_orders': len(self.orders),
            'total_behavior_events': sum(len(events) for events in self.behavior_events.values()),
            'total_payment_events': len(self.payment_events),
            'fraud_alerts': self.alerts_generated,
            'customers_tracked': len(self.customer_profiles)
        }


def generate_correlated_events(count=8):
    """Generate correlated events for fraud detection"""
    customers = [f"CUST-{i:04d}" for i in range(100, 150)]
    payment_methods = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay"]
    
    all_events = []
    
    for i in range(count):
        customer_id = random.choice(customers)
        timestamp = datetime.now() + timedelta(seconds=random.randint(0, 60))
        
        # Generate order event
        order_id = f"ORD-{i+1:06d}"
        amount = round(random.uniform(50, 2000), 2)
        payment_method = random.choice(payment_methods)
        
        all_events.append(('order', order_id, customer_id, amount, payment_method, timestamp))
        
        # Generate behavior events
        behavior_types = ['login', 'browse', 'add_to_cart', 'checkout']
        for j in range(random.randint(1, 3)):
            behavior_type = random.choice(behavior_types)
            behavior_time = timestamp - timedelta(minutes=random.randint(1, 30))
            all_events.append(('behavior', customer_id, behavior_type, behavior_time))
        
        # Generate payment event
        payment_status = random.choices(['approved', 'declined'], weights=[0.8, 0.2])[0]
        risk_score = random.randint(0, 100)
        payment_time = timestamp + timedelta(seconds=random.randint(1, 10))
        
        all_events.append(('payment', order_id, customer_id, payment_status, risk_score, payment_time))
    
    return all_events


def run_lesson4():
    """Run Lesson 4: Stream Joining"""
    print_section("🚀 Lesson 4: Stream Joining", 
                  "Build fraud detection with stream correlation")
    
    wait_for_user("Ready to learn about stream joining? Press Enter to begin...")
    
    # Step 1: What is Stream Joining?
    print_step(1, "What is Stream Joining?")
    print("""
Stream joining combines multiple data streams to create a unified view.

🔹 Inner Join: Only events that match in both streams
🔹 Left Join: All events from left stream, matching from right
🔹 Right Join: All events from right stream, matching from left
🔹 Full Outer Join: All events from both streams

Key Benefits:
• Complex event correlation
• Fraud detection and prevention
• Real-time decision making
• Unified data view
    """)
    
    wait_for_user("Press Enter to see why stream joining matters...")
    
    # Step 2: Why Stream Joining?
    print_step(2, "Why Do We Need Stream Joining?")
    print("""
Real-world applications need to correlate events from multiple sources:

🎯 Fraud Detection:
   • Correlate orders with user behavior
   • Match payments with risk scores
   • Detect suspicious patterns across streams

🎯 Customer Experience:
   • Personalize based on behavior history
   • Provide real-time recommendations
   • Track customer journey across touchpoints

🎯 Business Intelligence:
   • Combine sales with marketing data
   • Correlate events with business outcomes
   • Build comprehensive customer profiles
    """)
    
    wait_for_user("Press Enter to learn about Flink's joining capabilities...")
    
    # Step 3: Flink Stream Joining
    print_step(3, "Flink's Stream Joining Capabilities")
    print("""
Flink provides powerful stream joining operations:

🔗 Join Types:
   • Inner Join: Matching events only
   • Left Join: All left events, matching right
   • Right Join: All right events, matching left
   • Full Outer Join: All events from both streams

⚡ Join Functions:
   • CoProcessFunction: Custom join logic
   • KeyedCoProcessFunction: Key-based joining
   • ProcessJoinFunction: Window-based joining
   • CoMapFunction: Simple transformation

🎯 Join Strategies:
   • Time-based: Join events within time windows
   • Key-based: Join events with same key
   • Custom: Business logic-based joining
    """)
    
    wait_for_user("Press Enter to start the live demo...")
    
    # Step 4: Live Demo
    print_section("🎬 Live Stream Joining Demo")
    print("""
We'll now simulate a fraud detection system that joins multiple streams:

1. Generate correlated events (orders, behavior, payments)
2. Join events across different streams
3. Detect fraud patterns through correlation
4. Show how joining enables complex analysis
5. Demonstrate real-time fraud detection
    """)
    
    wait_for_user("Press Enter to generate correlated events...")
    
    # Generate events
    print("\n🔄 Generating Correlated Events...")
    print("-" * 40)
    events = generate_correlated_events(8)
    
    print("Sample Correlated Events (Before Joining):")
    order_events = [e for e in events if e[0] == 'order']
    behavior_events = [e for e in events if e[0] == 'behavior']
    payment_events = [e for e in events if e[0] == 'payment']
    
    print(f"  📦 Orders: {len(order_events)}")
    print(f"  👤 Behavior Events: {len(behavior_events)}")
    print(f"  💳 Payment Events: {len(payment_events)}")
    
    print("\nSample Events:")
    for i, event in enumerate(events[:5]):
        event_type = event[0]
        if event_type == 'order':
            _, order_id, customer_id, amount, payment_method, timestamp = event
            print(f"  {i+1}. Order: {order_id} - {customer_id} - ${amount} - {payment_method}")
        elif event_type == 'behavior':
            _, customer_id, event_type_name, timestamp = event
            print(f"  {i+1}. Behavior: {customer_id} - {event_type_name}")
        elif event_type == 'payment':
            _, order_id, customer_id, payment_status, risk_score, timestamp = event
            print(f"  {i+1}. Payment: {order_id} - {payment_status} (risk: {risk_score})")
    
    if len(events) > 5:
        print(f"  ... and {len(events) - 5} more events")
    
    wait_for_user("Press Enter to start stream joining...")
    
    # Create joiner
    joiner = StreamJoiner()
    
    print("\n🔄 Processing Events with Stream Joining...")
    print("-" * 40)
    
    all_alerts = []
    
    # Process events with detailed output
    for i, event in enumerate(events):
        event_type = event[0]
        
        print(f"\n📊 Processing Event {i+1}/{len(events)}...")
        
        if event_type == 'order':
            _, order_id, customer_id, amount, payment_method, timestamp = event
            print(f"   📦 Order Event: {order_id} | Customer: {customer_id} | Amount: ${amount} | Method: {payment_method}")
            
            # Show customer profile before processing
            if customer_id in joiner.customer_profiles:
                profile = joiner.customer_profiles[customer_id]
                print(f"   👤 Customer Profile: {profile['total_orders']} orders, avg: ${profile['avg_order_amount']:.2f}")
            else:
                print(f"   👤 Customer Profile: New customer")
            
            alerts = joiner.add_order(event[1:])
            all_alerts.extend(alerts)
            
        elif event_type == 'behavior':
            _, customer_id, event_type_name, timestamp = event
            print(f"   👤 Behavior Event: {customer_id} - {event_type_name} at {timestamp.strftime('%H:%M:%S')}")
            joiner.add_behavior(event[1:])
            
        elif event_type == 'payment':
            _, order_id, customer_id, payment_status, risk_score, timestamp = event
            print(f"   💳 Payment Event: {order_id} - {payment_status} (risk: {risk_score})")
            
            alerts = joiner.add_payment(event[1:])
            all_alerts.extend(alerts)
        
        # Show alerts
        for alert in alerts:
            if alert['type'] == 'FRAUD_DETECTED':
                print(f"   🚨 FRAUD ALERT: {alert['order_id']} - {alert['customer_id']}")
                print(f"      Severity: {alert['severity']} | Indicators: {', '.join(alert['indicators'])}")
            elif alert['type'] == 'HIGH_RISK_PAYMENT':
                print(f"   ⚠️  HIGH RISK PAYMENT: {alert['order_id']} - {alert['customer_id']}")
                print(f"      Risk Score: {alert['risk_score']} | Status: {alert['payment_status']}")
        
        # Show processing statistics
        stats = joiner.get_statistics()
        print(f"   📈 Stats: {stats['total_events']} events, {stats['customers_tracked']} customers, {stats['fraud_alerts']} alerts")
        
        # Wait for user to continue
        if i < len(events) - 1:  # Don't wait after last event
            wait_for_user("Press Enter to process next event...")
        else:
            wait_for_user("Press Enter to see final results...")
    
    # Final results
    print_section("📊 Final Stream Joining Results")
    
    print("🚨 Fraud Detection Results:")
    print("-" * 30)
    fraud_alerts = [a for a in all_alerts if a['type'] == 'FRAUD_DETECTED']
    for alert in fraud_alerts:
        print(f"  {alert['order_id']}: {alert['customer_id']} - {alert['severity']} severity")
        print(f"    Amount: ${alert['amount']} | Indicators: {', '.join(alert['indicators'])}")
    
    print(f"\n⚠️  High-Risk Payments:")
    print("-" * 30)
    risk_alerts = [a for a in all_alerts if a['type'] == 'HIGH_RISK_PAYMENT']
    for alert in risk_alerts:
        print(f"  {alert['order_id']}: {alert['customer_id']} - Risk: {alert['risk_score']}")
        print(f"    Amount: ${alert['amount']} | Status: {alert['payment_status']}")
    
    print(f"\n📈 Final Statistics:")
    final_stats = joiner.get_statistics()
    print(f"  Total Events Processed: {final_stats['total_events']}")
    print(f"  Orders: {final_stats['total_orders']}")
    print(f"  Behavior Events: {final_stats['total_behavior_events']}")
    print(f"  Payment Events: {final_stats['total_payment_events']}")
    print(f"  Customers Tracked: {final_stats['customers_tracked']}")
    print(f"  Fraud Alerts: {final_stats['fraud_alerts']}")
    
    # Show customer profiles
    print(f"\n👥 Customer Profiles:")
    print("-" * 30)
    for customer_id, profile in joiner.customer_profiles.items():
        if profile['total_orders'] > 0:
            print(f"  {customer_id}: {profile['total_orders']} orders, avg: ${profile['avg_order_amount']:.2f}")
            print(f"    Payment Methods: {', '.join(profile['common_payment_methods'])}")
            print(f"    Behavior Events: {len(profile['behavior_history'])}")
    
    wait_for_user("Press Enter to see the key takeaway...")
    
    # Key takeaway
    print_section("🎯 Key Takeaway")
    print("""
Stream joining enables complex event correlation and pattern detection because:

✅ Multi-Stream Correlation: Combine events from different sources
✅ Real-time Fraud Detection: Detect patterns across streams
✅ Complex Business Logic: Implement sophisticated rules
✅ Unified Data View: Create comprehensive customer profiles
✅ Scalable Processing: Handle high-volume event correlation
✅ Fault Tolerance: Reliable joining with state management

Stream joining unlocks powerful capabilities:
• Advanced fraud detection and prevention
• Real-time customer behavior analysis
• Complex event processing and correlation
• Unified business intelligence

🎉 Congratulations! You've completed all Flink lessons!

You now understand:
• Basic stream processing fundamentals
• Stateful processing and session tracking
• Windowing operations for real-time analytics
• Stream joining for complex event correlation

You're ready to build production Flink applications!
    """)
    
    print("\n✅ Lesson 4 Complete!")
    print("\n🎉 Congratulations! You've completed all Flink lessons!")
    print("Run 'make all' to go through all lessons again")
    wait_for_user("Press Enter to exit this lesson...")


if __name__ == "__main__":
    run_lesson4()