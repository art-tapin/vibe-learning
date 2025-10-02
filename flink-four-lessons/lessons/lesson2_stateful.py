#!/usr/bin/env python3
"""
Lesson 2: Stateful Processing
============================

Learn how to maintain state across events in Flink.
Use Case: Track customer sessions and detect suspicious behavior
Key Takeaway: Flink's state management enables complex event-driven applications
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


class CustomerSession:
    """Tracks a customer's session state"""
    
    def __init__(self, customer_id, session_id, start_time):
        self.customer_id = customer_id
        self.session_id = session_id
        self.start_time = start_time
        self.last_activity = start_time
        self.event_count = 0
        self.total_spent = 0.0
        self.products_viewed = set()
        self.events = []
    
    def add_event(self, event_type, amount=0.0, product_id=None):
        """Add an event to the session"""
        self.last_activity = datetime.now()
        self.event_count += 1
        
        event_data = {
            'type': event_type,
            'amount': amount,
            'product_id': product_id,
            'timestamp': self.last_activity
        }
        self.events.append(event_data)
        
        if event_type == 'purchase':
            self.total_spent += amount
        elif event_type == 'browse' and product_id:
            self.products_viewed.add(product_id)
    
    def get_session_duration(self):
        """Get session duration in minutes"""
        return (self.last_activity - self.start_time).total_seconds() / 60
    
    def is_suspicious(self):
        """Detect suspicious behavior patterns"""
        return (self.event_count > 20 or 
                (self.get_session_duration() < 2 and self.total_spent > 1000) or
                len(self.products_viewed) > 15)
    
    def get_session_summary(self):
        """Get a summary of the session"""
        return {
            'customer_id': self.customer_id,
            'session_id': self.session_id,
            'duration': round(self.get_session_duration(), 2),
            'event_count': self.event_count,
            'total_spent': self.total_spent,
            'products_viewed': len(self.products_viewed),
            'is_suspicious': self.is_suspicious()
        }


class StatefulProcessor:
    """Simulates Flink's stateful processing capabilities"""
    
    def __init__(self):
        self.customer_sessions = {}
        self.suspicious_customers = set()
        self.alerts_generated = 0
        self.total_events_processed = 0
    
    def process_customer_event(self, event_data):
        """Process a customer event with state management"""
        customer_id, event_type, timestamp, session_id, product_id, amount = event_data
        self.total_events_processed += 1
        
        # Get or create customer session
        if customer_id not in self.customer_sessions:
            self.customer_sessions[customer_id] = CustomerSession(
                customer_id, session_id, timestamp
            )
        
        session = self.customer_sessions[customer_id]
        
        # Add event to session
        session.add_event(event_type, amount, product_id)
        
        # Check for suspicious behavior
        alerts = []
        
        if session.is_suspicious() and customer_id not in self.suspicious_customers:
            self.suspicious_customers.add(customer_id)
            self.alerts_generated += 1
            
            reason = self._get_suspicion_reason(session)
            alerts.append({
                'type': 'SUSPICIOUS_ACTIVITY',
                'customer_id': customer_id,
                'session_id': session.session_id,
                'event_count': session.event_count,
                'session_duration': round(session.get_session_duration(), 2),
                'total_spent': session.total_spent,
                'products_viewed': len(session.products_viewed),
                'reason': reason,
                'timestamp': timestamp
            })
        
        # Check for high-value sessions
        elif session.total_spent > 200:
            alerts.append({
                'type': 'HIGH_VALUE_SESSION',
                'customer_id': customer_id,
                'session_id': session.session_id,
                'total_spent': session.total_spent,
                'session_duration': round(session.get_session_duration(), 2),
                'timestamp': timestamp
            })
        
        return alerts, session
    
    def _get_suspicion_reason(self, session):
        """Determine why a session is suspicious"""
        if session.event_count > 20:
            return "High event count"
        elif session.get_session_duration() < 2 and session.total_spent > 1000:
            return "Rapid high-value spending"
        elif len(session.products_viewed) > 15:
            return "Excessive product browsing"
        else:
            return "Multiple suspicious patterns"
    
    def get_statistics(self):
        """Get processing statistics"""
        return {
            'total_events': self.total_events_processed,
            'total_sessions': len(self.customer_sessions),
            'suspicious_customers': len(self.suspicious_customers),
            'alerts_generated': self.alerts_generated
        }


def generate_customer_events(count=30):
    """Generate customer interaction events"""
    customers = [f"CUST-{i:04d}" for i in range(100, 200)]
    products = ["laptop", "phone", "tablet", "headphones", "keyboard", "mouse", "monitor", "camera"]
    event_types = ['login', 'browse', 'add_to_cart', 'purchase', 'logout']
    event_weights = [0.1, 0.4, 0.2, 0.2, 0.1]
    
    events = []
    for i in range(count):
        customer_id = random.choice(customers)
        event_type = random.choices(event_types, weights=event_weights)[0]
        timestamp = datetime.now() + timedelta(seconds=random.randint(-30, 30))
        session_id = f"SESSION-{customer_id}-{int(timestamp.timestamp())}"
        
        product_id = random.choice(products) if event_type == 'browse' else None
        amount = random.uniform(10, 500) if event_type == 'purchase' else 0.0
        
        events.append((customer_id, event_type, timestamp, session_id, product_id, amount))
    
    return events


def run_lesson2():
    """Run Lesson 2: Stateful Processing"""
    print_section("🚀 Lesson 2: Stateful Processing", 
                  "Track customer sessions and detect fraud")
    
    wait_for_user("Ready to learn about stateful processing? Press Enter to begin...")
    
    # Step 1: What is Stateful Processing?
    print_step(1, "What is Stateful Processing?")
    print("""
Stateful processing maintains information (state) across multiple events.

🔹 Stateless: Each event processed independently
🔹 Stateful: Events processed with context from previous events

Key Concepts:
• State: Information maintained between events
• Session: Sequence of related events
• Context: Previous events influence current processing
• Persistence: State survives system restarts
    """)
    
    wait_for_user("Press Enter to see why stateful processing matters...")
    
    # Step 2: Why Stateful Processing?
    print_step(2, "Why Do We Need Stateful Processing?")
    print("""
Real-world applications need to remember context:

🎯 Fraud Detection:
   • Track customer spending patterns
   • Detect unusual behavior
   • Correlate events over time

🎯 User Experience:
   • Remember user preferences
   • Provide personalized recommendations
   • Track shopping cart contents

🎯 Business Intelligence:
   • Calculate running totals
   • Track customer lifetime value
   • Monitor session behavior
    """)
    
    wait_for_user("Press Enter to learn about Flink's state management...")
    
    # Step 3: Flink State Management
    print_step(3, "Flink's State Management")
    print("""
Flink provides powerful state management:

🗄️ State Types:
   • ValueState: Single value per key
   • ListState: List of values per key
   • MapState: Key-value pairs per key
   • ReducingState: Aggregated values

🔒 State Persistence:
   • Checkpointing: Periodic state snapshots
   • Savepoints: Manual state backups
   • Recovery: Automatic failure recovery

⚡ Performance:
   • In-memory state for speed
   • Disk persistence for reliability
   • Distributed across cluster
    """)
    
    wait_for_user("Press Enter to start the live demo...")
    
    # Step 4: Live Demo
    print_section("🎬 Live Stateful Processing Demo")
    print("""
We'll now simulate a customer behavior tracking system:

1. Generate customer interaction events
2. Track customer sessions with state
3. Detect suspicious behavior patterns
4. Show how state evolves over time
5. Demonstrate fraud detection in action
    """)
    
    wait_for_user("Press Enter to generate customer events...")
    
    # Generate events
    print("\n👥 Generating Customer Interaction Events...")
    print("-" * 40)
    events = generate_customer_events(30)
    
    print("Sample Customer Events (Before Processing):")
    for i, event in enumerate(events[:5]):
        customer_id, event_type, timestamp, session_id, product_id, amount = event
        print(f"  {i+1}. {customer_id}: {event_type} at {timestamp.strftime('%H:%M:%S')}")
    
    if len(events) > 5:
        print(f"  ... and {len(events) - 5} more events")
    
    wait_for_user("Press Enter to start stateful processing...")
    
    # Create processor
    processor = StatefulProcessor()
    
    print("\n🔄 Processing Events with State Management...")
    print("-" * 40)
    
    all_alerts = []
    
    # Process events with detailed output
    for i, event in enumerate(events):
        customer_id, event_type, timestamp, session_id, product_id, amount = event
        
        print(f"\n📊 Processing Event {i+1}/{len(events)}...")
        print(f"   Event: {customer_id} - {event_type} at {timestamp.strftime('%H:%M:%S')}")
        
        # Show current state before processing
        if customer_id in processor.customer_sessions:
            session = processor.customer_sessions[customer_id]
            summary = session.get_session_summary()
            print(f"   Current State: {summary['event_count']} events, ${summary['total_spent']:.2f} spent, {summary['duration']:.1f}min")
        else:
            print(f"   Current State: New customer - creating session")
        
        # Process the event
        alerts, session = processor.process_customer_event(event)
        
        # Show state after processing
        summary = session.get_session_summary()
        print(f"   Updated State: {summary['event_count']} events, ${summary['total_spent']:.2f} spent, {summary['duration']:.1f}min")
        
        # Show alerts
        for alert in alerts:
            all_alerts.append(alert)
            if alert['type'] == 'SUSPICIOUS_ACTIVITY':
                print(f"   🚨 SUSPICIOUS ACTIVITY DETECTED!")
                print(f"      Reason: {alert['reason']}")
                print(f"      Details: {alert['event_count']} events, ${alert['total_spent']:.2f} spent")
            elif alert['type'] == 'HIGH_VALUE_SESSION':
                print(f"   💰 HIGH VALUE SESSION!")
                print(f"      Customer spent ${alert['total_spent']:.2f} in {alert['session_duration']:.1f} minutes")
        
        # Show processing statistics
        stats = processor.get_statistics()
        print(f"   📈 Stats: {stats['total_events']} events, {stats['total_sessions']} sessions, {stats['alerts_generated']} alerts")
        
        # Wait for user to continue
        if i < len(events) - 1:  # Don't wait after last event
            wait_for_user("Press Enter to process next event...")
        else:
            wait_for_user("Press Enter to see final results...")
    
    # Final results
    print_section("📊 Final Stateful Processing Results")
    
    print("🚨 Security Alerts Generated:")
    print("-" * 30)
    suspicious_alerts = [a for a in all_alerts if a['type'] == 'SUSPICIOUS_ACTIVITY']
    for alert in suspicious_alerts:
        print(f"  {alert['customer_id']}: {alert['reason']} (${alert['total_spent']:.2f} in {alert['session_duration']:.1f}min)")
    
    print(f"\n💰 High-Value Sessions:")
    print("-" * 30)
    high_value_alerts = [a for a in all_alerts if a['type'] == 'HIGH_VALUE_SESSION']
    for alert in high_value_alerts:
        print(f"  {alert['customer_id']}: ${alert['total_spent']:.2f} in {alert['session_duration']:.1f}min")
    
    print(f"\n📈 Final Statistics:")
    final_stats = processor.get_statistics()
    print(f"  Total Events Processed: {final_stats['total_events']}")
    print(f"  Active Sessions: {final_stats['total_sessions']}")
    print(f"  Suspicious Customers: {final_stats['suspicious_customers']}")
    print(f"  Total Alerts: {final_stats['alerts_generated']}")
    
    # Show session details
    print(f"\n👥 Customer Session Details:")
    print("-" * 30)
    for customer_id, session in processor.customer_sessions.items():
        if session.event_count > 0:  # Only show active sessions
            summary = session.get_session_summary()
            status = "🚨 SUSPICIOUS" if summary['is_suspicious'] else "✅ NORMAL"
            print(f"  {customer_id}: {summary['event_count']} events, ${summary['total_spent']:.2f} spent, {summary['duration']:.1f}min {status}")
    
    wait_for_user("Press Enter to see the key takeaway...")
    
    # Key takeaway
    print_section("🎯 Key Takeaway")
    print("""
Flink's state management enables complex event-driven applications because:

✅ Rich State Management: Multiple state types for different use cases
✅ Fault Tolerance: State survives system failures
✅ High Performance: In-memory state with disk persistence
✅ Scalability: State distributed across cluster
✅ Exactly-Once Semantics: No duplicate processing
✅ Real-time Processing: Low-latency state updates

Stateful processing unlocks powerful capabilities:
• Fraud detection and prevention
• Personalized user experiences
• Real-time analytics and reporting
• Complex business logic implementation

Next: Run 'make lesson3' to learn about windowing operations
    """)
    
    print("\n✅ Lesson 2 Complete!")
    wait_for_user("Press Enter to exit this lesson...")


if __name__ == "__main__":
    run_lesson2()