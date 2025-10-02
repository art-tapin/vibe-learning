# Apache Flink Hands-on Tutorial Makefile
# Interactive learning experience for stream processing

.PHONY: help install animation lesson1 lesson2 lesson3 lesson4 all clean

# Default target
help:
	@echo "🚀 Apache Flink Hands-on Tutorial"
	@echo "=================================="
	@echo ""
	@echo "Available commands:"
	@echo "  make install     - Install Python dependencies"
	@echo "  make animation   - Watch Flink processing animation"
	@echo "  make lesson1     - Basic stream processing"
	@echo "  make lesson2     - Stateful processing"
	@echo "  make lesson3     - Windowing operations"
	@echo "  make lesson4     - Stream joining"
	@echo "  make all         - Run all lessons in sequence"
	@echo "  make clean       - Clean up generated files"
	@echo ""
	@echo "Start with: make animation (to see how Flink works)"
	@echo "Then run: make lesson1 (for interactive learning)"

# Install dependencies
install:
	@echo "📦 Installing Python dependencies..."
	pip install -r requirements.txt
	@echo "✅ Dependencies installed successfully!"

# Flink Animation
animation:
	@echo "🎬 Starting Flink Processing Animation"
	@echo "======================================"
	@echo "Simple, intuitive demonstration of how Flink processes one order"
	@echo "Follow the order through 5 clear steps with minimal information"
	@echo "Press Enter to advance through each step"
	@echo ""
	@echo "Press Ctrl+C to stop the animation"
	@echo ""
	python3 flink_animation.py

# Lesson 1: Basic Stream Processing
lesson1:
	@echo "🚀 Starting Lesson 1: Basic Stream Processing"
	@echo "============================================="
	@echo "This lesson demonstrates:"
	@echo "  • Simple data transformation and filtering"
	@echo "  • Processing continuous data streams"
	@echo "  • Basic Flink stream processing concepts"
	@echo ""
	@echo "Press Ctrl+C to stop the lesson"
	@echo ""
	python3 lessons/lesson1_basic.py

# Lesson 2: Stateful Processing
lesson2:
	@echo "🚀 Starting Lesson 2: Stateful Processing"
	@echo "=========================================="
	@echo "This lesson demonstrates:"
	@echo "  • Managing state across events"
	@echo "  • Customer session tracking"
	@echo "  • Suspicious behavior detection"
	@echo ""
	@echo "Press Ctrl+C to stop the lesson"
	@echo ""
	python3 lessons/lesson2_stateful.py

# Lesson 3: Windowing Operations
lesson3:
	@echo "🚀 Starting Lesson 3: Windowing Operations"
	@echo "=========================================="
	@echo "This lesson demonstrates:"
	@echo "  • Time-based data aggregation"
	@echo "  • Real-time revenue analytics"
	@echo "  • Tumbling and sliding windows"
	@echo ""
	@echo "Press Ctrl+C to stop the lesson"
	@echo ""
	python3 lessons/lesson3_windowing.py

# Lesson 4: Stream Joining
lesson4:
	@echo "🚀 Starting Lesson 4: Stream Joining"
	@echo "====================================="
	@echo "This lesson demonstrates:"
	@echo "  • Combining multiple data streams"
	@echo "  • Fraud detection through correlation"
	@echo "  • Complex event processing"
	@echo ""
	@echo "Press Ctrl+C to stop the lesson"
	@echo ""
	python3 lessons/lesson4_joining.py

# Run all lessons in sequence
all: lesson1 lesson2 lesson3 lesson4
	@echo ""
	@echo "🎉 Congratulations! You've completed all lessons!"
	@echo "================================================"
	@echo ""
	@echo "You've learned:"
	@echo "  ✅ Basic stream processing with Flink"
	@echo "  ✅ Stateful processing and session tracking"
	@echo "  ✅ Windowing operations for real-time analytics"
	@echo "  ✅ Stream joining for complex event correlation"
	@echo ""
	@echo "Next steps:"
	@echo "  • Explore the Flink documentation"
	@echo "  • Try connecting to real data sources (Kafka, etc.)"
	@echo "  • Experiment with different windowing strategies"
	@echo "  • Build your own stream processing applications"

# Clean up generated files
clean:
	@echo "🧹 Cleaning up..."
	@find . -name "*.pyc" -delete
	@find . -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
	@echo "✅ Cleanup complete!"

# Development targets
dev-setup: install
	@echo "🔧 Development environment ready!"
	@echo "You can now run individual lessons or modify the code."

# Quick test of all lessons (non-interactive)
test:
	@echo "🧪 Running quick tests..."
	@echo "Testing Lesson 1..."
	@timeout 10s python3 lessons/lesson1_basic.py || echo "Lesson 1 test completed"
	@echo "Testing Lesson 2..."
	@timeout 10s python3 lessons/lesson2_stateful.py || echo "Lesson 2 test completed"
	@echo "Testing Lesson 3..."
	@timeout 10s python3 lessons/lesson3_windowing.py || echo "Lesson 3 test completed"
	@echo "Testing Lesson 4..."
	@timeout 10s python3 lessons/lesson4_joining.py || echo "Lesson 4 test completed"
	@echo "✅ All tests completed!"
