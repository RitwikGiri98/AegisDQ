#!/usr/bin/env python3
"""Quick test script for rule_engine.py"""

from src.streaming_jobs.rule_engine import run_all_rules
from src.ingestion.event_generator import generate_event

def test_rule_engine(num_tests: int = 5):
    """Test the rule engine with multiple generated events."""
    print("=" * 60)
    print(f"Testing Rule Engine with {num_tests} events")
    print("=" * 60)
    
    for i in range(num_tests):
        print(f"\n--- Test Event {i+1} ---")
        event = generate_event()
        print(f"Event: {event}")
        
        results = run_all_rules(event)
        
        print("\nRule Results:")
        for result in results:
            status = "✓ PASS" if result["passed"] else "✗ FAIL"
            print(f"  {status} [{result['rule_id']}] {result['rule_name']}: {result['message']}")
            if not result["passed"]:
                print(f"    Severity: {result['severity']}")

if __name__ == "__main__":
    test_rule_engine(num_tests=5)

