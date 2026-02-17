#!/bin/bash

echo "Stopping 20-node cluster..."

pkill -f "KVServer"

sleep 2

# Verify all stopped
REMAINING=$(pgrep -f "KVServer" | wc -l)

if [ $REMAINING -eq 0 ]; then
    echo "✓ All nodes stopped successfully"
else
    echo "⚠ Warning: $REMAINING processes still running"
    echo "Force killing..."
    pkill -9 -f "KVServer"
fi

echo ""
echo "Cluster stopped!"
echo "Log files preserved: node0.log - node19.log"