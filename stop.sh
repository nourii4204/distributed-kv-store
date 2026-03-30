#!/bin/bash

echo "Stopping cluster..."

pkill -f "A11-1.0-SNAPSHOT"

sleep 2

REMAINING=$(pgrep -f "A11-1.0-SNAPSHOT" | wc -l)

if [ $REMAINING -eq 0 ]; then
    echo "✓ All nodes stopped"
else
    echo "⚠ Force killing $REMAINING remaining..."
    pkill -9 -f "A11-1.0-SNAPSHOT"
fi

echo "Done."