#!/bin/bash

# Kill any existing instances
echo "Cleaning up old processes..."
pkill -f "KVServer" 2>/dev/null
sleep 1

# Build project
echo "Building project..."
mvn clean package -q
if [ $? -ne 0 ]; then
    echo "Build failed!"
    exit 1
fi

JAR="target/A7-1.0-SNAPSHOT-jar-with-dependencies.jar"

echo "Starting 20-node cluster..."
echo ""

# Start 20 nodes
for i in {0..19}; do
    PORT=$((5000 + i))
    ADDRESS="localhost:$PORT"
    LOG="node$i.log"

    echo "Starting Node $i on port $PORT..."
    java -Xmx64m -cp "$JAR" com.g7235289934.CPEN431.A7.KVServer $PORT $ADDRESS nodes.txt > $LOG 2>&1 &
    PID=$!

    # Small delay between starts to avoid port conflicts
    sleep 0.5
done

echo ""
echo "Waiting for all nodes to initialize..."
sleep 5

echo ""
echo "Cluster started!"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  20 nodes running on ports 5000-5019"
echo "  Logs: node0.log, node1.log, ..., node19.log"
echo ""
echo "Commands:"
echo "  Check status:   ./check_status_20.sh"
echo "  View logs:      tail -f node0.log"
echo "  Stop cluster:   ./stop_cluster_20.sh"
echo "  Clean logs:     ./clean_logs.sh"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"