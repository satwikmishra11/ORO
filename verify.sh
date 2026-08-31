#!/bin/bash
services=("order-service:8081" "payment-service:8082" "inventory-service:8083" "shipping-service:8084")

for service in "${services[@]}"; do
  IFS=':' read -r name port <<< "$service"
  echo "Starting $name on port $port..."
  mvn -pl $name spring-boot:run > $name.log 2>&1 &
  pid=$!
  
  # Wait for up to 30 seconds for the service to become healthy
  for i in {1..15}; do
    health=$(curl -s http://localhost:$port/actuator/health | grep '"status":"UP"')
    if [ ! -z "$health" ]; then
      echo "$name is UP!"
      break
    fi
    sleep 2
  done
  
  if [ -z "$health" ]; then
    echo "$name failed to start! Last 20 lines of log:"
    tail -n 20 $name.log
  fi
  
  kill $pid
done
