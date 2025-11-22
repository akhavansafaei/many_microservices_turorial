kubectl scale deployment zookeeper --replicas=1
#!/bin/bash

sleep 5
kubectl scale deployment kafka --replicas=1
kubectl scale deployment mongodb-deployment --replicas=1
sleep 10
kubectl scale deployment my-microservice-8 --replicas=1
sleep 10
kubectl scale deployment my-microservice-2 --replicas=1
kubectl scale deployment my-microservice-3 --replicas=1
kubectl scale deployment my-microservice-4 --replicas=1
kubectl scale deployment my-microservice-5 --replicas=1
kubectl scale deployment my-microservice-6 --replicas=1
sleep 10
kubectl scale deployment my-microservice-1 --replicas=1



