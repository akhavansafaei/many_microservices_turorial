#!/bin/bash

# Deploy Zookeeper
kubectl apply -f zookeeper-deployment.yaml
sleep 5

# Deploy Kafka
kubectl apply -f kafka-deployment.yaml

# Deploy Volume Claim
kubectl apply -f volume-claim.yaml

# Deploy MongoDB
kubectl apply -f mongo-deployment.yaml
kubectl apply -f mongo-service.yaml
sleep 10

# Deploy Microservices
kubectl apply -f my-microservice-8-deployment-service.yaml
sleep 10
kubectl apply -f my-microservice-2-deployment.yaml
kubectl apply -f my-microservice-3-deployment.yaml
kubectl apply -f my-microservice-4-deployment.yaml
kubectl apply -f my-microservice-5-deployment.yaml
kubectl apply -f my-microservice-6-deployment-service.yaml
sleep 10
kubectl apply -f my-microservice-1-deployment.yaml
