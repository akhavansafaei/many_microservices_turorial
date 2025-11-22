@echo off

kubectl apply -f zookeeper-deployment.yaml
timeout /t 5 /nobreak >nul
kubectl apply -f kafka-deployment.yaml
kubectl apply -f volume-claim.yaml
kubectl apply -f mongo-deployment.yaml
kubectl apply -f mongo-service.yaml
timeout /t 10 /nobreak >nul

kubectl apply -f my-microservice-8-deployment-service.yaml
timeout /t 10 /nobreak >nul
kubectl apply -f my-microservice-2-deployment.yaml
kubectl apply -f my-microservice-3-deployment.yaml
kubectl apply -f my-microservice-4-deployment.yaml
kubectl apply -f my-microservice-5-deployment.yaml
kubectl apply -f my-microservice-6-deployment-service.yaml

timeout /t 10 /nobreak >nul
kubectl apply -f my-microservice-1-deployment.yaml



