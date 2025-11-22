# Real-Time Financial Analysis & Trading System - Microservices Tutorial

A comprehensive tutorial demonstrating how to build a scalable, distributed system for real-time financial data analysis and trading signal generation using microservices architecture, stream processing, and containerization.

## Overview

This project implements a complete financial data processing pipeline that:
- Generates simulated financial market data (stock prices, news sentiment, economic indicators)
- Validates and processes data streams in real-time
- Calculates technical trading indicators (Moving Average, Exponential Moving Average, RSI)
- Generates buy/sell trading signals based on multi-factor analysis
- Visualizes data and signals on an interactive dashboard
- Persists data to MongoDB for historical analysis

## Architecture

The system consists of **8 microservices** communicating via Apache Kafka message streams:

### Microservices

| Service | Description | Technologies |
|---------|-------------|--------------|
| **Microservice 0** | Kafka connectivity testing | Kafka |
| **Microservice 1** | Random data generator - produces stock prices, order books, news sentiment, and economic indicators | Kafka Producer, NumPy |
| **Microservice 2** | Data validation - validates incoming data structure and fields | Kafka Consumer/Producer |
| **Microservice 3** | Stream processing - calculates SMA, EMA, and RSI indicators | Kafka, NumPy, Requests |
| **Microservice 4** | Signal generation - analyzes indicators to produce buy/sell signals | Kafka, Multi-threading |
| **Microservice 5** | Notification service - manages and broadcasts trading signals | Kafka, Position tracking |
| **Microservice 6** | UI Dashboard - real-time visualization of candlesticks, indicators, and signals | Flask, Dash, Plotly |
| **Microservice 8** | Data persistence - stores processed data in MongoDB and provides REST API | MongoDB, Flask |

### Data Flow

```
Microservice 1 (Generator)
    ↓ [generated_data topic]
Microservice 2 (Validator)
    ↓ [validated_data topic]
Microservice 3 (Stream Processor)
    ↓ [microservice_4, microservice_6, microservice_8 topics]
    ├→ Microservice 4 (Signal Finder)
    │   ↓ [microservice_5, microservice_6 topics]
    │   ├→ Microservice 5 (Signal Sender)
    │   └→ Microservice 6 (Dashboard)
    ├→ Microservice 6 (Dashboard)
    └→ Microservice 8 (MongoDB)
```

## Project Structure

```
.
├── python_project_file/          # Starter project files
│   ├── generator.py              # Basic data generator script
│   ├── manager.sh                # Setup and management script
│   ├── requirements.txt          # Python dependencies
│   └── README.md                 # Project requirements and objectives
│
├── Final - ManyManyMicroServices/
│   ├── Step 1 - MicroServices/   # Individual microservice implementations
│   │   ├── Microservice 0 - KafkaTest.py
│   │   ├── Microservice 1 - RandomGenerator.py
│   │   ├── Microservice 2 - ValidationData.py
│   │   ├── Microservice 3 - PreprocessingAndStream.py
│   │   ├── Microservice 4 - FindSignals.py
│   │   ├── Microservice 5 - SendSignals.py
│   │   ├── Microservice 6 - UI Dashboard.py
│   │   └── Microservice 8 - Mongo.py
│   │
│   ├── Step 2 - Dockerizing/     # Dockerized microservices
│   │   ├── docker-compose.yml    # Kafka + Zookeeper setup
│   │   ├── Microservice 0/       # Each with Dockerfile & requirements.txt
│   │   ├── Microservice 1/
│   │   ├── ...
│   │   └── Commands.txt          # Docker deployment commands
│   │
│   ├── Step 3 - Helm (Kubernetes)/        # Helm charts
│   │   └── mymicroservices/
│   │       └── templates/         # Kubernetes manifests as Helm templates
│   │
│   └── Step 3 - without Helm (Kubernetes Yaml Files)/  # Raw K8s manifests
│       ├── kafka-deployment.yaml
│       ├── mongo-deployment.yaml
│       ├── my-microservice-*-deployment.yaml
│       ├── Start-All.sh          # Deployment automation scripts
│       └── ...
│
└── ProjectVideo/                  # Tutorial videos
    ├── 1.Project.mp4
    └── 2.Project - Helm.mp4
```

## Technologies Used

### Core Technologies
- **Python 3.8+** - Primary programming language
- **Apache Kafka** - Message streaming platform
- **MongoDB** - NoSQL database for data persistence
- **Flask** - REST API framework
- **Dash & Plotly** - Interactive data visualization

### Infrastructure
- **Docker** - Containerization
- **Docker Compose** - Local multi-container orchestration
- **Kubernetes** - Container orchestration
- **Helm** - Kubernetes package manager

### Python Libraries
- `kafka-python` - Kafka client
- `pymongo` - MongoDB driver
- `numpy` - Numerical computations
- `requests` - HTTP client
- `psutil` - System utilities
- `dash` - Dashboard framework
- `plotly` - Visualization library

## Getting Started

### Prerequisites

- Python 3.8 or higher
- Docker and Docker Compose
- (Optional) Kubernetes cluster and kubectl
- (Optional) Helm 3.x

### Step 1: Run Locally (Python only)

1. **Set up the data generator:**
   ```bash
   cd python_project_file
   ./manager.sh init    # Create venv and install dependencies
   ./manager.sh start   # Start the generator
   ./manager.sh stop    # Stop when needed
   ```

2. **Run infrastructure services:**
   ```bash
   cd "Final - ManyManyMicroServices/Step 2 - Dockerizing"
   docker-compose up -d  # Start Kafka, Zookeeper

   # Start MongoDB
   docker run --network kafka-hackermoon_default --name mongodb -p 27017:27017 -d mongo:4.4
   ```

3. **Run microservices individually:**
   ```bash
   cd "Final - ManyManyMicroServices/Step 1 - MicroServices"

   # Install dependencies
   pip install kafka-python pymongo numpy requests psutil dash plotly flask

   # Run each microservice (start with 8, then others)
   python "Microservice 8 - Mongo.py"
   python "Microservice 1 - RandomGenerator.py"
   python "Microservice 2 - ValidationData.py"
   python "Microservice 3 - PreprocessingAndStream.py"
   python "Microservice 4 - FindSignals.py"
   python "Microservice 5 - SendSignals.py"
   python "Microservice 6 - UI Dashboard.py"
   ```

4. **Access the dashboard:**
   Open your browser to `http://localhost:5001/dashboard/`

### Step 2: Run with Docker

1. **Build all microservice images:**
   ```bash
   cd "Final - ManyManyMicroServices/Step 2 - Dockerizing"

   # Build each microservice
   docker build -t my_microservice_0:1.0 "Microservice 0/"
   docker build -t my_microservice_1:1.0 "Microservice 1/"
   docker build -t my_microservice_2:1.0 "Microservice 2/"
   docker build -t my_microservice_3:1.0 "Microservice 3/"
   docker build -t my_microservice_4:1.0 "Microservice 4/"
   docker build -t my_microservice_5:1.0 "Microservice 5/"
   docker build -t my_microservice_6:1.0 "Microservice 6/"
   docker build -t my_microservice_8:1.0 "Microservice 8/"
   ```

2. **Start infrastructure:**
   ```bash
   docker-compose up -d
   docker run --network kafka-hackermoon_default --name mongodb -p 27017:27017 -d mongo:4.4
   ```

3. **Run microservices:**
   ```bash
   # See Commands.txt for full list
   docker run --network kafka-hackermoon_default --name my_microservice_8 -d my_microservice_8:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_1 -d my_microservice_1:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_2 -d my_microservice_2:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_3 -d my_microservice_3:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_4 -d my_microservice_4:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_5 -d my_microservice_5:1.0
   docker run --network kafka-hackermoon_default --name my_microservice_6 -p 5001:5001 -d my_microservice_6:1.0
   ```

### Step 3: Deploy to Kubernetes

#### Option A: Using Raw Kubernetes Manifests

```bash
cd "Final - ManyManyMicroServices/Step 3 - without Helm (Kubernetes Yaml Files)"

# Linux/Mac
./Start-All.sh

# Or manually apply
kubectl apply -f volume-claim.yaml
kubectl apply -f zookeeper-deployment.yaml
kubectl apply -f kafka-deployment.yaml
kubectl apply -f mongo-deployment.yaml
kubectl apply -f mongo-service.yaml
kubectl apply -f my-microservice-1-deployment.yaml
# ... (apply remaining microservices)
```

#### Option B: Using Helm

```bash
cd "Final - ManyManyMicroServices/Step 3 - Helm (Kubernetes)"

# Install the Helm chart
helm install mymicroservices ./mymicroservices

# Or use the packaged chart
helm install mymicroservices mymicroservices-0.1.0.tgz
```

## Trading Indicators Explained

### Simple Moving Average (SMA)
- Averages the closing prices over the last 30 periods
- Helps identify the direction of the price trend
- Formula: `SMA = (P1 + P2 + ... + P30) / 30`

### Exponential Moving Average (EMA)
- Weighted average giving more importance to recent prices
- More responsive to recent price changes than SMA
- Formula: `EMA = α × Current_Price + (1-α) × Previous_EMA`
- Where α = 2/(N+1), N = 30 periods

### Relative Strength Index (RSI)
- Momentum oscillator measuring speed and change of price movements
- Values range from 0 to 100
- RSI > 70: Potentially overbought (sell signal)
- RSI < 30: Potentially oversold (buy signal)
- Formula: `RSI = 100 - (100 / (1 + RS))` where RS = Average Gain / Average Loss

## Signal Generation Logic

Microservice 4 combines multiple factors to generate trading signals:

```python
# Normalized scores
rsi_score = (RSI - 50) / 50           # -1 to 1
gdp_score = GDP_Growth_Rate / 5       # -1 to 1
sentiment_score = weighted_sentiment   # -1 to 1

# Combined signal
signal_strength = (rsi_score + gdp_score + sentiment_score) / 3

# Generate signals
if signal_strength > 0.7:   → "verylong" (strong buy)
if signal_strength > 0.3:   → "long" (buy)
if signal_strength < -0.7:  → "veryshort" (strong sell)
if signal_strength < -0.3:  → "short" (sell)
```

## Environment Variables

Key environment variables used across microservices:

| Variable | Default | Description |
|----------|---------|-------------|
| `MY_KAFKA_BOOTSTRAP_HOSTNAME` | 127.0.0.1 | Kafka broker hostname |
| `MY_KAFKA_BOOTSTRAP_PORT` | 9092 | Kafka broker port |
| `MY_MONGO_HOSTNAME` | 127.0.0.1 | MongoDB hostname |
| `MY_MONGO_PORT` | 27017 | MongoDB port |
| `MICROSERVICE_8_HOSTNAME` | 127.0.0.1 | Microservice 8 API hostname |
| `MICROSERVICE_8_FLASK_PORT` | 5000 | Microservice 8 API port |

## API Endpoints

### Microservice 8 (MongoDB Service)

#### GET /get_data
Retrieve historical stock data

**Parameters:**
- `stock` (string): Stock symbol (AAPL, GOOGL, AMZN, MSFT, TSLA)

**Example:**
```bash
curl "http://localhost:5000/get_data?stock=AAPL"
```

**Response:**
```json
[
  {
    "stock_symbol": "AAPL",
    "opening_price": 1005.23,
    "closing_price": 1008.45,
    "high": 1012.67,
    "low": 1002.34,
    "volume": 5234,
    "timestamp": 1700000000.0,
    "sma": 1006.78,
    "ema": 1007.12,
    "rsi": 55.43
  }
  // ... last 30 records
]
```

### Microservice 6 (Dashboard)

- **Dashboard URL:** `http://localhost:5001/dashboard/`
- Displays real-time candlestick charts with SMA/EMA overlays
- Shows RSI indicator chart
- Lists recent trading signals

## Development and Extension Ideas

This tutorial project can be extended with:

1. **Additional Indicators:**
   - MACD (Moving Average Convergence Divergence)
   - Bollinger Bands
   - Stochastic Oscillator
   - Volume-weighted Average Price (VWAP)

2. **Enhanced Features:**
   - User authentication and multi-user support
   - Portfolio management and backtesting
   - Real market data integration (Alpha Vantage, Yahoo Finance APIs)
   - Distributed caching with Redis
   - Load balancing across multiple instances
   - WebSocket support for real-time notifications

3. **Production Readiness:**
   - Add comprehensive logging and monitoring (Prometheus, Grafana)
   - Implement circuit breakers and retry mechanisms
   - Add unit and integration tests
   - Set up CI/CD pipelines
   - Configure auto-scaling in Kubernetes
   - Add security (authentication, encryption, input validation)

## Educational Purpose

This project demonstrates key concepts in distributed systems:

- **Microservices Architecture:** Decomposing a monolithic application into independent services
- **Message-Driven Communication:** Asynchronous communication via Kafka topics
- **Stream Processing:** Real-time data processing and transformation
- **Containerization:** Packaging applications with Docker
- **Orchestration:** Managing containers with Kubernetes
- **Data Persistence:** Storing and retrieving data with MongoDB
- **Real-time Visualization:** Building interactive dashboards

## Troubleshooting

### Kafka Connection Issues
```bash
# Check if Kafka is running
docker ps | grep kafka

# View Kafka logs
docker logs <kafka-container-id>

# Test Kafka connectivity from microservices
python "Microservice 0 - KafkaTest.py"
```

### MongoDB Connection Issues
```bash
# Check MongoDB status
docker ps | grep mongo

# Test MongoDB connection
mongosh --host localhost --port 27017
```

### Dashboard Not Loading
- Ensure Microservice 6 is running
- Check port 5001 is not in use: `lsof -i :5001`
- Verify Kafka topics have data flowing

### Kubernetes Issues
```bash
# Check pod status
kubectl get pods

# View pod logs
kubectl logs <pod-name>

# Describe pod for events
kubectl describe pod <pod-name>

# Port forward to access services locally
kubectl port-forward service/my-microservice-6-service 5001:5001
```

## Performance Considerations

- **Kafka Partitioning:** Topics can be partitioned for parallel processing
- **Consumer Groups:** Scale consumers horizontally for higher throughput
- **Database Indexing:** MongoDB indexes on `stock_symbol` and `timestamp` improve query performance
- **Stateless Services:** Most microservices are stateless, enabling easy horizontal scaling
- **Resource Limits:** Set appropriate CPU/memory limits in Kubernetes for optimal resource utilization

## License

This is an educational project. Check individual components for their respective licenses.

## Contributing

This is a tutorial project. Feel free to fork and extend with additional features or improvements.

## Acknowledgments

- Built as a comprehensive tutorial for learning microservices, stream processing, and cloud-native architectures
- Demonstrates real-world patterns used in financial technology systems
- Suitable for university courses on distributed systems and software architecture

## Contact & Support

For questions about the tutorial or implementation details, refer to the project documentation in `python_project_file/README.md` and the video tutorials in the `ProjectVideo/` directory.

---

**Note:** This project uses simulated financial data for educational purposes. It should not be used for actual trading decisions without significant enhancements, testing, and risk management controls.
