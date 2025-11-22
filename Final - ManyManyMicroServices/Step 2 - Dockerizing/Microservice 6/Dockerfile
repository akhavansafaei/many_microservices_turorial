# Use the official Python image as the base image
FROM python:3.8-slim

# Set the working directory to /app
WORKDIR /app

# Copy the current directory contents into the container at /app
COPY . /app

# Install any dependencies specified in requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Define environment variables for Kafka settings
ENV MY_KAFKA_BOOTSTRAP_HOSTNAME=kafka
ENV MY_KAFKA_BOOTSTRAP_PORT=9092
ENV MICROSERVICE_8_HOSTNAME=my_microservice_8
ENV MICROSERVICE_8_FLASK_PORT=5000

EXPOSE 5001
# Run the command to start your application
CMD ["python", "Microservice_6_UIDashboard.py"]
