# Use an official Python runtime as a parent image
FROM python:3.8-slim

# Set the working directory in the container
WORKDIR /app

# Copy the current directory contents into the container at /app
COPY . /app

# Install any needed packages specified in requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Set environment variables
ENV MY_KAFKA_BOOTSTRAP_HOSTNAME kafka
ENV MY_KAFKA_BOOTSTRAP_PORT 9092
ENV MY_MONGO_HOSTNAME mongodb
ENV MY_MONGO_PORT 27017

# Expose the Flask app port
EXPOSE 5000

# Run the Flask app
CMD ["python", "Microservice_8_Mongo.py"]
