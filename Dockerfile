# 1. Imagen base oficial ligera con Python 3.11
FROM python:3.11-slim

# 2. Instalacion de Java (OpenJDK) y utilidades del sistema para PySpark
RUN apt-get update && \
    apt-get install -y default-jre procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# 3. Variable de entorno para ubicar el entorno de ejecucion de Java
ENV JAVA_HOME=/usr/lib/jvm/default-java

# 4. Directorio de trabajo dentro del contenedor
WORKDIR /app

# 5. Copia e instalacion de dependencias de Python (kafka-python, pyspark)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 6. Copia de todo el codigo del proyecto a la carpeta /app
COPY . .

# 7. Comando predeterminado al ejecutar el contenedor
CMD ["python", "src/spark_sensor_processor.py"]