# =====================================================================
# ¿QUÉ ES Y PARA QUÉ SIRVE ESTE SCRIPT DE PYTHON? (Productor de Kafka)
# =====================================================================
# En una arquitectura orientada a eventos para una Smart City, este programa
# actúa como un "Productor" (Producer). Su función principal es simular la
# captura continua de datos de sensores distribuidos por la ciudad y
# transmitirlos a Apache Kafka.
#
# ¿CÓMO SE RELACIONA CON EL DOCKER COMPOSE ANTERIOR?
# 1. Este script busca el servicio de Kafka en la dirección 'localhost:9092' 
#    (el puerto externo expuesto en el Docker Compose).
# 2. Transforma las lecturas de los sensores (temperatura, humedad, calidad del aire)
#    a formato JSON codificado en bytes.
# 3. Envía periódicamente estos datos al tópico 'urban_sensors' en Kafka para que
#    puedan ser visualizados en AKHQ o procesados por otros sistemas.
# =====================================================================

# 'json': Permite estructurar los datos del sensor como un objeto JSON y convertirlos a texto.
import json

# 'time': Se usa para controlar la frecuencia de generación de datos mediante pausas (delays).
import time

# 'random': Genera valores numéricos aleatorios para simular variaciones reales en las lecturas.
import random

# 'os': Permite acceder a las variables de entorno del sistema operativo donde corre el script.
import os

# 'datetime': Utilizado para registrar el momento exacto (estampa de tiempo) en que se toma la lectura.
from datetime import datetime

# 'KafkaProducer': Cliente de la librería kafka-python que maneja la conexión, empaquetado 
# y envío de mensajes hacia el broker de Apache Kafka.
from kafka import KafkaProducer

# 'KafkaAdminClient' y 'NewTopic': Administran la creación de tópicos y sus particiones en Kafka.
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


# ---------------------------------------------------------------------
# 1. LECTURA DE CONFIGURACIÓN Y VARIABLES DE ENTORNO
# ---------------------------------------------------------------------
# 'os.getenv' intenta leer una variable del sistema. Si no la encuentra, usa el valor por defecto:
# - KAFKA_SERVER: Dirección IP y puerto de Kafka. 'localhost:9092' se usa para conectarse
#   desde la máquina host al contenedor expuesto en Docker Compose.
KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# - TOPIC_NAME: El canal/categoría dentro de Kafka donde se clasificarán y almacenarán
#   los datos de los sensores de la ciudad.
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'urban_sensors')

# - NUM_PARTITIONS: Cantidad de particiones configuradas para el tópico de Kafka.
#   Requisito de la consigna: al menos 3 particiones para asegurar escalabilidad.
NUM_PARTITIONS = int(os.getenv('KAFKA_PARTITIONS', '3'))


# ---------------------------------------------------------------------
# 2. CREACIÓN Y VERIFICACIÓN PROGRAMÁTICA DEL TÓPICO EN KAFKA
# ---------------------------------------------------------------------
# Garantiza que el tópico 'urban_sensors' exista con al menos 3 particiones antes de emitir eventos.
def create_topic_if_not_exists():
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_SERVER)
        topic_list = [NewTopic(name=TOPIC_NAME, num_partitions=NUM_PARTITIONS, replication_factor=1)]
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        print(f"[INFO] Topico '{TOPIC_NAME}' creado exitosamente con {NUM_PARTITIONS} particiones.")
        admin_client.close()
    except TopicAlreadyExistsError:
        print(f"[INFO] El topico '{TOPIC_NAME}' ya existe en Kafka.")
    except Exception as e:
        print(f"[AVISO] No se pudo verificar o crear el topico via AdminClient: {e}")


# Se ejecuta la verificación del tópico al arrancar el script
create_topic_if_not_exists()


# ---------------------------------------------------------------------
# 3. INICIALIZACIÓN DEL PRODUCTOR DE KAFKA
# ---------------------------------------------------------------------
# Crea y establece la conexión física con el cluster de Kafka.
producer = KafkaProducer(
    # Lista de servidores bootstrap a los que conectarse inicialmente para descubrir la red de Kafka.
    bootstrap_servers=[KAFKA_SERVER],
    
    # FUNCIONAMIENTO DEL SERIALIZADOR (value_serializer):
    # Kafka no entiende de objetos o diccionarios de Python; solo transporta bytes crudos.
    # Esta función lambda automatiza la conversión en dos pasos:
    #   1. json.dumps(v): Convierte el diccionario de Python a una cadena de texto en formato JSON.
    #   2. .encode('utf-8'): Convierte esa cadena de texto JSON a una secuencia de bytes UTF-8.
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# LISTA DE SENSORES SIMULADOS:
# Genera mediante comprensión de listas 5 identificadores únicos:
# ['sensor_zona_1', 'sensor_zona_2', 'sensor_zona_3', 'sensor_zona_4', 'sensor_zona_5']
sensores = [f"sensor_zona_{i}" for i in range(1, 6)]


# ---------------------------------------------------------------------
# 4. BUCLE PRINCIPAL DE GENERACIÓN Y ENVÍO DE EVENTOS
# ---------------------------------------------------------------------
try:
    # Bucle infinito para simular la emisión continua e ininterrumpida de los sensores IoT.
    while True:
        # Elije al azar uno de los 5 sensores en cada iteración para simular que 
        # distintos sensores reportan datos en momentos no sincronizados.
        sensor_id = random.choice(sensores)
        
        # CONSTRUCCIÓN DEL PAYLOAD (Carga útil de datos):
        # Estructura de diccionario que representa la telemetría actual tomada por el sensor.
        payload = {
            "sensor_id": sensor_id,
            # Simula temperatura entre 15.0°C y 38.0°C redondeada a 2 decimales.
            "temperature": round(random.uniform(15.0, 38.0), 2),
            # Simula porcentaje de humedad entre 30.0% y 90.0% redondeado a 2 decimales.
            "humidity": round(random.uniform(30.0, 90.0), 2),
            # CORRECCIÓN DE CALIDAD DEL AIRE:
            # Se reemplazó la cadena fija "Error" por una generación aleatoria de un entero
            # entre 20 y 180 (AQI - Indice de Calidad del Aire). Esto evita que Spark descarte
            # el valor o lo transforme en NULL debido al esquema IntegerType exigido en el procesador.
            "air_quality_index": random.randint(20, 180),
            # Marca de tiempo en tiempo universal coordinado (UTC) formateado como YYYY-MM-DD HH:MM:SS.
            "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        }
        
        # PUBLICACIÓN EN APACHE KAFKA:
        # Envía el mensaje al servidor de Kafka configurado.
        # - TOPIC_NAME: El canal de destino ('urban_sensors').
        # - key: Clave del mensaje convertida a bytes. En Kafka, la 'key' garantiza que todos los 
        #   mensajes con la misma clave (ej: 'sensor_zona_1') se envíen siempre a la misma 
        #   partición interna, manteniendo el orden cronológico estricto de las lecturas.
        # - value: El objeto 'payload'. Pasa automáticamente por 'value_serializer' antes de enviarse.
        producer.send(
            TOPIC_NAME, 
            key=sensor_id.encode('utf-8'), 
            value=payload
        )
        
        # Muestra en la consola local la confirmación de envío para monitoreo visual del script.
        print(f"[INFO] Evento emitido a Kafka: {payload}")
        
        # Pausa la ejecución por 0.5 segundos (500 milisegundos) para regular la tasa de emisión 
        # a 2 eventos por segundo aproximadamente.
        time.sleep(0.5)

# CAPTURA DE INTERRUPCIÓN:
# Permite detener el bucle infinito de forma limpia al presionar 'Ctrl + C' en la terminal.
except KeyboardInterrupt:
    print("[INFO] Deteniendo productor...")

# BLOQUE FINAL DE LIMPIEZA:
finally:
    # producer.flush(): Kafka agrupa los mensajes internamente en memoria (búfer) para enviarlos 
    # en lotes de manera eficiente. Esta instrucción fuerza el envío inmediato de cualquier 
    # mensaje pendiente en el búfer antes de cerrar el programa, evitando la pérdida de datos.
    producer.flush()