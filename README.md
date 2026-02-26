PC4

Proyecto de consolidación enfocado en el diseño e implementación de una Arquitectura Basada en Eventos (EDA), utilizando Kafka como backbone de mensajería y Redis como almacenamiento de estado derivado.

El sistema simula un flujo de eventos en tiempo casi real, aplicando principios clave como desacoplamiento, procesamiento asíncrono, idempotencia y manejo de errores mediante Dead Letter Queue (DLQ).

1. Caso de uso

Se modela una plataforma de eventos de usuario que procesa acciones como clicks y purchases.

Los eventos se generan de manera continua, se publican en Kafka y se procesan de forma asíncrona para actualizar métricas agregadas por usuario (contadores de clicks y total gastado).

El objetivo es demostrar un flujo completo de eventos desde su generación hasta la persistencia del estado derivado.

2. Architectura

La arquitectura sigue el principio de separación de responsabilidades, desacoplando claramente:

-Generación de eventos
-Transporte y distribución
-Procesamiento
-Persistencia de estado

Se ha incluído un diagrama de esta arquitectura en la carpeta.

Los componentes principales son:

Producer (Python):
Genera eventos en formato JSON simulando actividad de usuarios.

Kafka:
Actúa como log distribuido y sistema pub/sub para el transporte de eventos.

Consumer (Python):
Consume eventos de forma asíncrona, aplica lógica de negocio e implementa idempotencia.

Redis:
Almacena el estado derivado (contadores y acumulados por usuario).

Dead Letter Queue (DLQ):
Topic específico en Kafka para capturar eventos que no pueden procesarse correctamente.

3. Flujo de Eventos

El Producer genera eventos en formato JSON y los publica en el topic user-events. Kafka almacena los eventos como un log distribuido e inmutable y los distribuye a los consumidores suscritos.

El Consumer: Deserializa y valida los eventos recibidos. Aplica idempotencia utilizando Redis y actualiza el estado derivado (contadores de clicks y acumulados de compra). También redirige eventos inválidos o con errores al topic DLQ.

Redis mantiene el estado derivado de forma incremental y consistente.

4. Idempotencia y Manejo de Errores:

Cada evento contiene un identificador único event_id y Redis almacena los identificadores ya procesados. Los eventos duplicados se detectan y se descartan sin afectar el estado derivado, esto es la idempotencia.

Para el manejo de errores, los eventos inválidos o que generan errores durante el procesamiento se envían al topic user-events-dlq y el sistema continúa procesando el resto de eventos sin interrumpir el flujo principal.

5. Decisiones Técnicas

Kafka se utiliza como transporte de eventos por su modelo de log distribuido, soporte de consumer groups y capacidad de escalabilidad horizontal.
Redis se emplea como almacenamiento de estado derivado debido a su baja latencia y soporte de operaciones atómicas. 
El sistema sigue un modelo de entrega at-least-once, combinado con idempotencia para evitar efectos duplicados.
La implementación de una Dead Letter Queue (DLQ) permite aislar eventos problemáticos sin comprometer la disponibilidad del sistema.

6. Garantías de Entrega

El sistema implementa semántica at-least-once donde;

-El producer utiliza confirmación por réplicas (acks=all) para minimizar la pérdida de mensajes ante fallos.

-El consumer realiza commit manual de offsets tras procesar bien cada evento.

-Si el consumer falla antes de realizar el commit, el evento puede ser reprocesado.

-La idempotencia basada en event_id evita efectos duplicados en el estado derivado.

Los eventos que no pueden procesarse se redirigen a la DLQ, evitando bloqueos del flujo principal y no se implementa exactamente-once distribuido, pero se garantiza consistencia eventual mediante idempotencia externa.

7. Modelo de Consistencia

El sistema mantiene consistencia eventual ya que:

-Kafka garantiza orden dentro de cada partición.

-Redis mantiene el estado derivado actualizado de forma incremental.

-En caso de reinicio del consumer, los eventos pueden reprocesarse sin alterar el resultado final gracias al mecanismo de idempotencia.

8. Escalabilidad

La arquitectura permite escalar horizontalmente los consumidores mediante:

-Particiones en Kafka.

-Uso de consumer groups.

-Desacoplamiento total entre productores y consumidores.

9. Infraestructura

El entorno está completamente containerizado mediante Docker Compose:

Zookeeper
Kafka
Redis
Producer
Consumer
kafka-init (creación automática de topics)

Para levantar el entorno:

docker compose up --build

La red interna de Docker permite la resolución por hostname:

kafka:29092
redis:6379

Para verificar el estado de los servicios:

docker compose ps

10. Ejecución en modo desarrollo (sin contenedores)

Producer:

uv run python producer.py

Consumer:

uv run python consumer.py

11. Limitaciones

-No se implementan transacciones Kafka ni semántica exactly-once distribuida.
-El estado en Redis no es transaccional respecto al commit del offset.
-Se asume disponibilidad de Redis durante el procesamiento.
-No se incluye autenticación ni cifrado (entorno de desarrollo).