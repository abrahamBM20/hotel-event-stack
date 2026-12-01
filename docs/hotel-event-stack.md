# Kafka consumers para Hotel Boutique 360

Para crear el repositorio, configurar los secretos y desplegarlo junto al BFF y
`ms-hotel-rooms` en la misma EC2, sigue la
[guía de despliegue](deployment-guide.md).

Este Compose reutiliza la configuración KRaft del proyecto de referencia, pero evita
desplegar la API demo que ocuparía el puerto `8080` del BFF.

## Servicios y eventos

`docker-compose.yml` levanta:

- Kafka KRaft con volumen persistente, puerto `127.0.0.1:29092`.
- `event-consumer`, proceso Node que ejecuta tres KafkaJS consumers con grupos independientes.
- Kafka UI en `127.0.0.1:8084` para diagnóstico local en EC2.

Los grupos reciben cada uno una copia del tópico `hotel-events`:

| Grupo | Evento de entrada | Lambda invocada | Resultado |
|---|---|---|---|
| `hotel-audit` | Cualquier tipo | `audit-trail-logger` | Item idempotente en DynamoDB |
| `payment-charge` | `payment.requested` | `payment-charge` | Pago de demostración en estado `SIMULATED_CHARGED` |
| `payment-confirm` | `payment.charge.completed` | `payment-confirm` | Pago en estado `CONFIRMED` |

El consumer de cobro publica `payment.charge.completed` únicamente después de que su Lambda
responde correctamente. Cada consumer confirma el offset después de invocar Lambda (y, para
el de cobro, después de publicar el siguiente evento). Un error deja el offset sin confirmar,
por lo que Kafka puede volver a entregar el evento.

## Red e IAM

Los consumers usan `network_mode: host` y `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`.
Esto mantiene el broker fuera de Internet y permite al AWS SDK leer el instance profile.
No se inyectan `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` ni `AWS_SESSION_TOKEN`.

El role de EC2 (`LabRole` en Learner Lab) necesita `lambda:InvokeFunction` solo para las
cuatro funciones indicadas en `infra/ec2-lambda-invoke-policy.json`. Los health checks
escuchan en `127.0.0.1:8081`, `:8082`, `:8083` y `:8085`; no publiques estos puertos en el Security
Group. La UI Kafka queda en `127.0.0.1:8084`.

## Despliegue CI/CD

En Settings → Secrets and variables → Actions del repositorio:

- Variable `EC2_HOST`: IP/DNS de tu instancia.
- Variable `EC2_USER`: usuario SSH (`ubuntu` o `ec2-user`).
- Secret `EC2_SSH_KEY`: llave privada de EC2.
- Variables opcionales: `AWS_REGION` (default `us-east-1`), `AUDIT_LAMBDA_FUNCTION_NAME`,
  `PAYMENT_CHARGE_LAMBDA_FUNCTION_NAME`, `PAYMENT_CONFIRM_LAMBDA_FUNCTION_NAME` y
  `KPI_METRICS_LAMBDA_FUNCTION_NAME`.

`.github/workflows/deploy-hotel-event-stack.yml` ejecuta `npm test`, valida Compose, copia el
stack a `~/hotel-event-stack`, lo construye y comprueba los cuatro endpoints. BFF debe estar
desplegado con `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`.

No usar `scripts/deploy.sh` ni `scripts/deploy.ps1` para actualizar este stack integrado:
esos scripts del laboratorio original ejecutan una limpieza destructiva y despliegan la API
demo antigua. El workflow nuevo solo actualiza su carpeta de Compose.

## Pruebas

En EC2:

```bash
cd ~/hotel-event-stack
sudo docker compose ps
sudo docker compose logs --tail 100 event-consumer
curl -fsS http://127.0.0.1:8081/health
curl -fsS http://127.0.0.1:8082/health
curl -fsS http://127.0.0.1:8083/health
curl -fsS http://127.0.0.1:8085/health
```

Iniciar un pago en el frontend desde una reserva ya persistida. La solicitud debe producir
`payment.requested`; después de ambas Lambdas, el registro correspondiente en Supabase debe
terminar con `status = 'CONFIRMED'`. DynamoDB debe tener el evento con `eventId` como clave.

Los pagos son simulados: no se envía información de tarjetas ni se ejecutan cargos reales.
